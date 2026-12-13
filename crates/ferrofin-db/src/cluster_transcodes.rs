//! The HA transcode-ownership table's SQL: owner, lease, fence, heartbeat and
//! handoff cursor.
//!
//! The table is created by migration `0060_cluster_transcode_jobs.sql`; the
//! runtime that drives it lives in `ferrofin-core`/`ferrofin-mediaencoding`
//! (`docs/investigations/postgres-ha-state-design.md`, section 4.10).
//! Everything here runs through the neutral executor ([`DbExec`]), and every
//! deadline is the database clock ([`now_ms`]).
//!
//! Every publish is fenced: an update matches `(OwnerInstanceId, FencingToken)`
//! and an unexpired lease, so a stale owner's segment marker updates nothing and
//! its staged segment is discarded (I3, HA-11).

use crate::dialect::{Sql, now_ms};
use crate::executor::{DbExec, DbRow, ExecError};
use crate::transfer::Value;

/// One row of `FerrofinTranscodeJobs`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TranscodeJob {
    /// The deterministic planner output id.
    pub output_id: String,
    /// The session the transcode plays for.
    pub play_session_id: Option<String>,
    /// The device it plays on.
    pub device_id: Option<String>,
    /// The user it plays for, in Jellyfin's stored GUID form.
    pub user_id: Option<String>,
    /// The pod running it (`None` = free or handed off).
    pub owner_instance_id: Option<String>,
    /// The monotonic fence.
    pub fencing_token: i64,
    /// `starting | running | handoff | finished | failed`.
    pub state: String,
    /// When the owner's lease lapses, in database milliseconds.
    pub lease_expires_at_ms: i64,
    /// The owner's last heartbeat, in database milliseconds.
    pub heartbeat_at_ms: i64,
    /// When it started, in database milliseconds.
    pub started_at_ms: i64,
    /// The owner's ffmpeg pid, once it spawned (`None` before, and after a
    /// release). Durable evidence that a generation was started, so a
    /// `running` row is never retried in place (DT-07).
    pub process_id: Option<i64>,
    /// When the last segment was published, in database milliseconds.
    pub last_segment_at_ms: Option<i64>,
    /// The first segment of this generation (`0` for the first one): a
    /// takeover resumes at the previous generation's last completed segment
    /// + 1, so a segment number is never rewritten (D4).
    pub run_start_segment: i64,
    /// The last segment the owner published (-1 = none).
    pub completed_segment: i64,
    /// The resume boundary a drain committed (`None` unless `handoff`).
    pub handoff_segment: Option<i64>,
    /// How many generations the output has had (the acquire increments it).
    pub attempt: i64,
    /// The owner's staging directory.
    pub staging_dir: String,
    /// Where the live playlist is published.
    pub playlist_path: String,
    /// A hash of the ffmpeg arguments, so an identical request attaches.
    pub args_hash: Option<String>,
    /// The job that replaced it, if any.
    pub superseded_by: Option<String>,
    /// Why it failed, if it did.
    pub error: Option<String>,
}

/// Every column, in table order.
const COLUMNS: &str = r#""OutputId", "PlaySessionId", "DeviceId", "UserId",
    "OwnerInstanceId", "FencingToken", "State", "LeaseExpiresAtMs", "HeartbeatAtMs",
    "StartedAtMs", "ProcessId", "LastSegmentAtMs", "RunStartSegment", "CompletedSegment",
    "HandoffSegment", "Attempt", "StagingDir", "PlaylistPath", "ArgsHash", "SupersededBy",
    "Error""#;

impl TranscodeJob {
    /// Reads one row.
    fn from_row(row: &DbRow) -> Result<Self, ExecError> {
        let text = |column: &str| {
            row.text(column)
                .map(ToOwned::to_owned)
                .ok_or_else(|| ExecError::MissingColumn(column.to_owned()))
        };
        let integer = |column: &str| {
            row.integer(column)
                .ok_or_else(|| ExecError::MissingColumn(column.to_owned()))
        };
        Ok(Self {
            output_id: text("OutputId")?,
            play_session_id: row.text("PlaySessionId").map(ToOwned::to_owned),
            device_id: row.text("DeviceId").map(ToOwned::to_owned),
            user_id: row.text("UserId").map(ToOwned::to_owned),
            owner_instance_id: row.text("OwnerInstanceId").map(ToOwned::to_owned),
            fencing_token: integer("FencingToken")?,
            state: text("State")?,
            lease_expires_at_ms: integer("LeaseExpiresAtMs")?,
            heartbeat_at_ms: integer("HeartbeatAtMs")?,
            started_at_ms: integer("StartedAtMs")?,
            process_id: row.integer("ProcessId"),
            last_segment_at_ms: row.integer("LastSegmentAtMs"),
            run_start_segment: integer("RunStartSegment")?,
            completed_segment: integer("CompletedSegment")?,
            handoff_segment: row.integer("HandoffSegment"),
            attempt: integer("Attempt")?,
            staging_dir: text("StagingDir")?,
            playlist_path: text("PlaylistPath")?,
            args_hash: row.text("ArgsHash").map(ToOwned::to_owned),
            superseded_by: row.text("SupersededBy").map(ToOwned::to_owned),
            error: row.text("Error").map(ToOwned::to_owned),
        })
    }
}

/// Binds an optional text, typed on PostgreSQL so a NULL has a type.
fn bind_optional_text(sql: &mut Sql, value: Option<&str>) {
    match value {
        Some(text) => {
            sql.bind(Value::Text(text.to_owned()));
        }
        None => {
            sql.bind_typed(Value::Null, "text");
        }
    }
}

/// Claims `job.output_id` for `job.owner_instance_id`, returning the new
/// generation and the resume cursor it inherits, or `None` when another
/// owner's unexpired lease holds it.
///
/// The upsert fences a new generation (`FencingToken + 1`), resumes at the
/// previous generation's last completed segment + 1 (`RunStartSegment`),
/// clears the handoff boundary and the process id, and counts the attempt. A
/// `handoff` row's `CompletedSegment` is its handoff boundary, so the same
/// statement resumes at `HandoffSegment + 1`.
///
/// # Errors
/// A database error.
pub async fn acquire(
    exec: &mut impl DbExec,
    job: &TranscodeJob,
    ttl_ms: i64,
) -> Result<Option<AcquiredGeneration>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"INSERT INTO "FerrofinTranscodeJobs"
               ("OutputId", "PlaySessionId", "DeviceId", "UserId", "OwnerInstanceId",
                "FencingToken", "State", "LeaseExpiresAtMs", "HeartbeatAtMs", "StartedAtMs",
                "RunStartSegment", "CompletedSegment", "StagingDir", "PlaylistPath",
                "ArgsHash", "SupersededBy", "Error")
           VALUES (?, ?, ?, ?, ?, 1, 'starting', {now} + ?, {now}, {now}, 0, -1, ?, ?, ?, NULL, NULL)
           ON CONFLICT ("OutputId") DO UPDATE SET
               "OwnerInstanceId" = excluded."OwnerInstanceId",
               "FencingToken"    = "FerrofinTranscodeJobs"."FencingToken" + 1,
               "State"           = excluded."State",
               "ProcessId"       = NULL,
               "LeaseExpiresAtMs" = excluded."LeaseExpiresAtMs",
               "HeartbeatAtMs"   = excluded."HeartbeatAtMs",
               "StartedAtMs"     = excluded."StartedAtMs",
               "RunStartSegment" = "FerrofinTranscodeJobs"."CompletedSegment" + 1,
               "HandoffSegment"  = NULL,
               "StagingDir"      = excluded."StagingDir",
               "PlaylistPath"    = excluded."PlaylistPath",
               "ArgsHash"        = excluded."ArgsHash",
               "SupersededBy"    = NULL,
               "Error"           = NULL,
               "Attempt"         = "FerrofinTranscodeJobs"."Attempt" + 1
            WHERE "FerrofinTranscodeJobs"."OwnerInstanceId" IS NULL
               OR "FerrofinTranscodeJobs"."LeaseExpiresAtMs" <= {now}
           RETURNING "FencingToken", "RunStartSegment", "CompletedSegment""#
    ));
    sql.bind(Value::Text(job.output_id.clone()));
    bind_optional_text(&mut sql, job.play_session_id.as_deref());
    bind_optional_text(&mut sql, job.device_id.as_deref());
    bind_optional_text(&mut sql, job.user_id.as_deref());
    bind_optional_text(&mut sql, job.owner_instance_id.as_deref());
    sql.bind(Value::Integer(ttl_ms));
    sql.bind(Value::Text(job.staging_dir.clone()));
    sql.bind(Value::Text(job.playlist_path.clone()));
    bind_optional_text(&mut sql, job.args_hash.as_deref());
    let rows = exec.fetch_all(&sql).await?;
    Ok(rows.first().and_then(|row| {
        Some(AcquiredGeneration {
            fence: row.integer("FencingToken")?,
            run_start_segment: row.integer("RunStartSegment")?,
            completed_segment: row.integer("CompletedSegment")?,
        })
    }))
}

/// What a successful [`acquire`] returned: the new generation's identity and
/// the resume cursor it inherited from the one before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcquiredGeneration {
    /// The new fence (strictly greater than the previous generation's).
    pub fence: i64,
    /// The first segment this generation writes: the previous generation's
    /// last completed segment + 1 (D4).
    pub run_start_segment: i64,
    /// The last segment committed before this generation started.
    pub completed_segment: i64,
}

/// The lease lifetime of a transcode job (the design's 10 s: a 3 s heartbeat,
/// short because the client-visible failover gap is bounded by it).
pub const JOB_TTL_MS: i64 = 10_000;

/// Records the spawned ffmpeg's pid and marks the generation `running`;
/// `false` means the fence was lost.
///
/// # Errors
/// A database error.
pub async fn started(
    exec: &mut impl DbExec,
    output_id: &str,
    owner: &str,
    token: i64,
    process_id: i64,
    ttl_ms: i64,
) -> Result<bool, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinTranscodeJobs"
              SET "State" = 'running', "ProcessId" = ?, "HeartbeatAtMs" = {now},
                  "LeaseExpiresAtMs" = {now} + ?
            WHERE "OutputId" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?
              AND "LeaseExpiresAtMs" > {now}"#
    ));
    sql.bind(Value::Integer(process_id));
    sql.bind(Value::Integer(ttl_ms));
    sql.bind(Value::Text(output_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// Gives an acquired row back without ending the output: the owner is
/// cleared, the lease zeroed, the process id cleared and the state is
/// `starting` again, so the next request acquires at once. Used when a start
/// cannot proceed under the fence it got. `false` means the fence was lost.
///
/// # Errors
/// A database error.
pub async fn abandon(
    exec: &mut impl DbExec,
    output_id: &str,
    owner: &str,
    token: i64,
) -> Result<bool, ExecError> {
    let mut sql = Sql::new(
        r#"UPDATE "FerrofinTranscodeJobs"
              SET "State" = 'starting', "OwnerInstanceId" = NULL, "LeaseExpiresAtMs" = 0,
                  "ProcessId" = NULL
            WHERE "OutputId" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?"#,
    );
    sql.bind(Value::Text(output_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// What a request for an output should do with its row (DT-07).
///
/// The rule is the one line of section 4.4: **a retry restarts the same
/// generation's work; a takeover fences the old generation and starts a new
/// one**. A `starting` row whose process never existed may be retried; a
/// `running` row is never retried in place, because its ffmpeg may still exist
/// and would then be a second encoder on one output - only a takeover (fence +
/// 1, resume at `CompletedSegment + 1`) may start again. A `handoff` row is
/// acquired immediately at `HandoffSegment + 1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryDecision {
    /// An unexpired owner holds the row: wait for its segment, never start.
    Attach,
    /// `starting`, no process, lease expired: the acquire may start it at the
    /// requested segment.
    Retry,
    /// `running` (or a process exists), lease expired: only the takeover path
    /// may start, and it resumes at the committed segment + 1.
    Takeover,
    /// Drained: a successor acquires at once and resumes at the handoff
    /// boundary + 1.
    ResumeHandoff,
    /// `finished`/`failed`: serve its files until retention, then reap.
    Terminal,
}

/// Classifies `row` for a request at `now_ms` (DT-07, design section 4.4).
#[must_use]
pub fn retry_decision(row: &TranscodeJob, now_ms: i64) -> RetryDecision {
    match row.state.as_str() {
        "handoff" => return RetryDecision::ResumeHandoff,
        "finished" | "failed" => return RetryDecision::Terminal,
        _ => {}
    }
    let leased = row.owner_instance_id.is_some() && row.lease_expires_at_ms > now_ms;
    if leased {
        // `starting` (the owner may spawn; a second request attaches and
        // waits) and `running` (attach and wait) alike.
        return RetryDecision::Attach;
    }
    if row.state == "starting" && row.process_id.is_none() {
        RetryDecision::Retry
    } else {
        // `running`, or a process that exists after all: the old ffmpeg may
        // be alive, so only a fenced takeover may start.
        RetryDecision::Takeover
    }
}

/// Names `token`'s generation for `output_id`: its staging directory and the
/// playlist it publishes. Fenced, so a stale owner cannot retarget a successor's
/// generation. `false` means the fence was lost.
///
/// # Errors
/// A database error.
pub async fn set_generation(
    exec: &mut impl DbExec,
    output_id: &str,
    owner: &str,
    token: i64,
    staging_dir: &str,
    playlist_path: &str,
) -> Result<bool, ExecError> {
    let mut sql = Sql::new(
        r#"UPDATE "FerrofinTranscodeJobs"
              SET "StagingDir" = ?, "PlaylistPath" = ?
            WHERE "OutputId" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?"#,
    );
    sql.bind(Value::Text(staging_dir.to_owned()));
    sql.bind(Value::Text(playlist_path.to_owned()));
    sql.bind(Value::Text(output_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// Renews the lease and records the last published segment; `false` means the
/// fence was lost and the owner must stop.
///
/// The cursor is monotonic: a duplicate commit of a segment already recorded
/// (a retried publish pass) keeps the higher number instead of looking like a
/// lost fence.
///
/// # Errors
/// A database error.
pub async fn heartbeat(
    exec: &mut impl DbExec,
    output_id: &str,
    owner: &str,
    token: i64,
    completed_segment: Option<i64>,
    ttl_ms: i64,
) -> Result<bool, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = match completed_segment {
        Some(_) => Sql::new(format!(
            r#"UPDATE "FerrofinTranscodeJobs"
                  SET "State" = 'running', "HeartbeatAtMs" = {now}, "LeaseExpiresAtMs" = {now} + ?,
                      "CompletedSegment" = CASE WHEN "CompletedSegment" < ? THEN ? ELSE "CompletedSegment" END,
                      "LastSegmentAtMs" = {now}
                WHERE "OutputId" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?
                  AND "LeaseExpiresAtMs" > {now}"#
        )),
        None => Sql::new(format!(
            r#"UPDATE "FerrofinTranscodeJobs"
                  SET "State" = 'running', "HeartbeatAtMs" = {now}, "LeaseExpiresAtMs" = {now} + ?
                WHERE "OutputId" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?
                  AND "LeaseExpiresAtMs" > {now}"#
        )),
    };
    sql.bind(Value::Integer(ttl_ms));
    if let Some(segment) = completed_segment {
        sql.bind(Value::Integer(segment));
        sql.bind(Value::Integer(segment));
    }
    sql.bind(Value::Text(output_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// Commits the handoff cursor: `State = 'handoff'`, `HandoffSegment` and
/// `CompletedSegment` at the last completed segment, and a renewed lease so
/// the row survives until the successor reads it. `false` means the fence was
/// lost.
///
/// # Errors
/// A database error.
pub async fn handoff(
    exec: &mut impl DbExec,
    output_id: &str,
    owner: &str,
    token: i64,
    completed_segment: i64,
    ttl_ms: i64,
) -> Result<bool, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinTranscodeJobs"
              SET "State" = 'handoff', "HandoffSegment" = ?, "CompletedSegment" = ?,
                  "HeartbeatAtMs" = {now}, "LeaseExpiresAtMs" = {now} + ?
            WHERE "OutputId" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?
              AND "LeaseExpiresAtMs" > {now}"#
    ));
    sql.bind(Value::Integer(completed_segment));
    sql.bind(Value::Integer(completed_segment));
    sql.bind(Value::Integer(ttl_ms));
    sql.bind(Value::Text(output_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// Ends a job with `state` (`finished`/`failed`) and `error`; `false` means the
/// fence was lost.
///
/// # Errors
/// A database error.
pub async fn finish(
    exec: &mut impl DbExec,
    output_id: &str,
    owner: &str,
    token: i64,
    state: &str,
    error: Option<&str>,
) -> Result<bool, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinTranscodeJobs" SET "State" = ?, "Error" = ?, "HeartbeatAtMs" = {now}
            WHERE "OutputId" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?
              AND "LeaseExpiresAtMs" > {now}"#
    ));
    sql.bind(Value::Text(state.to_owned()));
    bind_optional_text(&mut sql, error);
    sql.bind(Value::Text(output_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// Releases a job's lease; the row (and its handoff cursor) stays for the
/// successor. The process id is cleared: nobody owns a process after this.
/// `false` means the fence was lost.
///
/// # Errors
/// A database error.
pub async fn release(
    exec: &mut impl DbExec,
    output_id: &str,
    owner: &str,
    token: i64,
) -> Result<bool, ExecError> {
    let mut sql = Sql::new(
        r#"UPDATE "FerrofinTranscodeJobs"
              SET "OwnerInstanceId" = NULL, "LeaseExpiresAtMs" = 0, "ProcessId" = NULL
            WHERE "OutputId" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?"#,
    );
    sql.bind(Value::Text(output_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// The job row, if any.
///
/// # Errors
/// A database error.
pub async fn by_id(
    exec: &mut impl DbExec,
    output_id: &str,
) -> Result<Option<TranscodeJob>, ExecError> {
    let mut select = Sql::new(format!(
        r#"SELECT {COLUMNS} FROM "FerrofinTranscodeJobs" WHERE "OutputId" = ?"#
    ));
    select.bind(Value::Text(output_id.to_owned()));
    let rows = exec.fetch_all(&select).await?;
    rows.first().map(TranscodeJob::from_row).transpose()
}

/// Every job owned by `owner`.
///
/// # Errors
/// A database error.
pub async fn owned(exec: &mut impl DbExec, owner: &str) -> Result<Vec<TranscodeJob>, ExecError> {
    let mut select = Sql::new(format!(
        r#"SELECT {COLUMNS} FROM "FerrofinTranscodeJobs"
            WHERE "OwnerInstanceId" = ? ORDER BY "OutputId""#
    ));
    select.bind(Value::Text(owner.to_owned()));
    let rows = exec.fetch_all(&select).await?;
    rows.iter().map(TranscodeJob::from_row).collect()
}

/// Every job row, for the retention sweep.
///
/// # Errors
/// A database error.
pub async fn all(exec: &mut impl DbExec) -> Result<Vec<TranscodeJob>, ExecError> {
    let select = Sql::new(format!(
        r#"SELECT {COLUMNS} FROM "FerrofinTranscodeJobs" ORDER BY "OutputId""#
    ));
    let rows = exec.fetch_all(&select).await?;
    rows.iter().map(TranscodeJob::from_row).collect()
}

/// Marks the expired running jobs failed (their owner is gone); the row stays,
/// and a new owner can still acquire it because its lease is expired. Returns
/// how many.
///
/// # Errors
/// A database error.
pub async fn reap_expired(exec: &mut impl DbExec) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    exec.execute(&Sql::new(format!(
        r#"UPDATE "FerrofinTranscodeJobs"
              SET "State" = 'failed', "Error" = 'lease expired', "OwnerInstanceId" = NULL
            WHERE "LeaseExpiresAtMs" <= {now} AND "State" IN ('starting', 'running')"#
    )))
    .await
}

/// Deletes a terminal row whose staging is gone. Only the retention sweep
/// calls it, after removing the output's directory: a row whose files could
/// not be removed stays so the next sweep retries. Returns whether it went.
///
/// # Errors
/// A database error.
pub async fn delete_terminal(exec: &mut impl DbExec, output_id: &str) -> Result<bool, ExecError> {
    let mut sql = Sql::new(
        r#"DELETE FROM "FerrofinTranscodeJobs"
            WHERE "OutputId" = ? AND "State" IN ('finished', 'failed')
              AND "OwnerInstanceId" IS NULL"#,
    );
    sql.bind(Value::Text(output_id.to_owned()));
    Ok(exec.execute(&sql).await? == 1)
}

#[cfg(test)]
mod tests {
    use super::{RetryDecision, TranscodeJob, retry_decision};

    fn row(state: &str, process: Option<i64>, lease: i64) -> TranscodeJob {
        TranscodeJob {
            output_id: "out".to_owned(),
            owner_instance_id: Some("pod-a".to_owned()),
            state: state.to_owned(),
            process_id: process,
            lease_expires_at_ms: lease,
            ..TranscodeJob::default()
        }
    }

    /// DT-07: every row of the design's state table (section 4.4).
    #[test]
    fn dt_07_retry_state_machine() {
        let now = 1_000;
        // `starting`, no process, valid lease: the owner may spawn, a second
        // request attaches and waits.
        assert_eq!(
            retry_decision(&row("starting", None, now + 1), now),
            RetryDecision::Attach
        );
        // `starting`, no process, expired: never started, so a retry is allowed.
        assert_eq!(
            retry_decision(&row("starting", None, now), now),
            RetryDecision::Retry
        );
        // `running`, process set, valid: attach and wait, no start.
        assert_eq!(
            retry_decision(&row("running", Some(42), now + 1), now),
            RetryDecision::Attach
        );
        // `running`, process set, expired: the old ffmpeg may exist - never a
        // retry in place, only a fenced takeover.
        assert_eq!(
            retry_decision(&row("running", Some(42), now), now),
            RetryDecision::Takeover
        );
        // A process that exists after all is a takeover, whatever the state.
        assert_eq!(
            retry_decision(&row("starting", Some(42), now), now),
            RetryDecision::Takeover
        );
        // Drained: a successor acquires immediately.
        assert_eq!(
            retry_decision(&row("handoff", None, 0), now),
            RetryDecision::ResumeHandoff
        );
        // Terminal: serve until retention.
        for state in ["finished", "failed"] {
            assert_eq!(
                retry_decision(&row(state, None, 0), now),
                RetryDecision::Terminal
            );
        }
        // A released row (no owner) is acquirable at once: no process, so a
        // retry; a running released row is still a takeover.
        let mut released = row("starting", None, 0);
        released.owner_instance_id = None;
        assert_eq!(retry_decision(&released, now), RetryDecision::Retry);
        let mut released = row("running", Some(42), 0);
        released.owner_instance_id = None;
        assert_eq!(retry_decision(&released, now), RetryDecision::Takeover);
    }
}
