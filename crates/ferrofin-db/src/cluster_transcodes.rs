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
    /// When the last segment was published, in database milliseconds.
    pub last_segment_at_ms: Option<i64>,
    /// The last segment the owner published (-1 = none).
    pub completed_segment: i64,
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
    "StartedAtMs", "LastSegmentAtMs", "CompletedSegment", "StagingDir", "PlaylistPath",
    "ArgsHash", "SupersededBy", "Error""#;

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
            last_segment_at_ms: row.integer("LastSegmentAtMs"),
            completed_segment: integer("CompletedSegment")?,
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

/// Claims `job.output_id` for `job.owner_instance_id`, returning the new fence
/// and the resume cursor it inherits, or `None` when another owner's unexpired
/// lease holds it.
///
/// # Errors
/// A database error.
pub async fn acquire(
    exec: &mut impl DbExec,
    job: &TranscodeJob,
    ttl_ms: i64,
) -> Result<Option<(i64, i64)>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"INSERT INTO "FerrofinTranscodeJobs"
               ("OutputId", "PlaySessionId", "DeviceId", "UserId", "OwnerInstanceId",
                "FencingToken", "State", "LeaseExpiresAtMs", "HeartbeatAtMs", "StartedAtMs",
                "LastSegmentAtMs", "CompletedSegment", "StagingDir", "PlaylistPath",
                "ArgsHash", "SupersededBy", "Error")
           VALUES (?, ?, ?, ?, ?, 1, 'starting', {now} + ?, {now}, {now}, NULL, -1, ?, ?, ?, NULL, NULL)
           ON CONFLICT ("OutputId") DO UPDATE SET
               "OwnerInstanceId" = excluded."OwnerInstanceId",
               "FencingToken"    = "FerrofinTranscodeJobs"."FencingToken" + 1,
               "State"           = excluded."State",
               "LeaseExpiresAtMs" = excluded."LeaseExpiresAtMs",
               "HeartbeatAtMs"   = excluded."HeartbeatAtMs",
               "StagingDir"      = excluded."StagingDir",
               "PlaylistPath"    = excluded."PlaylistPath",
               "ArgsHash"        = excluded."ArgsHash",
               "SupersededBy"    = NULL,
               "Error"           = NULL
            WHERE "FerrofinTranscodeJobs"."OwnerInstanceId" IS NULL
               OR "FerrofinTranscodeJobs"."LeaseExpiresAtMs" <= {now}
           RETURNING "FencingToken", "CompletedSegment""#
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
        Some((
            row.integer("FencingToken")?,
            row.integer("CompletedSegment")?,
        ))
    }))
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
                      "CompletedSegment" = ?, "LastSegmentAtMs" = {now}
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
    }
    sql.bind(Value::Text(output_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// Commits the handoff cursor: `State = 'handoff'`, the last completed segment,
/// and a renewed lease so the row survives until the successor reads it.
/// `false` means the fence was lost.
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
              SET "State" = 'handoff', "CompletedSegment" = ?, "HeartbeatAtMs" = {now},
                  "LeaseExpiresAtMs" = {now} + ?
            WHERE "OutputId" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?
              AND "LeaseExpiresAtMs" > {now}"#
    ));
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
/// successor. `false` means the fence was lost.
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
              SET "OwnerInstanceId" = NULL, "LeaseExpiresAtMs" = 0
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
