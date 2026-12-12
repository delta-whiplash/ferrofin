//! The HA Live TV ownership tables' SQL: which pod captures a recording and
//! which tuner it holds.
//!
//! The tables are created by migration `0059_cluster_leases.sql`; the runtime
//! that drives them lives in `ferrofin-core`/`ferrofin-livetv`
//! (`docs/investigations/postgres-ha-state-design.md`, section 4.9). Everything
//! here runs through the neutral executor ([`DbExec`]), and every deadline is
//! the database clock ([`now_ms`]).
//!
//! Two pods' timers both firing is the race the primary keys decide: one claim
//! wins per recording and per tuner, and an owner that died lets another pod
//! take over with a higher fence.

use crate::dialect::{Sql, now_ms};
use crate::executor::{DbExec, DbRow, ExecError};
use crate::transfer::Value;

/// One row of `FerrofinRecordingOwners`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RecordingOwner {
    /// The firing timer's recording id.
    pub recording_id: String,
    /// The pod capturing it.
    pub owner_instance_id: String,
    /// The monotonic fence.
    pub fencing_token: i64,
    /// The channel being recorded.
    pub channel_id: Option<String>,
    /// `starting | recording | stopping`.
    pub state: String,
    /// When the capture started, in database milliseconds.
    pub started_at_ms: i64,
    /// The owner's last heartbeat, in database milliseconds.
    pub heartbeat_at_ms: i64,
    /// When the ownership lapses, in database milliseconds.
    pub expires_at_ms: i64,
}

/// One row of `FerrofinTunerLeases`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TunerLease {
    /// The tuner host id plus channel/lineup key.
    pub tuner_key: String,
    /// The recording holding it.
    pub recording_id: String,
    /// The pod holding it.
    pub owner_instance_id: String,
    /// The monotonic fence.
    pub fencing_token: i64,
    /// When it lapses, in database milliseconds.
    pub expires_at_ms: i64,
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

impl RecordingOwner {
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
            recording_id: text("RecordingId")?,
            owner_instance_id: text("OwnerInstanceId")?,
            fencing_token: integer("FencingToken")?,
            channel_id: row.text("ChannelId").map(ToOwned::to_owned),
            state: text("State")?,
            started_at_ms: integer("StartedAtMs")?,
            heartbeat_at_ms: integer("HeartbeatAtMs")?,
            expires_at_ms: integer("ExpiresAtMs")?,
        })
    }
}

impl TunerLease {
    /// Reads one row.
    fn from_row(row: &DbRow) -> Result<Self, ExecError> {
        let text = |column: &str| {
            row.text(column)
                .map(ToOwned::to_owned)
                .ok_or_else(|| ExecError::MissingColumn(column.to_owned()))
        };
        Ok(Self {
            tuner_key: text("TunerKey")?,
            recording_id: text("RecordingId")?,
            owner_instance_id: text("OwnerInstanceId")?,
            fencing_token: row.integer("FencingToken").unwrap_or(0),
            expires_at_ms: row.integer("ExpiresAtMs").unwrap_or(0),
        })
    }
}

/// Claims `recording_id` for `owner`, returning the fence, or `None` when a
/// live owner holds it.
///
/// # Errors
/// A database error.
pub async fn claim_recording(
    exec: &mut impl DbExec,
    recording_id: &str,
    owner: &str,
    channel_id: Option<&str>,
    state: &str,
    ttl_ms: i64,
) -> Result<Option<i64>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"INSERT INTO "FerrofinRecordingOwners"
               ("RecordingId", "OwnerInstanceId", "FencingToken", "ChannelId", "State",
                "StartedAtMs", "HeartbeatAtMs", "ExpiresAtMs")
           VALUES (?, ?, 1, ?, ?, {now}, {now}, {now} + ?)
           ON CONFLICT ("RecordingId") DO UPDATE SET
               "OwnerInstanceId" = excluded."OwnerInstanceId",
               "FencingToken"   = "FerrofinRecordingOwners"."FencingToken" + 1,
               "ChannelId"      = excluded."ChannelId",
               "State"          = excluded."State",
               "HeartbeatAtMs"  = excluded."HeartbeatAtMs",
               "ExpiresAtMs"    = excluded."ExpiresAtMs"
            WHERE "FerrofinRecordingOwners"."ExpiresAtMs" <= {now}
           RETURNING "FencingToken""#
    ));
    sql.bind(Value::Text(recording_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    bind_optional_text(&mut sql, channel_id);
    sql.bind(Value::Text(state.to_owned()));
    sql.bind(Value::Integer(ttl_ms));
    let rows = exec.fetch_all(&sql).await?;
    Ok(rows.first().and_then(|row| row.integer("FencingToken")))
}

/// Pushes a recording claim's expiry out; `false` means it was lost.
///
/// # Errors
/// A database error.
pub async fn heartbeat_recording(
    exec: &mut impl DbExec,
    recording_id: &str,
    owner: &str,
    token: i64,
    state: &str,
    ttl_ms: i64,
) -> Result<bool, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinRecordingOwners"
              SET "HeartbeatAtMs" = {now}, "ExpiresAtMs" = {now} + ?, "State" = ?
            WHERE "RecordingId" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?
              AND "ExpiresAtMs" > {now}"#
    ));
    sql.bind(Value::Integer(ttl_ms));
    sql.bind(Value::Text(state.to_owned()));
    sql.bind(Value::Text(recording_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// Releases a recording claim if `(owner, token)` still holds it.
///
/// # Errors
/// A database error.
pub async fn release_recording(
    exec: &mut impl DbExec,
    recording_id: &str,
    owner: &str,
    token: i64,
) -> Result<bool, ExecError> {
    let mut sql = Sql::new(
        r#"DELETE FROM "FerrofinRecordingOwners"
            WHERE "RecordingId" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?"#,
    );
    sql.bind(Value::Text(recording_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// The recording's owner, if any.
///
/// # Errors
/// A database error.
pub async fn recording_owner(
    exec: &mut impl DbExec,
    recording_id: &str,
) -> Result<Option<RecordingOwner>, ExecError> {
    let mut select = Sql::new(
        r#"SELECT "RecordingId", "OwnerInstanceId", "FencingToken", "ChannelId", "State",
                  "StartedAtMs", "HeartbeatAtMs", "ExpiresAtMs"
            FROM "FerrofinRecordingOwners" WHERE "RecordingId" = ?"#,
    );
    select.bind(Value::Text(recording_id.to_owned()));
    let rows = exec.fetch_all(&select).await?;
    rows.first().map(RecordingOwner::from_row).transpose()
}

/// Claims `tuner_key` for `recording_id`, returning its fence, or `None` while
/// a live lease holds it (or the recording already holds another tuner).
///
/// # Errors
/// A database error.
pub async fn claim_tuner(
    exec: &mut impl DbExec,
    tuner_key: &str,
    recording_id: &str,
    owner: &str,
    ttl_ms: i64,
) -> Result<Option<i64>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"INSERT INTO "FerrofinTunerLeases"
               ("TunerKey", "RecordingId", "OwnerInstanceId", "FencingToken", "ExpiresAtMs")
           VALUES (?, ?, ?, 1, {now} + ?)
           ON CONFLICT ("TunerKey") DO UPDATE SET
               "RecordingId"     = excluded."RecordingId",
               "OwnerInstanceId" = excluded."OwnerInstanceId",
               "FencingToken"    = "FerrofinTunerLeases"."FencingToken" + 1,
               "ExpiresAtMs"     = excluded."ExpiresAtMs"
            WHERE "FerrofinTunerLeases"."ExpiresAtMs" <= {now}
           RETURNING "FencingToken""#
    ));
    sql.bind(Value::Text(tuner_key.to_owned()));
    sql.bind(Value::Text(recording_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(ttl_ms));
    let rows = match exec.fetch_all(&sql).await {
        Ok(rows) => rows,
        // The unique RecordingId index: this recording already holds a tuner.
        Err(err) if err.to_string().to_lowercase().contains("unique") => return Ok(None),
        Err(err) => return Err(err),
    };
    Ok(rows.first().and_then(|row| row.integer("FencingToken")))
}

/// Pushes a tuner lease's expiry out; `false` means it was lost.
///
/// # Errors
/// A database error.
pub async fn heartbeat_tuner(
    exec: &mut impl DbExec,
    tuner_key: &str,
    recording_id: &str,
    owner: &str,
    token: i64,
    ttl_ms: i64,
) -> Result<bool, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinTunerLeases"
              SET "ExpiresAtMs" = {now} + ?
            WHERE "TunerKey" = ? AND "RecordingId" = ? AND "OwnerInstanceId" = ?
              AND "FencingToken" = ? AND "ExpiresAtMs" > {now}"#
    ));
    sql.bind(Value::Integer(ttl_ms));
    sql.bind(Value::Text(tuner_key.to_owned()));
    sql.bind(Value::Text(recording_id.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// Releases a tuner lease if `(owner, token)` still holds it.
///
/// # Errors
/// A database error.
pub async fn release_tuner(
    exec: &mut impl DbExec,
    tuner_key: &str,
    owner: &str,
    token: i64,
) -> Result<bool, ExecError> {
    let mut sql = Sql::new(
        r#"DELETE FROM "FerrofinTunerLeases"
            WHERE "TunerKey" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?"#,
    );
    sql.bind(Value::Text(tuner_key.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// The tuner's lease, if any.
///
/// # Errors
/// A database error.
pub async fn tuner_lease(
    exec: &mut impl DbExec,
    tuner_key: &str,
) -> Result<Option<TunerLease>, ExecError> {
    let mut select = Sql::new(
        r#"SELECT "TunerKey", "RecordingId", "OwnerInstanceId", "FencingToken", "ExpiresAtMs"
            FROM "FerrofinTunerLeases" WHERE "TunerKey" = ?"#,
    );
    select.bind(Value::Text(tuner_key.to_owned()));
    let rows = exec.fetch_all(&select).await?;
    rows.first().map(TunerLease::from_row).transpose()
}

/// Drops every expired ownership row; returns how many.
///
/// # Errors
/// A database error.
pub async fn expire(exec: &mut impl DbExec) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    let mut dropped = exec
        .execute(&Sql::new(format!(
            r#"DELETE FROM "FerrofinTunerLeases" WHERE "ExpiresAtMs" <= {now}"#
        )))
        .await?;
    dropped += exec
        .execute(&Sql::new(format!(
            r#"DELETE FROM "FerrofinRecordingOwners" WHERE "ExpiresAtMs" <= {now}"#
        )))
        .await?;
    Ok(dropped)
}
