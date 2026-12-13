//! The HA coordination tables' SQL: pod presence, the cross-pod bus and the
//! per-key configuration lock.
//!
//! The tables are created by migration `0056_cluster_bus.sql`; the cluster
//! runtime that drives them lives in `ferrofin-cluster`
//! (`docs/investigations/postgres-ha-state-design.md`, sections 3, 4.1, 4.4,
//! 4.11). Everything here runs through the neutral executor ([`DbExec`]) so the
//! same statements run on SQLite and PostgreSQL, and every time value is the
//! database clock ([`now_ms`]), never a process clock: a deadline written by one
//! pod is valid on every pod (HA-15).
//!
//! On SQLite the tables exist and the functions work, but the cluster runtime is
//! not started ([`DatabaseBackend::Postgres`](crate::backend::DatabaseBackend)
//! decides); the single process keeps its in-process behaviour.

use crate::dialect::{Sql, now_ms};
use crate::executor::{DbExec, DbRow, ExecError};
use crate::transfer::Value;

/// The PostgreSQL notification channel the bus wakes its listeners on. The
/// notification carries only a message id; the payload is the table row
/// (section 3.1 of the design), so the 8000-byte `NOTIFY` limit never applies.
pub const BUS_CHANNEL: &str = "ferrofin_bus";

/// One row of `FerrofinBusMessages`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BusMessage {
    /// The monotonic id, also the notification's payload.
    pub id: i64,
    /// The routing topic (`session`, `syncplay`, `cache`, `config`, …).
    pub topic: String,
    /// The address inside the topic (a session id, a group id, a cache key).
    pub key: Option<String>,
    /// The message body, JSON.
    pub payload: String,
    /// When it was written, in database milliseconds.
    pub created_at_ms: i64,
    /// When it stops being delivered, in database milliseconds.
    pub expires_at_ms: i64,
}

/// One row of `FerrofinInstances`: a pod's presence, not ownership (leases
/// decide that).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceRow {
    /// The random id minted per process.
    pub id: String,
    /// `HOSTNAME`, when set.
    pub pod_name: Option<String>,
    /// The service version.
    pub version: String,
    /// `starting`, `serving` or `draining`.
    pub role: String,
    /// When the process registered, in database milliseconds.
    pub started_at_ms: i64,
    /// Its last heartbeat, in database milliseconds.
    pub heartbeat_at_ms: i64,
    /// When it is presumed gone, in database milliseconds.
    pub expires_at_ms: i64,
    /// What it can transcode with, as JSON
    /// (`ferrofin_traits::media_encoding::TranscodeCapabilities`). Written once
    /// at boot; `'{}'` for a pod that never reported any.
    pub capabilities: String,
    /// How many transcodes it runs at once.
    pub max_jobs: i64,
    /// How many of those may use a hardware encoder (`0` = no separate cap).
    pub max_hw_jobs: i64,
}

/// A value a query needs but the backend did not return.
fn required_text(row: &DbRow, column: &str) -> Result<String, ExecError> {
    row.text(column)
        .map(ToOwned::to_owned)
        .ok_or_else(|| ExecError::MissingColumn(column.to_owned()))
}

/// An integer a query needs but the backend did not return.
fn required_integer(row: &DbRow, column: &str) -> Result<i64, ExecError> {
    row.integer(column)
        .ok_or_else(|| ExecError::MissingColumn(column.to_owned()))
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

impl BusMessage {
    /// Reads one row of the bus projection.
    fn from_row(row: &DbRow) -> Result<Self, ExecError> {
        Ok(Self {
            id: required_integer(row, "Id")?,
            topic: required_text(row, "Topic")?,
            key: row.text("Key").map(ToOwned::to_owned),
            payload: required_text(row, "Payload")?,
            created_at_ms: required_integer(row, "CreatedAtMs")?,
            expires_at_ms: required_integer(row, "ExpiresAtMs")?,
        })
    }
}

impl InstanceRow {
    /// Reads one row of the instance projection.
    fn from_row(row: &DbRow) -> Result<Self, ExecError> {
        Ok(Self {
            id: required_text(row, "Id")?,
            pod_name: row.text("PodName").map(ToOwned::to_owned),
            version: required_text(row, "Version")?,
            role: required_text(row, "Role")?,
            started_at_ms: required_integer(row, "StartedAtMs")?,
            heartbeat_at_ms: required_integer(row, "HeartbeatAtMs")?,
            expires_at_ms: required_integer(row, "ExpiresAtMs")?,
            capabilities: required_text(row, "Capabilities")?,
            max_jobs: required_integer(row, "MaxJobs")?,
            max_hw_jobs: required_integer(row, "MaxHwJobs")?,
        })
    }
}

/// The bus projection, in a stable order.
const BUS_COLUMNS: &str = r#""Id", "Topic", "Key", "Payload", "CreatedAtMs", "ExpiresAtMs""#;

/// The instance projection.
const INSTANCE_COLUMNS: &str = r#""Id", "PodName", "Version", "Role", "StartedAtMs",
    "HeartbeatAtMs", "ExpiresAtMs", "Capabilities", "MaxJobs", "MaxHwJobs""#;

/// Writes one bus message and returns its id.
///
/// On PostgreSQL it also raises [`BUS_CHANNEL`] with the id in the same
/// transaction, so the notification is delivered on commit and never before.
/// The caller owns the transaction when it needs the insert to be atomic with
/// something else (a config write, a session update).
///
/// # Errors
/// A database error.
pub async fn publish(
    exec: &mut impl DbExec,
    topic: &str,
    key: Option<&str>,
    payload: &str,
    ttl_ms: i64,
) -> Result<i64, ExecError> {
    let dialect = exec.dialect();
    let now = now_ms(dialect);
    let mut insert = Sql::new(format!(
        r#"INSERT INTO "FerrofinBusMessages"
               ("Topic", "Key", "Payload", "CreatedAtMs", "ExpiresAtMs")
           VALUES (?, ?, ?, {now}, {now} + ?)
           RETURNING "Id""#
    ));
    insert.bind(Value::Text(topic.to_owned()));
    bind_optional_text(&mut insert, key);
    insert.bind(Value::Text(payload.to_owned()));
    insert.bind(Value::Integer(ttl_ms));
    let rows = exec.fetch_all(&insert).await?;
    let id = rows
        .first()
        .ok_or_else(|| ExecError::MissingColumn("Id".to_owned()))?;
    let id = required_integer(id, "Id")?;
    if dialect == crate::backend::DbDialect::Postgres {
        let mut notify = Sql::new(format!(
            "SELECT pg_notify('{BUS_CHANNEL}', CAST(? AS TEXT))"
        ));
        notify.bind(Value::Integer(id));
        exec.execute(&notify).await?;
    }
    Ok(id)
}

/// The messages after `after_id` that have not expired, oldest first.
///
/// `topics` empty means every topic. `limit` bounds one read; the consumer
/// comes back for more.
///
/// # Errors
/// A database error.
pub async fn read_since(
    exec: &mut impl DbExec,
    after_id: i64,
    topics: &[&str],
    limit: i64,
) -> Result<Vec<BusMessage>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"SELECT {BUS_COLUMNS} FROM "FerrofinBusMessages"
           WHERE "Id" > ? AND "ExpiresAtMs" > {now}"#
    ));
    sql.bind(Value::Integer(after_id));
    if !topics.is_empty() {
        let placeholders = vec!["?"; topics.len()].join(", ");
        sql.push(format!(r#" AND "Topic" IN ({placeholders})"#));
        for topic in topics {
            sql.bind(Value::Text((*topic).to_owned()));
        }
    }
    sql.push(r#" ORDER BY "Id" LIMIT ?"#);
    sql.bind(Value::Integer(limit));
    let rows = exec.fetch_all(&sql).await?;
    rows.iter().map(BusMessage::from_row).collect()
}

/// The highest id written, 0 on an empty bus.
///
/// # Errors
/// A database error.
pub async fn max_id(exec: &mut impl DbExec) -> Result<i64, ExecError> {
    let rows = exec
        .fetch_all(&Sql::new(
            r#"SELECT COALESCE(MAX("Id"), 0) AS "MaxId" FROM "FerrofinBusMessages""#,
        ))
        .await?;
    rows.first()
        .map_or(Ok(0), |row| required_integer(row, "MaxId"))
}

/// The lowest id still on the bus, `None` when it is empty.
///
/// # Errors
/// A database error.
pub async fn min_id(exec: &mut impl DbExec) -> Result<Option<i64>, ExecError> {
    let rows = exec
        .fetch_all(&Sql::new(
            r#"SELECT MIN("Id") AS "MinId" FROM "FerrofinBusMessages""#,
        ))
        .await?;
    Ok(rows.first().and_then(|row| row.integer("MinId")))
}

/// A pod's saved read position for `topic`.
///
/// # Errors
/// A database error.
pub async fn cursor(
    exec: &mut impl DbExec,
    instance_id: &str,
    topic: &str,
) -> Result<Option<i64>, ExecError> {
    let mut sql = Sql::new(
        r#"SELECT "LastSeenId" FROM "FerrofinBusCursors" WHERE "InstanceId" = ? AND "Topic" = ?"#,
    );
    sql.bind(Value::Text(instance_id.to_owned()));
    sql.bind(Value::Text(topic.to_owned()));
    let rows = exec.fetch_all(&sql).await?;
    Ok(rows.first().and_then(|row| row.integer("LastSeenId")))
}

/// Saves a pod's read position for `topic`, stamped with the database clock.
///
/// # Errors
/// A database error.
pub async fn save_cursor(
    exec: &mut impl DbExec,
    instance_id: &str,
    topic: &str,
    last_seen_id: i64,
) -> Result<(), ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"INSERT INTO "FerrofinBusCursors" ("InstanceId", "Topic", "LastSeenId", "UpdatedAtMs")
           VALUES (?, ?, ?, {now})
           ON CONFLICT ("InstanceId", "Topic") DO UPDATE SET
               "LastSeenId" = excluded."LastSeenId",
               "UpdatedAtMs" = excluded."UpdatedAtMs""#
    ));
    sql.bind(Value::Text(instance_id.to_owned()));
    sql.bind(Value::Text(topic.to_owned()));
    sql.bind(Value::Integer(last_seen_id));
    exec.execute(&sql).await?;
    Ok(())
}

/// Deletes the bus rows that have expired. Idempotent, so every pod may do it.
///
/// # Errors
/// A database error.
pub async fn prune(exec: &mut impl DbExec) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    exec.execute(&Sql::new(format!(
        r#"DELETE FROM "FerrofinBusMessages" WHERE "ExpiresAtMs" <= {now}"#
    )))
    .await
}

/// Registers a pod, or refreshes its presence row, stamped with the database
/// clock. `StartedAtMs` is kept from the first registration.
///
/// # Errors
/// A database error.
pub async fn register_instance(
    exec: &mut impl DbExec,
    id: &str,
    pod_name: Option<&str>,
    version: &str,
    role: &str,
    ttl_ms: i64,
) -> Result<(), ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"INSERT INTO "FerrofinInstances"
               ("Id", "PodName", "Version", "Role", "StartedAtMs", "HeartbeatAtMs", "ExpiresAtMs")
           VALUES (?, ?, ?, ?, {now}, {now}, {now} + ?)
           ON CONFLICT ("Id") DO UPDATE SET
               "PodName" = excluded."PodName",
               "Version" = excluded."Version",
               "Role" = excluded."Role",
               "HeartbeatAtMs" = excluded."HeartbeatAtMs",
               "ExpiresAtMs" = excluded."ExpiresAtMs""#
    ));
    sql.bind(Value::Text(id.to_owned()));
    bind_optional_text(&mut sql, pod_name);
    sql.bind(Value::Text(version.to_owned()));
    sql.bind(Value::Text(role.to_owned()));
    sql.bind(Value::Integer(ttl_ms));
    exec.execute(&sql).await?;
    Ok(())
}

/// Records what one pod can transcode with and its slot caps. Written once at
/// boot; a heartbeat does not touch it. Zero rows means its presence row is
/// gone.
///
/// # Errors
/// A database error.
pub async fn set_instance_capabilities(
    exec: &mut impl DbExec,
    id: &str,
    capabilities: &str,
    max_jobs: i64,
    max_hw_jobs: i64,
) -> Result<u64, ExecError> {
    let mut sql = Sql::new(
        r#"UPDATE "FerrofinInstances"
              SET "Capabilities" = ?, "MaxJobs" = ?, "MaxHwJobs" = ?
            WHERE "Id" = ?"#,
    );
    sql.bind(Value::Text(capabilities.to_owned()));
    sql.bind(Value::Integer(max_jobs));
    sql.bind(Value::Integer(max_hw_jobs));
    sql.bind(Value::Text(id.to_owned()));
    exec.execute(&sql).await
}

/// Refreshes one pod's heartbeat and role. Zero rows means its presence row is
/// gone.
///
/// # Errors
/// A database error.
pub async fn heartbeat_instance(
    exec: &mut impl DbExec,
    id: &str,
    role: &str,
    ttl_ms: i64,
) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinInstances"
              SET "Role" = ?, "HeartbeatAtMs" = {now}, "ExpiresAtMs" = {now} + ?
            WHERE "Id" = ?"#
    ));
    sql.bind(Value::Text(role.to_owned()));
    sql.bind(Value::Integer(ttl_ms));
    sql.bind(Value::Text(id.to_owned()));
    exec.execute(&sql).await
}

/// The pods whose presence has not expired, in registration order.
///
/// # Errors
/// A database error.
pub async fn live_instances(exec: &mut impl DbExec) -> Result<Vec<InstanceRow>, ExecError> {
    let now = now_ms(exec.dialect());
    let rows = exec
        .fetch_all(&Sql::new(format!(
            r#"SELECT {INSTANCE_COLUMNS} FROM "FerrofinInstances"
               WHERE "ExpiresAtMs" > {now} ORDER BY "StartedAtMs", "Id""#
        )))
        .await?;
    rows.iter().map(InstanceRow::from_row).collect()
}

/// Deletes the pods whose presence has expired.
///
/// # Errors
/// A database error.
pub async fn prune_instances(exec: &mut impl DbExec) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    exec.execute(&Sql::new(format!(
        r#"DELETE FROM "FerrofinInstances" WHERE "ExpiresAtMs" <= {now}"#
    )))
    .await
}

/// Removes one pod's presence row (a clean shutdown).
///
/// # Errors
/// A database error.
pub async fn remove_instance(exec: &mut impl DbExec, id: &str) -> Result<u64, ExecError> {
    let mut sql = Sql::new(r#"DELETE FROM "FerrofinInstances" WHERE "Id" = ?"#);
    sql.bind(Value::Text(id.to_owned()));
    exec.execute(&sql).await
}

/// Creates `key`'s version row if it does not exist yet, so it can be locked.
///
/// # Errors
/// A database error.
pub async fn ensure_config_version(exec: &mut impl DbExec, key: &str) -> Result<(), ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"INSERT INTO "FerrofinConfigVersions" ("Key", "Version", "UpdatedAtMs", "UpdatedBy")
           VALUES (?, 0, {now}, NULL)
           ON CONFLICT ("Key") DO NOTHING"#
    ));
    sql.bind(Value::Text(key.to_owned()));
    exec.execute(&sql).await?;
    Ok(())
}

/// Locks `key`'s version row for the rest of the transaction and returns its
/// version: the cross-pod critical section of a configuration write.
///
/// PostgreSQL takes the row lock (`FOR UPDATE`), released at transaction end
/// even on a crash. SQLite has no `FOR UPDATE` and needs none: its writer pool
/// is one connection, so one write transaction at a time already serialises
/// writers, and the process-wide configuration lock stays for the file write.
/// [`ensure_config_version`] must have run first in the same transaction.
///
/// # Errors
/// A database error, or no row for `key`.
pub async fn lock_config_version(exec: &mut impl DbExec, key: &str) -> Result<i64, ExecError> {
    let mut sql = Sql::new(r#"SELECT "Version" FROM "FerrofinConfigVersions" WHERE "Key" = ?"#);
    if exec.dialect() == crate::backend::DbDialect::Postgres {
        sql.push(" FOR UPDATE");
    }
    sql.bind(Value::Text(key.to_owned()));
    let rows = exec.fetch_all(&sql).await?;
    rows.first()
        .ok_or_else(|| ExecError::MissingColumn("Version".to_owned()))
        .and_then(|row| required_integer(row, "Version"))
}

/// Bumps `key`'s version after its document was written, and returns the new
/// version.
///
/// # Errors
/// A database error, or no row for `key`.
pub async fn bump_config_version(
    exec: &mut impl DbExec,
    key: &str,
    updated_by: Option<&str>,
) -> Result<i64, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinConfigVersions"
              SET "Version" = "Version" + 1, "UpdatedAtMs" = {now}, "UpdatedBy" = ?
            WHERE "Key" = ?
        RETURNING "Version""#
    ));
    bind_optional_text(&mut sql, updated_by);
    sql.bind(Value::Text(key.to_owned()));
    let rows = exec.fetch_all(&sql).await?;
    rows.first()
        .ok_or_else(|| ExecError::MissingColumn("Version".to_owned()))
        .and_then(|row| required_integer(row, "Version"))
}

/// Serialises a named piece of work across pods for the rest of the
/// transaction: the `sweep:syncplay`-style lease of the HA design (section
/// 4.7), in its advisory-lock form.
///
/// PostgreSQL takes the transaction-scoped advisory lock, released at
/// transaction end even on a crash; SQLite already has one writer connection,
/// so it needs nothing. The key is a 63-bit FNV-1a of `name`, so every pod
/// computes the same number (`hashtext` is not guaranteed stable across
/// PostgreSQL versions).
///
/// `FerrofinLeases` (the design's fencing-token lease table) arrives in a later
/// phase; this guard gives the sweeps their single-runner property today
/// without a schema of its own.
///
/// # Errors
/// A database error.
pub async fn lock_named(exec: &mut impl DbExec, name: &str) -> Result<(), ExecError> {
    if exec.dialect() != crate::backend::DbDialect::Postgres {
        return Ok(());
    }
    let mut sql = Sql::new("SELECT pg_advisory_xact_lock(?)");
    sql.bind(Value::Integer(named_lock_key(name)));
    exec.execute(&sql).await?;
    Ok(())
}

/// The advisory-lock key of one name: a 63-bit FNV-1a, as `lock_admission`
/// does for a user id.
fn named_lock_key(name: &str) -> i64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in name.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    i64::try_from(hash & 0x7fff_ffff_ffff_ffff).unwrap_or(i64::MAX)
}
