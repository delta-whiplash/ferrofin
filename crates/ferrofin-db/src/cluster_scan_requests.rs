//! The HA scan queue's SQL: coalescing requests, claiming one, and recovering a
//! crashed worker's row.
//!
//! The table is created by migration `0059_cluster_leases.sql`; the runtime
//! that drives it lives in `ferrofin-core`'s library manager
//! (`docs/investigations/postgres-ha-state-design.md`, section 4.8). Everything
//! here runs through the neutral executor ([`DbExec`]), and every deadline is
//! the database clock ([`now_ms`]).
//!
//! On SQLite the table exists and the functions work, but the single process
//! keeps its in-memory queue; only the PostgreSQL worker claims rows.

use crate::backend::DbDialect;
use crate::dialect::{Sql, now_ms};
use crate::executor::{DbExec, DbRow, ExecError};
use crate::transfer::Value;

/// One row of `FerrofinScanRequests`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ScanRequestRecord {
    /// The queue id.
    pub id: i64,
    /// The coalescing key (target kind + id).
    pub request_key: String,
    /// `all | library | paths | changed | items | artist`.
    pub target_kind: String,
    /// The library, path set, item or artist the key names.
    pub target_id: Option<String>,
    /// 0 = priority lane, 1 = pending.
    pub priority: i64,
    /// `pending | running | completed | failed | cancelled`.
    pub status: String,
    /// Who asked (a user id, `scheduler`, `monitor`, ...).
    pub requested_by: Option<String>,
    /// When it was queued, in database milliseconds.
    pub requested_at_ms: i64,
    /// The pod running it.
    pub claimed_by: Option<String>,
    /// When it was claimed, in database milliseconds.
    pub claimed_at_ms: Option<i64>,
    /// The fence a claimant takes and a write must still hold.
    pub fencing_token: i64,
    /// How many times it has been claimed.
    pub attempt: i64,
    /// The worker's last heartbeat, in database milliseconds.
    pub heartbeat_at_ms: Option<i64>,
    /// When the claim lapses, in database milliseconds.
    pub expires_at_ms: Option<i64>,
    /// When it ended, in database milliseconds.
    pub finished_at_ms: Option<i64>,
    /// The outcome JSON.
    pub result: Option<String>,
}

/// Every column, in table order.
const COLUMNS: &str = r#""Id", "RequestKey", "TargetKind", "TargetId", "Priority", "Status",
    "RequestedBy", "RequestedAtMs", "ClaimedBy", "ClaimedAtMs", "FencingToken", "Attempt",
    "HeartbeatAtMs", "ExpiresAtMs", "FinishedAtMs", "Result""#;

impl ScanRequestRecord {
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
            id: integer("Id")?,
            request_key: text("RequestKey")?,
            target_kind: text("TargetKind")?,
            target_id: row.text("TargetId").map(ToOwned::to_owned),
            priority: integer("Priority")?,
            status: text("Status")?,
            requested_by: row.text("RequestedBy").map(ToOwned::to_owned),
            requested_at_ms: integer("RequestedAtMs")?,
            claimed_by: row.text("ClaimedBy").map(ToOwned::to_owned),
            claimed_at_ms: row.integer("ClaimedAtMs"),
            fencing_token: integer("FencingToken")?,
            attempt: integer("Attempt")?,
            heartbeat_at_ms: row.integer("HeartbeatAtMs"),
            expires_at_ms: row.integer("ExpiresAtMs"),
            finished_at_ms: row.integer("FinishedAtMs"),
            result: row.text("Result").map(ToOwned::to_owned),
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

/// Queues `request`, coalescing onto an active row with the same key: returns
/// the new row's id, or `None` when one is already pending or running.
///
/// # Errors
/// A database error.
pub async fn enqueue(
    exec: &mut impl DbExec,
    request: &ScanRequestRecord,
) -> Result<Option<i64>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"INSERT INTO "FerrofinScanRequests"
               ("RequestKey", "TargetKind", "TargetId", "Priority", "Status", "RequestedBy",
                "RequestedAtMs", "FencingToken", "Attempt")
           VALUES (?, ?, ?, ?, 'pending', ?, {now}, 0, 0)
           ON CONFLICT DO NOTHING
           RETURNING "Id""#
    ));
    sql.bind(Value::Text(request.request_key.clone()));
    sql.bind(Value::Text(request.target_kind.clone()));
    bind_optional_text(&mut sql, request.target_id.as_deref());
    sql.bind(Value::Integer(request.priority));
    bind_optional_text(&mut sql, request.requested_by.as_deref());
    let rows = exec.fetch_all(&sql).await?;
    Ok(rows.first().and_then(|row| row.integer("Id")))
}

/// Claims the next pending request for `owner` for `ttl_ms`, bumping its fence
/// and attempt. `None` when the queue is empty.
///
/// PostgreSQL uses `FOR UPDATE SKIP LOCKED` so two workers never pick the same
/// row; SQLite has one writer connection, so its plain sub-select is already
/// exclusive (the gated path the design describes).
///
/// # Errors
/// A database error.
pub async fn claim(
    exec: &mut impl DbExec,
    owner: &str,
    ttl_ms: i64,
) -> Result<Option<ScanRequestRecord>, ExecError> {
    let now = now_ms(exec.dialect());
    let skip_locked = if exec.dialect() == DbDialect::Postgres {
        " FOR UPDATE SKIP LOCKED"
    } else {
        ""
    };
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinScanRequests"
              SET "Status" = 'running', "ClaimedBy" = ?, "ClaimedAtMs" = {now},
                  "FencingToken" = "FencingToken" + 1, "Attempt" = "Attempt" + 1,
                  "HeartbeatAtMs" = {now}, "ExpiresAtMs" = {now} + ?
            WHERE "Id" = (SELECT "Id" FROM "FerrofinScanRequests"
                           WHERE "Status" = 'pending'
                           ORDER BY "Priority", "Id" LIMIT 1{skip_locked})
           RETURNING {COLUMNS}"#
    ));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(ttl_ms));
    let rows = exec.fetch_all(&sql).await?;
    rows.first().map(ScanRequestRecord::from_row).transpose()
}

/// Claims one specific pending request for `owner` for `ttl_ms`, bumping its
/// fence and attempt; `None` when another worker claimed it first (or it is no
/// longer pending).
///
/// The runtime enqueues the request it is about to run and claims that row:
/// [`claim`] takes the oldest pending one, which may be another pod's.
///
/// # Errors
/// A database error.
pub async fn claim_by_id(
    exec: &mut impl DbExec,
    id: i64,
    owner: &str,
    ttl_ms: i64,
) -> Result<Option<ScanRequestRecord>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinScanRequests"
              SET "Status" = 'running', "ClaimedBy" = ?, "ClaimedAtMs" = {now},
                  "FencingToken" = "FencingToken" + 1, "Attempt" = "Attempt" + 1,
                  "HeartbeatAtMs" = {now}, "ExpiresAtMs" = {now} + ?
            WHERE "Id" = ? AND "Status" = 'pending'
           RETURNING {COLUMNS}"#
    ));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(ttl_ms));
    sql.bind(Value::Integer(id));
    let rows = exec.fetch_all(&sql).await?;
    rows.first().map(ScanRequestRecord::from_row).transpose()
}

/// Pushes a running claim's expiry out; `false` means the claim was lost.
///
/// # Errors
/// A database error.
pub async fn heartbeat(
    exec: &mut impl DbExec,
    id: i64,
    owner: &str,
    token: i64,
    ttl_ms: i64,
) -> Result<bool, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinScanRequests"
              SET "HeartbeatAtMs" = {now}, "ExpiresAtMs" = {now} + ?
            WHERE "Id" = ? AND "Status" = 'running' AND "ClaimedBy" = ?
              AND "FencingToken" = ? AND "ExpiresAtMs" > {now}"#
    ));
    sql.bind(Value::Integer(ttl_ms));
    sql.bind(Value::Integer(id));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// Ends a claim with `status` and `result`; `false` means the claim was lost
/// and the outcome is discarded.
///
/// # Errors
/// A database error.
pub async fn finish(
    exec: &mut impl DbExec,
    id: i64,
    owner: &str,
    token: i64,
    status: &str,
    result: Option<&str>,
) -> Result<bool, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinScanRequests"
              SET "Status" = ?, "FinishedAtMs" = {now}, "Result" = ?,
                  "ExpiresAtMs" = NULL
            WHERE "Id" = ? AND "Status" = 'running' AND "ClaimedBy" = ?
              AND "FencingToken" = ?"#
    ));
    sql.bind(Value::Text(status.to_owned()));
    bind_optional_text(&mut sql, result);
    sql.bind(Value::Integer(id));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// Returns a crashed worker's running rows to `pending` (attempt and fence
/// preserved, so the re-claim bumps both); returns how many.
///
/// # Errors
/// A database error.
pub async fn reset_expired(exec: &mut impl DbExec) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    exec.execute(&Sql::new(format!(
        r#"UPDATE "FerrofinScanRequests"
              SET "Status" = 'pending', "ClaimedBy" = NULL, "ClaimedAtMs" = NULL,
                  "HeartbeatAtMs" = NULL, "ExpiresAtMs" = NULL
            WHERE "Status" = 'running' AND "ExpiresAtMs" <= {now}"#
    )))
    .await
}

/// Cancels every active request with `request_key`; returns how many.
///
/// # Errors
/// A database error.
pub async fn cancel(exec: &mut impl DbExec, request_key: &str) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinScanRequests"
              SET "Status" = 'cancelled', "FinishedAtMs" = {now}, "ExpiresAtMs" = NULL
            WHERE "RequestKey" = ? AND "Status" IN ('pending', 'running')"#
    ));
    sql.bind(Value::Text(request_key.to_owned()));
    exec.execute(&sql).await
}

/// The active request for `request_key`, if any.
///
/// # Errors
/// A database error.
pub async fn active(
    exec: &mut impl DbExec,
    request_key: &str,
) -> Result<Option<ScanRequestRecord>, ExecError> {
    let mut select = Sql::new(format!(
        r#"SELECT {COLUMNS} FROM "FerrofinScanRequests"
            WHERE "RequestKey" = ? AND "Status" IN ('pending', 'running')"#
    ));
    select.bind(Value::Text(request_key.to_owned()));
    let rows = exec.fetch_all(&select).await?;
    rows.first().map(ScanRequestRecord::from_row).transpose()
}

/// How many rows are active.
///
/// # Errors
/// A database error.
pub async fn active_count(exec: &mut impl DbExec) -> Result<i64, ExecError> {
    let rows = exec
        .fetch_all(&Sql::new(
            r#"SELECT COUNT(*) AS "Total" FROM "FerrofinScanRequests"
                WHERE "Status" IN ('pending', 'running')"#,
        ))
        .await?;
    Ok(rows
        .first()
        .and_then(|row| row.integer("Total"))
        .unwrap_or(0))
}

/// One row by id.
///
/// # Errors
/// A database error.
pub async fn by_id(
    exec: &mut impl DbExec,
    id: i64,
) -> Result<Option<ScanRequestRecord>, ExecError> {
    let mut select = Sql::new(format!(
        r#"SELECT {COLUMNS} FROM "FerrofinScanRequests" WHERE "Id" = ?"#
    ));
    select.bind(Value::Integer(id));
    let rows = exec.fetch_all(&select).await?;
    rows.first().map(ScanRequestRecord::from_row).transpose()
}
