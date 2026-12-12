//! The HA lease table's SQL: run exclusivity and leader election with
//! monotonic fencing tokens.
//!
//! The table is created by migration `0059_cluster_leases.sql`; the runtime
//! that drives it lives in `ferrofin-core`/`ferrofin-cluster`
//! (`docs/investigations/postgres-ha-state-design.md`, section 4.7).
//! Everything here runs through the neutral executor ([`DbExec`]) so the same
//! statements run on SQLite and PostgreSQL, and every deadline is compared with
//! the database clock ([`now_ms`]): a lease written by one pod expires on every
//! pod at the same instant (HA-15).
//!
//! A fencing token only ever grows. Acquire bumps it, so a holder that lost its
//! lease (expiry, another pod) can never write again: its renew and its fenced
//! writes match the old token and update nothing (I3, HA-14).

use crate::dialect::{Sql, now_ms};
use crate::executor::{DbExec, DbRow, ExecError};
use crate::transfer::Value;

/// How long a lease lives without a renew, in milliseconds: the design's
/// default (60 s), renewed every third of it.
pub const DEFAULT_TTL_MS: i64 = 60_000;

/// One row of `FerrofinLeases`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Lease {
    /// `task:<task key>`, `sweep:syncplay`, `scan:worker`, ...
    pub name: String,
    /// The pod holding it (`None` = free).
    pub owner_instance_id: Option<String>,
    /// The monotonic fence: bumped on every acquire.
    pub fencing_token: i64,
    /// When the current owner acquired it, in database milliseconds.
    pub acquired_at_ms: Option<i64>,
    /// When it last renewed, in database milliseconds.
    pub renewed_at_ms: Option<i64>,
    /// When it stops being valid, in database milliseconds (0 = free).
    pub expires_at_ms: i64,
    /// Free-form owner metadata.
    pub metadata: Option<String>,
}

/// Every column of `FerrofinLeases`, in table order.
const COLUMNS: &str = r#""Name", "OwnerInstanceId", "FencingToken", "AcquiredAtMs",
    "RenewedAtMs", "ExpiresAtMs", "Metadata""#;

impl Lease {
    /// Reads one row.
    fn from_row(row: &DbRow) -> Result<Self, ExecError> {
        Ok(Self {
            name: row
                .text("Name")
                .map(ToOwned::to_owned)
                .ok_or_else(|| ExecError::MissingColumn("Name".to_owned()))?,
            owner_instance_id: row.text("OwnerInstanceId").map(ToOwned::to_owned),
            fencing_token: row
                .integer("FencingToken")
                .ok_or_else(|| ExecError::MissingColumn("FencingToken".to_owned()))?,
            acquired_at_ms: row.integer("AcquiredAtMs"),
            renewed_at_ms: row.integer("RenewedAtMs"),
            expires_at_ms: row
                .integer("ExpiresAtMs")
                .ok_or_else(|| ExecError::MissingColumn("ExpiresAtMs".to_owned()))?,
            metadata: row.text("Metadata").map(ToOwned::to_owned),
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

/// Takes `name` for `owner` for `ttl_ms`, returning the fencing token, or
/// `None` when another owner holds an unexpired lease.
///
/// One atomic statement on both backends, as the design writes it: the
/// `ON CONFLICT` update only fires when the row is free or expired, and it
/// bumps the fence.
///
/// # Errors
/// A database error.
pub async fn acquire(
    exec: &mut impl DbExec,
    name: &str,
    owner: &str,
    ttl_ms: i64,
    metadata: Option<&str>,
) -> Result<Option<i64>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"INSERT INTO "FerrofinLeases"
               ("Name", "OwnerInstanceId", "FencingToken", "AcquiredAtMs", "RenewedAtMs",
                "ExpiresAtMs", "Metadata")
           VALUES (?, ?, 1, {now}, {now}, {now} + ?, ?)
           ON CONFLICT ("Name") DO UPDATE SET
               "OwnerInstanceId" = excluded."OwnerInstanceId",
               "FencingToken"   = "FerrofinLeases"."FencingToken" + 1,
               "AcquiredAtMs"   = excluded."AcquiredAtMs",
               "RenewedAtMs"    = excluded."RenewedAtMs",
               "ExpiresAtMs"    = excluded."ExpiresAtMs",
               "Metadata"       = excluded."Metadata"
            WHERE "FerrofinLeases"."OwnerInstanceId" IS NULL
               OR "FerrofinLeases"."ExpiresAtMs" < excluded."RenewedAtMs"
           RETURNING "FencingToken""#
    ));
    sql.bind(Value::Text(name.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(ttl_ms));
    bind_optional_text(&mut sql, metadata);
    let rows = exec.fetch_all(&sql).await?;
    Ok(rows.first().and_then(|row| row.integer("FencingToken")))
}

/// Pushes `name`'s expiry out for its current `(owner, token)`, returning
/// whether it still held it. A `false` means the lease was lost and the work
/// must stop at its next fence check.
///
/// # Errors
/// A database error.
pub async fn renew(
    exec: &mut impl DbExec,
    name: &str,
    owner: &str,
    token: i64,
    ttl_ms: i64,
) -> Result<bool, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinLeases"
              SET "RenewedAtMs" = {now}, "ExpiresAtMs" = {now} + ?
            WHERE "Name" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?
              AND "ExpiresAtMs" > {now}"#
    ));
    sql.bind(Value::Integer(ttl_ms));
    sql.bind(Value::Text(name.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// Releases `name` if `(owner, token)` still holds it; the fence stays, so a
/// later acquire gets a higher one.
///
/// # Errors
/// A database error.
pub async fn release(
    exec: &mut impl DbExec,
    name: &str,
    owner: &str,
    token: i64,
) -> Result<bool, ExecError> {
    let mut sql = Sql::new(
        r#"UPDATE "FerrofinLeases"
              SET "OwnerInstanceId" = NULL, "ExpiresAtMs" = 0
            WHERE "Name" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?"#,
    );
    sql.bind(Value::Text(name.to_owned()));
    sql.bind(Value::Text(owner.to_owned()));
    sql.bind(Value::Integer(token));
    Ok(exec.execute(&sql).await? == 1)
}

/// The lease row, if it exists.
///
/// # Errors
/// A database error.
pub async fn read(exec: &mut impl DbExec, name: &str) -> Result<Option<Lease>, ExecError> {
    let mut select = Sql::new(format!(
        r#"SELECT {COLUMNS} FROM "FerrofinLeases" WHERE "Name" = ?"#
    ));
    select.bind(Value::Text(name.to_owned()));
    let rows = exec.fetch_all(&select).await?;
    rows.first().map(Lease::from_row).transpose()
}

/// Whether `(owner, token)` still holds an unexpired `name`: the fence check
/// a write runs inside its own transaction before it touches the rows the
/// lease protects (I3).
///
/// # Errors
/// A database error.
pub async fn still_owned(
    exec: &mut impl DbExec,
    name: &str,
    owner: &str,
    token: i64,
) -> Result<bool, ExecError> {
    let now = now_ms(exec.dialect());
    let mut select = Sql::new(format!(
        r#"SELECT "FencingToken" FROM "FerrofinLeases"
            WHERE "Name" = ? AND "OwnerInstanceId" = ? AND "FencingToken" = ?
              AND "ExpiresAtMs" > {now}"#
    ));
    select.bind(Value::Text(name.to_owned()));
    select.bind(Value::Text(owner.to_owned()));
    select.bind(Value::Integer(token));
    Ok(!exec.fetch_all(&select).await?.is_empty())
}
