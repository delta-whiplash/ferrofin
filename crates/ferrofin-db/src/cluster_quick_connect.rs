//! The HA Quick Connect table's SQL: pending and authorized pairing requests.
//!
//! The table is created by migration `0058_cluster_syncplay_quickconnect.sql`;
//! the runtime that drives it lives in `ferrofin-core`'s Quick Connect manager
//! (`docs/investigations/postgres-ha-state-design.md`, section 4.6). Everything
//! here runs through the neutral executor ([`DbExec`]) so the same statements
//! run on SQLite and PostgreSQL, and every deadline is compared with the
//! database clock ([`now_ms`]), never a process clock.
//!
//! On SQLite the table exists and the functions work, but the server keeps its
//! single-process maps ([`DatabaseBackend::Postgres`](crate::backend::DatabaseBackend)
//! decides); the single process keeps its in-process behaviour.
//!
//! `Result` is the one column beyond the design's list: the C# manager keeps the
//! `AuthenticationResult` minted at authorization, and the secret exchange
//! answers its session and access token as they are instead of authenticating
//! again (`ferrofin_traits::security::QuickConnect`). The JSON is that result.

use crate::dialect::{Sql, now_ms};
use crate::executor::{DbExec, DbRow, ExecError};
use crate::transfer::Value;

/// One row of `FerrofinQuickConnectRequests`.
///
/// Times are database milliseconds; `authenticated` and the one-time
/// `claimed_at_ms` are the pairing's state machine.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RequestRecord {
    /// The user-facing code.
    pub code: String,
    /// The secret given to the device.
    pub secret: String,
    /// The authorizing user, in Jellyfin's stored GUID form; `None` until
    /// authorized.
    pub user_id: Option<String>,
    /// The requesting device id.
    pub device_id: Option<String>,
    /// The requesting device name.
    pub device_name: Option<String>,
    /// The requesting client application.
    pub client: Option<String>,
    /// The client application version.
    pub application_version: Option<String>,
    /// The initiating remote address.
    pub remote_ip: Option<String>,
    /// Whether the code was authorized (0/1).
    pub authenticated: i64,
    /// When the secret was exchanged, in database milliseconds (`None` = not
    /// yet): one-time use is this claim.
    pub claimed_at_ms: Option<i64>,
    /// When the request was created, in database milliseconds.
    pub created_at_ms: i64,
    /// When it stops being valid, in database milliseconds.
    pub expires_at_ms: i64,
    /// The authorized `AuthenticationResultData` JSON, written on authorize.
    pub result: Option<String>,
}

/// Every column, in table order.
const COLUMNS: &str = r#""Code", "Secret", "UserId", "DeviceId", "DeviceName", "Client",
    "ApplicationVersion", "RemoteIp", "Authenticated", "ClaimedAtMs", "CreatedAtMs",
    "ExpiresAtMs", "Result""#;

impl RequestRecord {
    /// Reads one row.
    fn from_row(row: &DbRow) -> Result<Self, ExecError> {
        let required_text = |column: &str| {
            row.text(column)
                .map(ToOwned::to_owned)
                .ok_or_else(|| ExecError::MissingColumn(column.to_owned()))
        };
        let required_integer = |column: &str| {
            row.integer(column)
                .ok_or_else(|| ExecError::MissingColumn(column.to_owned()))
        };
        Ok(Self {
            code: required_text("Code")?,
            secret: required_text("Secret")?,
            user_id: row.text("UserId").map(ToOwned::to_owned),
            device_id: row.text("DeviceId").map(ToOwned::to_owned),
            device_name: row.text("DeviceName").map(ToOwned::to_owned),
            client: row.text("Client").map(ToOwned::to_owned),
            application_version: row.text("ApplicationVersion").map(ToOwned::to_owned),
            remote_ip: row.text("RemoteIp").map(ToOwned::to_owned),
            authenticated: required_integer("Authenticated")?,
            claimed_at_ms: row.integer("ClaimedAtMs"),
            created_at_ms: required_integer("CreatedAtMs")?,
            expires_at_ms: required_integer("ExpiresAtMs")?,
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

/// Deletes every request whose expiry passed, and returns how many.
///
/// # Errors
/// A database error.
pub async fn expire(exec: &mut impl DbExec) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    exec.execute(&Sql::new(format!(
        r#"DELETE FROM "FerrofinQuickConnectRequests" WHERE "ExpiresAtMs" <= {now}"#
    )))
    .await
}

/// Inserts one request, expiring `ttl_ms` from the database clock.
///
/// # Errors
/// A database error.
pub async fn insert(
    exec: &mut impl DbExec,
    request: &RequestRecord,
    ttl_ms: i64,
) -> Result<(), ExecError> {
    let now = now_ms(exec.dialect());
    let mut insert = Sql::new(format!(
        r#"INSERT INTO "FerrofinQuickConnectRequests"
               ("Code", "Secret", "UserId", "DeviceId", "DeviceName", "Client",
                "ApplicationVersion", "RemoteIp", "Authenticated", "ClaimedAtMs",
                "CreatedAtMs", "ExpiresAtMs", "Result")
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, {now}, {now} + ?, NULL)"#
    ));
    insert.bind(Value::Text(request.code.clone()));
    insert.bind(Value::Text(request.secret.clone()));
    bind_optional_text(&mut insert, request.user_id.as_deref());
    bind_optional_text(&mut insert, request.device_id.as_deref());
    bind_optional_text(&mut insert, request.device_name.as_deref());
    bind_optional_text(&mut insert, request.client.as_deref());
    bind_optional_text(&mut insert, request.application_version.as_deref());
    bind_optional_text(&mut insert, request.remote_ip.as_deref());
    insert.bind(Value::Integer(ttl_ms));
    exec.execute(&insert).await?;
    Ok(())
}

/// The request with `code`, if any.
///
/// # Errors
/// A database error.
pub async fn by_code(
    exec: &mut impl DbExec,
    code: &str,
) -> Result<Option<RequestRecord>, ExecError> {
    let mut select = Sql::new(format!(
        r#"SELECT {COLUMNS} FROM "FerrofinQuickConnectRequests" WHERE "Code" = ?"#
    ));
    select.bind(Value::Text(code.to_owned()));
    let rows = exec.fetch_all(&select).await?;
    rows.first().map(RequestRecord::from_row).transpose()
}

/// The request with `secret`, if any.
///
/// # Errors
/// A database error.
pub async fn by_secret(
    exec: &mut impl DbExec,
    secret: &str,
) -> Result<Option<RequestRecord>, ExecError> {
    let mut select = Sql::new(format!(
        r#"SELECT {COLUMNS} FROM "FerrofinQuickConnectRequests" WHERE "Secret" = ?"#
    ));
    select.bind(Value::Text(secret.to_owned()));
    let rows = exec.fetch_all(&select).await?;
    rows.first().map(RequestRecord::from_row).transpose()
}

/// Every pending code, for drawing a free one.
///
/// # Errors
/// A database error.
pub async fn codes(exec: &mut impl DbExec) -> Result<Vec<String>, ExecError> {
    let rows = exec
        .fetch_all(&Sql::new(
            r#"SELECT "Code" FROM "FerrofinQuickConnectRequests""#,
        ))
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| row.text("Code").map(ToOwned::to_owned))
        .collect())
}

/// How many unauthenticated requests `remote_ip` holds.
///
/// # Errors
/// A database error.
pub async fn pending_for_ip(
    exec: &mut impl DbExec,
    remote_ip: Option<&str>,
) -> Result<i64, ExecError> {
    let mut select = match remote_ip {
        Some(_) => Sql::new(
            r#"SELECT COUNT(*) AS "Total" FROM "FerrofinQuickConnectRequests"
                WHERE "Authenticated" = 0 AND "RemoteIp" = ?"#,
        ),
        None => Sql::new(
            r#"SELECT COUNT(*) AS "Total" FROM "FerrofinQuickConnectRequests"
                WHERE "Authenticated" = 0 AND "RemoteIp" IS NULL"#,
        ),
    };
    if let Some(ip) = remote_ip {
        select.bind(Value::Text(ip.to_owned()));
    }
    let rows = exec.fetch_all(&select).await?;
    rows.first().map_or(Ok(0), |row| {
        row.integer("Total")
            .ok_or_else(|| ExecError::MissingColumn("Total".to_owned()))
    })
}

/// Deletes `count` of `remote_ip`'s oldest unauthenticated requests.
///
/// # Errors
/// A database error.
pub async fn drop_oldest_for_ip(
    exec: &mut impl DbExec,
    remote_ip: Option<&str>,
    count: i64,
) -> Result<u64, ExecError> {
    if count <= 0 {
        return Ok(0);
    }
    let mut sql = match remote_ip {
        Some(_) => Sql::new(
            r#"DELETE FROM "FerrofinQuickConnectRequests" WHERE "Code" IN (
                   SELECT "Code" FROM "FerrofinQuickConnectRequests"
                    WHERE "Authenticated" = 0 AND "RemoteIp" = ?
                    ORDER BY "CreatedAtMs", "Code" LIMIT ?)"#,
        ),
        None => Sql::new(
            r#"DELETE FROM "FerrofinQuickConnectRequests" WHERE "Code" IN (
                   SELECT "Code" FROM "FerrofinQuickConnectRequests"
                    WHERE "Authenticated" = 0 AND "RemoteIp" IS NULL
                    ORDER BY "CreatedAtMs", "Code" LIMIT ?)"#,
        ),
    };
    if let Some(ip) = remote_ip {
        sql.bind(Value::Text(ip.to_owned()));
    }
    sql.bind(Value::Integer(count));
    exec.execute(&sql).await
}

/// Marks `code` authorized, returning the request as it was, or `None` when it
/// is unknown, already authorized, expired or claimed.
///
/// The update is the guard: the winner of two concurrent authorizations is
/// decided by the database, before any await on session creation.
///
/// # Errors
/// A database error.
pub async fn claim_authorization(
    exec: &mut impl DbExec,
    code: &str,
) -> Result<Option<RequestRecord>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut update = Sql::new(format!(
        r#"UPDATE "FerrofinQuickConnectRequests" SET "Authenticated" = 1
            WHERE "Code" = ? AND "Authenticated" = 0 AND "ClaimedAtMs" IS NULL
              AND "ExpiresAtMs" > {now}"#
    ));
    update.bind(Value::Text(code.to_owned()));
    if exec.execute(&update).await? == 0 {
        return Ok(None);
    }
    let mut select = Sql::new(format!(
        r#"SELECT {COLUMNS} FROM "FerrofinQuickConnectRequests" WHERE "Code" = ?"#
    ));
    select.bind(Value::Text(code.to_owned()));
    let rows = exec.fetch_all(&select).await?;
    rows.first().map(RequestRecord::from_row).transpose()
}

/// Records the authorizing user and the minted result, and pushes the request's
/// expiry one minute out so the device can still observe the authorization.
///
/// # Errors
/// A database error.
pub async fn finish_authorization(
    exec: &mut impl DbExec,
    code: &str,
    user_id: &str,
    result_json: &str,
) -> Result<(), ExecError> {
    let now = now_ms(exec.dialect());
    let mut update = Sql::new(format!(
        r#"UPDATE "FerrofinQuickConnectRequests"
              SET "UserId" = ?, "Result" = ?, "ExpiresAtMs" = {now} + 60000
            WHERE "Code" = ?"#
    ));
    update.bind(Value::Text(user_id.to_owned()));
    update.bind(Value::Text(result_json.to_owned()));
    update.bind(Value::Text(code.to_owned()));
    exec.execute(&update).await?;
    Ok(())
}

/// Undoes [`claim_authorization`] after a failed session creation, so a
/// transient error does not burn the code.
///
/// # Errors
/// A database error.
pub async fn revert_authorization(exec: &mut impl DbExec, code: &str) -> Result<(), ExecError> {
    let mut update = Sql::new(
        r#"UPDATE "FerrofinQuickConnectRequests" SET "Authenticated" = 0 WHERE "Code" = ?"#,
    );
    update.bind(Value::Text(code.to_owned()));
    exec.execute(&update).await?;
    Ok(())
}

/// Claims the authorized request `secret` one time, returning its stored
/// result. The second caller gets no row.
///
/// # Errors
/// A database error.
pub async fn claim(
    exec: &mut impl DbExec,
    secret: &str,
) -> Result<Option<RequestRecord>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut update = Sql::new(format!(
        r#"UPDATE "FerrofinQuickConnectRequests" SET "ClaimedAtMs" = {now}
            WHERE "Secret" = ? AND "Authenticated" = 1 AND "ClaimedAtMs" IS NULL
              AND "ExpiresAtMs" > {now}"#
    ));
    update.bind(Value::Text(secret.to_owned()));
    if exec.execute(&update).await? == 0 {
        return Ok(None);
    }
    by_secret(exec, secret).await
}
