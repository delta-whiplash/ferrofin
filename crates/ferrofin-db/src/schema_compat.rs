//! The schema compatibility level (`HA-10`, design section 5.3).
//!
//! A binary is ready to serve a database when the database's
//! `FerrofinMeta.SchemaCompatLevel` lies in this binary's
//! `[MIN_SCHEMA_COMPAT, MAX_SCHEMA_COMPAT]`. Expand migrations leave the level
//! alone, so the previous release stays ready during a rolling update; a
//! contract migration raises it in the same file that contracts.

use crate::dialect::Sql;
use crate::executor::{DbExec, ExecError};

/// The oldest database schema level this binary can serve.
pub const MIN_SCHEMA_COMPAT: i64 = 1;
/// The newest database schema level this binary can serve.
pub const MAX_SCHEMA_COMPAT: i64 = 1;

/// The level stored in `FerrofinMeta`, or 0 when it is missing or unreadable.
///
/// # Errors
/// A database error.
pub async fn level(exec: &mut impl DbExec) -> Result<i64, ExecError> {
    let rows = exec
        .fetch_all(&Sql::new(
            r#"SELECT "Value" FROM "FerrofinMeta" WHERE "Key" = 'SchemaCompatLevel'"#,
        ))
        .await?;
    Ok(rows
        .first()
        .and_then(|row| row.text("Value"))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(0))
}

/// Whether this binary can serve a database at `level`.
#[must_use]
pub fn is_compatible(level: i64) -> bool {
    (MIN_SCHEMA_COMPAT..=MAX_SCHEMA_COMPAT).contains(&level)
}
