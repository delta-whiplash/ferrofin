//! A whole PostgreSQL database staged as a SQLite file (`RT-02`, `RT-12`).
//!
//! `db-migrate --from postgres --to sqlite` and `export-jellyfin` on a
//! PostgreSQL-backed server both need the same thing: the server's database as
//! a Ferrofin SQLite file the SQLite-only tools can read. The copy tool
//! ([`copy_all_to_sqlite`]) carries the rows; this module owns the file around
//! it (a freshly migrated database, emptied of the rows the migrations seed)
//! and checks the result.

use std::path::Path;

use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

use crate::pg_schema::{read_postgres, read_sqlite};
use crate::transfer::{CopyReport, copy_all_to_sqlite};
use crate::{Database, DbError, Result};

/// Copies the whole PostgreSQL database at `source` into the SQLite file
/// `path`, which must be new or empty: migrates it to Ferrofin's schema,
/// empties it, copies every table with foreign keys off (rows arrive table by
/// table, in no dependency order), and checks `integrity_check` and
/// `foreign_key_check`.
///
/// # Errors
/// A database error, a value the SQLite side cannot hold
/// ([`DbError::Transfer`]), a PostgreSQL schema whose tables differ from this
/// build's SQLite schema, a copy that fails its checks
/// ([`DbError::CopyInconsistent`]), or a `path` that is not new or empty.
pub async fn copy_postgres_to_sqlite_file(
    source: &mut sqlx::PgConnection,
    path: &Path,
) -> Result<CopyReport> {
    if let Ok(metadata) = std::fs::metadata(path)
        && metadata.len() > 0
    {
        return Err(DbError::ExportRefused {
            reason: format!(
                "{} already exists and is not empty; point the copy at a new file",
                path.display()
            ),
        });
    }
    let target = Database::connect(&format!("sqlite://{}", path.display())).await?;
    target.run_migrations().await?;
    let writer = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(path)
                .foreign_keys(false),
        )
        .await?;

    let model = read_sqlite(&writer).await?;
    let source_model = read_postgres(source, "public").await?;
    // The SQLite side's model leaves sqlx's own bookkeeping table out (it is
    // the migrator's, not Ferrofin's), so the PostgreSQL side's is dropped
    // here too before the two are compared.
    let source_tables: Vec<&String> = source_model
        .tables
        .keys()
        .filter(|table| table.as_str() != "_sqlx_migrations")
        .collect();
    if !source_tables.iter().copied().eq(model.tables.keys()) {
        return Err(DbError::ExportRefused {
            reason: "the PostgreSQL and SQLite table sets differ (is the target a Ferrofin \
                     database of the same version?)"
                .to_owned(),
        });
    }
    for table in model.tables.keys() {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {}",
            crate::pg_schema::quote_ident(table)
        )))
        .execute(&writer)
        .await?;
    }
    sqlx::query("DELETE FROM sqlite_sequence")
        .execute(&writer)
        .await
        .ok();

    let report = copy_all_to_sqlite(source, &writer).await?;

    let integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(&writer)
        .await?;
    if integrity != "ok" {
        return Err(DbError::CopyInconsistent {
            reason: format!("integrity_check: {integrity}"),
        });
    }
    let dangling = sqlx::query("PRAGMA foreign_key_check")
        .fetch_all(&writer)
        .await?;
    if !dangling.is_empty() {
        return Err(DbError::CopyInconsistent {
            reason: format!("{} dangling foreign keys", dangling.len()),
        });
    }

    writer.close().await;
    target.close().await;
    Ok(report)
}
