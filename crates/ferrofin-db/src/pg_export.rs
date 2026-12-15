//! A whole PostgreSQL database staged as a SQLite file (`RT-02`, `RT-12`).
//!
//! `db-migrate --from postgres --to sqlite` and `export-jellyfin` on a
//! PostgreSQL-backed server both need the same thing: the server's database as
//! a Ferrofin SQLite file the SQLite-only tools can read. The copy tool
//! ([`copy_all_to_sqlite`]) carries the rows; this module owns the file around
//! it (a freshly migrated database, emptied of the rows the migrations seed)
//! and checks the result.

use std::path::Path;

use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteSynchronous,
};

use crate::pg_schema::{read_postgres, read_sqlite};
use crate::transfer::{CopyReport, copy_all_to_sqlite};
use crate::{DbError, Result};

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
    // The output file is opened from connect options alone, never a
    // hand-built `sqlite://…` URL: a filename carrying `?`, `#` or a space
    // would be parsed as URL syntax (and `Database::connect` derives its
    // file path back out of that URL string, so an encoded name would lock
    // and snapshot a path that does not exist). The options below mirror
    // the ones `Database::connect` builds for a server file (WAL, NORMAL
    // synchronous, 30s busy timeout), with foreign keys off for the
    // migration run and the unordered copy that follows.
    crate::init_sqlite();
    let _process_lock = crate::process_lock::acquire(path)?;
    let writer = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(true)
                .foreign_keys(false)
                .journal_mode(SqliteJournalMode::Wal)
                .synchronous(SqliteSynchronous::Normal)
                .busy_timeout(std::time::Duration::from_secs(30)),
        )
        .await?;
    // Migrate the new/empty file here, on the writer connection, instead of
    // through a `Database` handle: the passes a boot runs before migrating
    // (adopting a Jellyfin database, snapshotting the file) are provably
    // no-ops on a file this function has just required to be new or empty,
    // and the passes that matter — the migrator with foreign keys off, the
    // username repair `run_migrations` runs after it, the planner-statistics
    // drop and the foreign-key check `connect` runs after it — are the ones
    // below. The by-name presentation-key backfill closes the pass, as in
    // `run_migrations`.
    {
        let mut conn = writer.acquire().await?;
        crate::normalized_usernames::preflight(&mut conn).await?;
        crate::database::MIGRATOR.run(&mut *conn).await?;
        crate::normalized_usernames::repair(&mut conn).await?;
        let stats: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' \
             AND name IN ('sqlite_stat1', 'sqlite_stat4')",
        )
        .fetch_one(&mut *conn)
        .await?;
        if stats > 0 {
            sqlx::raw_sql("DROP TABLE IF EXISTS sqlite_stat1; DROP TABLE IF EXISTS sqlite_stat4;")
                .execute(&mut *conn)
                .await?;
        }
        let violations: i64 = sqlx::query_scalar("SELECT count(*) FROM pragma_foreign_key_check")
            .fetch_one(&mut *conn)
            .await?;
        if violations > 0 {
            return Err(DbError::CopyInconsistent {
                reason: format!("{violations} dangling foreign keys after migrating the target"),
            });
        }
    }
    crate::presentation_key::backfill_by_name_presentation_keys(&writer).await?;

    let model = read_sqlite(&writer).await?;
    // The schema the source connection sees first, not a hardcoded `public`:
    // a connection opened on a custom schema (a test schema, or a deployment
    // whose `search_path` differs) holds its tables there, and reading
    // `public` would compare — and then copy — the wrong schema. The same
    // `current_schema()` read `pg_upgrade` and `postgres_integrity` use.
    let schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(&mut *source)
        .await?;
    let source_model = read_postgres(source, &schema).await?;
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
    clear_sqlite_sequence(&writer).await?;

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
    Ok(report)
}

/// Empties `sqlite_sequence` (the `AUTOINCREMENT` high-water marks the
/// migrations seeded), so the copy's own rows start from the source's marks.
///
/// `sqlite_sequence` exists only once an `AUTOINCREMENT` table has been
/// created, so on a database without one this statement fails with "no such
/// table: sqlite_sequence" — the one error ignored here. Every other error
/// (busy/locked included) propagates: proceeding past a failed clear would
/// silently restart sequences from the seeded marks.
async fn clear_sqlite_sequence(writer: &SqlitePool) -> Result<()> {
    match sqlx::query("DELETE FROM sqlite_sequence")
        .execute(writer)
        .await
    {
        Ok(_) => Ok(()),
        Err(sqlx::Error::Database(error))
            if error.message().contains("no such table")
                && error.message().contains("sqlite_sequence") =>
        {
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use sqlx::{ConnectOptions as _, Connection as _, PgConnection};

    use super::clear_sqlite_sequence;
    use crate::Database;

    /// A database with no `AUTOINCREMENT` table has no `sqlite_sequence`:
    /// clearing it is a no-op, not an error.
    #[tokio::test]
    async fn clear_tolerates_a_missing_sqlite_sequence() {
        let db = Database::connect_in_memory().await.expect("in-memory");
        clear_sqlite_sequence(db.pool()).await.expect("clear");
    }

    /// With the table present, its seeded rows are emptied.
    #[tokio::test]
    async fn clear_empties_sqlite_sequence() {
        let db = Database::connect_in_memory().await.expect("in-memory");
        let pool = db.pool();
        sqlx::query("CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT) STRICT")
            .execute(pool)
            .await
            .expect("create");
        sqlx::query("INSERT INTO t (name) VALUES ('one'), ('two')")
            .execute(pool)
            .await
            .expect("insert");
        let seeded: i64 = sqlx::query_scalar("SELECT seq FROM sqlite_sequence WHERE name = 't'")
            .fetch_one(pool)
            .await
            .expect("seeded mark");
        assert_eq!(seeded, 2);

        clear_sqlite_sequence(pool).await.expect("clear");

        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM sqlite_sequence")
            .fetch_one(pool)
            .await
            .expect("count");
        assert_eq!(left, 0);
    }

    /// A locked database is not the missing-table case: the error propagates
    /// instead of being swallowed and the copy proceeding.
    #[tokio::test]
    async fn clear_propagates_a_locked_database() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("locked.db");
        let holder = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .expect("holder pool");
        sqlx::query("CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT) STRICT")
            .execute(&holder)
            .await
            .expect("create");
        let mut conn = holder.acquire().await.expect("holder connection");
        sqlx::query("BEGIN EXCLUSIVE")
            .execute(&mut *conn)
            .await
            .expect("lock");
        let contender = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true)
                    .busy_timeout(std::time::Duration::ZERO),
            )
            .await
            .expect("contender pool");

        let error = clear_sqlite_sequence(&contender)
            .await
            .expect_err("a locked database must not be ignored");
        assert!(
            error.to_string().contains("locked") || error.to_string().contains("busy"),
            "{error}"
        );

        sqlx::query("ROLLBACK")
            .execute(&mut *conn)
            .await
            .expect("unlock");
        drop(conn);
        contender.close().await;
        holder.close().await;
    }

    /// RT-12 at the crate seam: copying from a connection whose current
    /// schema is not `public` reads that schema (model and rows), and an
    /// output path carrying URL syntax (`?`, `#`, a space) still lands in
    /// the file the caller named. Skipped without the test server.
    #[tokio::test]
    async fn copy_reads_the_connections_current_schema() {
        let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL export probe");
            return;
        };
        let schema = format!("pgexport_{}", std::process::id());
        let quoted = crate::pg_schema::quote_ident(&schema);
        let mut admin = PgConnection::connect(&url).await.expect("admin connection");
        for statement in [
            format!("DROP SCHEMA IF EXISTS {quoted} CASCADE"),
            format!("CREATE SCHEMA {quoted}"),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .execute(&mut admin)
                .await
                .expect("admin statement");
        }

        let db = Database::connect_postgres_in_schema(&url, &schema)
            .await
            .expect("postgres handle");
        db.run_migrations().await.expect("migrate the schema");
        db.meta_set("pg_export_marker", "from-custom-schema")
            .await
            .expect("a marker row");
        db.close().await;

        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("out dir #1");
        std::fs::create_dir(&dir).expect("output dir");
        let out = dir.join("export?.db");

        let mut source = PgConnection::connect(&url)
            .await
            .expect("source connection");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SET search_path TO {quoted}, public"
        )))
        .execute(&mut source)
        .await
        .expect("search_path");
        let current: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(&mut source)
            .await
            .expect("current schema");
        assert_eq!(current, schema);

        let report = super::copy_postgres_to_sqlite_file(&mut source, &out)
            .await
            .expect("copy from the custom schema");
        assert!(report.rows > 0, "copied no rows: {report:?}");
        source.close().await.expect("close source");

        let mut conn = SqliteConnectOptions::new()
            .filename(&out)
            .read_only(true)
            .connect()
            .await
            .expect("open the exported file");
        let marker: Option<String> = sqlx::query_scalar(
            r#"SELECT "Value" FROM "FerrofinMeta" WHERE "Key" = 'pg_export_marker'"#,
        )
        .fetch_optional(&mut conn)
        .await
        .expect("read the marker");
        conn.close().await.expect("close exported file");
        assert_eq!(marker.as_deref(), Some("from-custom-schema"));

        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {quoted} CASCADE")))
            .execute(&mut admin)
            .await
            .ok();
        admin.close().await.expect("close admin");
    }
}
