//! QA against a real Ferrofin database, gated on `FERROFIN_LIVE_DB`.
//!
//! The path must be a consistent snapshot of a live database (for example
//! `sqlite3 live.db ".backup snapshot.db"`, or a copied file after a
//! `wal_checkpoint`). The tests copy it into a temporary directory first, so
//! the source is never written.
//!
//! Skipped with a message when the variable is unset, like the WASM guest test:
//! no live database is ever committed.
//!
//! The second test also needs `FERROFIN_TEST_DATABASE_URL` (a disposable
//! PostgreSQL). It copies like a production tool would: tables first, rows,
//! sequences, then foreign keys and indexes, so no elevated role is needed.

use std::collections::BTreeMap;

use ferrofin_db::Database;
use ferrofin_db::pg_schema::read_sqlite;
use ferrofin_db::transfer::{
    Value, copy_all_to_postgres, copy_all_to_sqlite, sqlite_row_values, sqlite_sequences,
    table_digest,
};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{AssertSqlSafe, Connection, PgConnection, SqlitePool};

/// Opens a throwaway copy of `FERROFIN_LIVE_DB` and returns it with its dir.
async fn working_copy() -> Option<(tempfile::TempDir, Database)> {
    let Ok(source) = std::env::var("FERROFIN_LIVE_DB") else {
        eprintln!("FERROFIN_LIVE_DB is unset; skipping the live-database QA");
        return None;
    };
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("ferrofin.db");
    std::fs::copy(&source, &path).expect("copy the database");
    let db = Database::connect(&format!("sqlite://{}", path.display()))
        .await
        .expect("open");
    Some((dir, db))
}

/// Every row of `table` in the canonical model.
async fn table_values(pool: &SqlitePool, table: &str, columns: &[String]) -> Vec<Vec<Value>> {
    let names: Vec<String> = columns.iter().map(|c| format!("\"{c}\"")).collect();
    let select = format!("SELECT {} FROM \"{table}\"", names.join(", "));
    let rows = sqlx::query(AssertSqlSafe(select))
        .fetch_all(pool)
        .await
        .expect("select rows");
    rows.iter()
        .map(|row| sqlite_row_values(row, columns.len()).expect("row values"))
        .collect()
}

/// Drops and recreates `schema` on `conn`, and points the session at it.
async fn fresh_schema(conn: &mut PgConnection, schema: &str) {
    sqlx::query(AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"
    )))
    .execute(&mut *conn)
    .await
    .expect("drop schema");
    sqlx::query(AssertSqlSafe(format!("CREATE SCHEMA \"{schema}\"")))
        .execute(&mut *conn)
        .await
        .expect("create schema");
    sqlx::query(AssertSqlSafe(format!("SET search_path TO \"{schema}\"")))
        .execute(&mut *conn)
        .await
        .expect("search_path");
}

#[tokio::test]
async fn a_real_database_upgrades_and_stays_intact() {
    let Some((_dir, db)) = working_copy().await else {
        return;
    };

    let before: i64 = sqlx::query_scalar("SELECT count(*) FROM _sqlx_migrations")
        .fetch_one(db.pool())
        .await
        .expect("count migrations");
    db.run_migrations()
        .await
        .expect("migrate the real database");
    let after: i64 = sqlx::query_scalar("SELECT count(*) FROM _sqlx_migrations")
        .fetch_one(db.pool())
        .await
        .expect("count migrations");
    assert!(
        after >= before,
        "migrations went backwards: {before} -> {after}"
    );

    let integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(db.pool())
        .await
        .expect("integrity_check");
    assert_eq!(integrity, "ok", "integrity_check after the upgrade");

    let dangling = sqlx::query("PRAGMA foreign_key_check")
        .fetch_all(db.pool())
        .await
        .expect("foreign_key_check");
    assert!(
        dangling.is_empty(),
        "{} dangling foreign keys after the upgrade",
        dangling.len()
    );

    // A second boot must be a no-op (no repeated repair work).
    db.run_migrations().await.expect("second migrate");
    let again: i64 = sqlx::query_scalar("SELECT count(*) FROM _sqlx_migrations")
        .fetch_one(db.pool())
        .await
        .expect("count migrations");
    assert_eq!(again, after, "the second boot applied migrations again");
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // one end-to-end round trip
async fn a_real_database_round_trips_through_postgres() {
    let Some((dir, db)) = working_copy().await else {
        return;
    };
    db.run_migrations().await.expect("migrate");
    let model = read_sqlite(db.pool()).await.expect("read schema");

    let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let mut conn = PgConnection::connect(&url).await.expect("connect postgres");
    let schema = format!("live_{}", std::process::id());
    fresh_schema(&mut conn, &schema).await;
    // The same whole-database copy the `db-migrate` command runs, in one
    // transaction so a failure rolls back.
    sqlx::query("BEGIN")
        .execute(&mut conn)
        .await
        .expect("begin");
    let to_pg = copy_all_to_postgres(db.pool(), &mut conn)
        .await
        .expect("sqlite -> postgres");
    sqlx::query("COMMIT")
        .execute(&mut conn)
        .await
        .expect("commit");
    assert_eq!(to_pg.tables, model.tables.len());

    // The destination is the same migrated database with every row deleted, so
    // its schema (including Jellyfin's extra tables) is exactly the source's.
    let dest_path = dir.path().join("dest.db");
    std::fs::copy(dir.path().join("ferrofin.db"), &dest_path).expect("copy destination");
    let dest = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&dest_path)
                .foreign_keys(false),
        )
        .await
        .expect("open destination");
    for table in model.tables.keys() {
        sqlx::query(AssertSqlSafe(format!("DELETE FROM \"{table}\"")))
            .execute(&dest)
            .await
            .expect("delete rows");
    }
    sqlx::query("DELETE FROM sqlite_sequence")
        .execute(&dest)
        .await
        .ok();

    let back = copy_all_to_sqlite(&mut conn, &dest)
        .await
        .expect("postgres -> sqlite");
    assert_eq!(back.tables, model.tables.len());

    let mut mismatches = Vec::new();
    for (table, shape) in &model.tables {
        let columns: Vec<String> = shape.columns.keys().cloned().collect();
        let before = table_digest(&table_values(db.pool(), table, &columns).await);
        let after = table_digest(&table_values(&dest, table, &columns).await);
        if before != after {
            mismatches.push(table.clone());
        }
    }
    assert!(
        mismatches.is_empty(),
        "tables changed across the round trip: {mismatches:?}"
    );

    // sqlite_sequence holds a high-water mark that can exceed max(id) after
    // deletes. It travelled through the PostgreSQL sequences (PG-17); a mark
    // of 0 and no row at all mean the same thing (the next id is 1).
    let nonzero = |mut map: BTreeMap<String, i64>| {
        map.retain(|_, value| *value > 0);
        map
    };
    let source_sequences = nonzero(sqlite_sequences(db.pool()).await.expect("source sequences"));
    let dest_sequences = nonzero(sqlite_sequences(&dest).await.expect("dest sequences"));
    assert_eq!(source_sequences, dest_sequences, "sqlite_sequence differs");

    sqlx::query(AssertSqlSafe(format!("DROP SCHEMA \"{schema}\" CASCADE")))
        .execute(&mut conn)
        .await
        .ok();
}
