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
//! PostgreSQL) and a superuser role, because it sets
//! `session_replication_role` while copying.

use std::collections::BTreeMap;

use ferrofin_db::Database;
use ferrofin_db::pg_schema::{read_sqlite, translate};
use ferrofin_db::transfer::{
    Value, copy_table_to_postgres, copy_table_to_sqlite, sqlite_row_values, table_digest,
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
    for statement in translate(&model) {
        sqlx::query(AssertSqlSafe(statement))
            .execute(&mut conn)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }

    // The DDL carries foreign keys; a copy into an empty schema inserts in
    // arbitrary table order, so the triggers are bypassed for the copy. This is
    // a test-only privilege.
    sqlx::query("SET session_replication_role = replica")
        .execute(&mut conn)
        .await
        .expect("session_replication_role (superuser)");
    for (table, shape) in &model.tables {
        let columns: Vec<(&str, &str)> = shape
            .columns
            .iter()
            .map(|(name, column)| (name.as_str(), column.pg_type.as_str()))
            .collect();
        copy_table_to_postgres(db.pool(), &mut conn, table, &columns)
            .await
            .unwrap_or_else(|error| panic!("{table}: {error}"));
    }
    sqlx::query("SET session_replication_role = origin")
        .execute(&mut conn)
        .await
        .ok();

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

    for (table, shape) in &model.tables {
        let columns: Vec<(&str, &str)> = shape
            .columns
            .iter()
            .map(|(name, column)| (name.as_str(), column.pg_type.as_str()))
            .collect();
        copy_table_to_sqlite(&mut conn, &dest, table, &columns)
            .await
            .unwrap_or_else(|error| panic!("{table}: {error}"));
    }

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
    // deletes; restore the source's marks and compare (PG-17).
    let sequences: BTreeMap<String, i64> =
        sqlx::query_as("SELECT name, seq FROM sqlite_sequence ORDER BY name")
            .fetch_all(db.pool())
            .await
            .unwrap_or_default()
            .into_iter()
            .collect();
    for (name, seq) in &sequences {
        let updated = sqlx::query("UPDATE sqlite_sequence SET seq = ? WHERE name = ?")
            .bind(seq)
            .bind(name)
            .execute(&dest)
            .await
            .expect("update sequence")
            .rows_affected();
        if updated == 0 {
            sqlx::query("INSERT INTO sqlite_sequence(name, seq) VALUES (?, ?)")
                .bind(name)
                .bind(seq)
                .execute(&dest)
                .await
                .expect("insert sequence");
        }
    }
    let dest_sequences: BTreeMap<String, i64> =
        sqlx::query_as("SELECT name, seq FROM sqlite_sequence ORDER BY name")
            .fetch_all(&dest)
            .await
            .unwrap_or_default()
            .into_iter()
            .collect();
    assert_eq!(sequences, dest_sequences, "sqlite_sequence differs");

    sqlx::query(AssertSqlSafe(format!("DROP SCHEMA \"{schema}\" CASCADE")))
        .execute(&mut conn)
        .await
        .ok();
}
