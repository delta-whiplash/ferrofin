//! `PG-03`: the PostgreSQL schema is the pinned translation of the SQLite one.
//!
//! The SQLite schema is the source of truth (it is Jellyfin's). The translation
//! is pinned by `tests/data/postgres-schema.sql`; regenerate it deliberately
//! with `UPDATE_GOLDEN=1` after reviewing the diff. When
//! `FERROFIN_TEST_DATABASE_URL` is set, the DDL is also applied to a disposable
//! PostgreSQL schema and what PostgreSQL reports is compared with the SQLite
//! model.

use std::collections::BTreeMap;

use ferrofin_db::Database;
use ferrofin_db::pg_schema::{Schema, normalize_definition, read_postgres, read_sqlite, translate};
use sqlx::{Connection, PgConnection};

/// Indexes comparable across backends: name -> (normalised definition, unique).
fn comparable_indexes(schema: &Schema) -> BTreeMap<String, (String, bool)> {
    schema
        .indexes
        .iter()
        .map(|(name, index)| {
            (
                name.clone(),
                (normalize_definition(&index.definition), index.unique),
            )
        })
        .collect()
}

#[tokio::test]
async fn pg_03_postgres_schema_is_the_pinned_translation_of_sqlite() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let model = read_sqlite(sqlite.pool()).await.expect("read sqlite");
    // Non-vacuity: an empty model would make every comparison below pass.
    assert!(
        model.tables.len() > 30,
        "only {} tables read from SQLite",
        model.tables.len()
    );
    assert!(!model.indexes.is_empty(), "no indexes read from SQLite");
    let ddl = translate(&model);

    let golden_path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/data/postgres-schema.sql"
    );
    let rendered = format!("{};\n", ddl.join(";\n\n"));
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        std::fs::write(golden_path, &rendered).expect("write golden");
    }
    let golden = std::fs::read_to_string(golden_path).expect("read golden");
    assert_eq!(
        rendered, golden,
        "the PostgreSQL translation changed; review it, then rerun with UPDATE_GOLDEN=1"
    );

    let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL comparison");
        return;
    };
    let mut conn = PgConnection::connect(&url).await.expect("connect postgres");
    let schema = format!("conformance_{}", std::process::id());
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"
    )))
    .execute(&mut conn)
    .await
    .expect("drop old schema");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA \"{schema}\"")))
        .execute(&mut conn)
        .await
        .expect("create schema");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SET search_path TO \"{schema}\""
    )))
    .execute(&mut conn)
    .await
    .expect("search_path");
    for statement in &ddl {
        sqlx::query(sqlx::AssertSqlSafe(statement.clone()))
            .execute(&mut conn)
            .await
            .unwrap_or_else(|error| panic!("{statement}\n{error}"));
    }
    let postgres = read_postgres(&mut conn, &schema)
        .await
        .expect("read postgres");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA \"{schema}\" CASCADE"
    )))
    .execute(&mut conn)
    .await
    .ok();

    assert_eq!(
        model.tables, postgres.tables,
        "table/column/constraint model differs"
    );
    assert_eq!(
        comparable_indexes(&model),
        comparable_indexes(&postgres),
        "index model differs"
    );
}
