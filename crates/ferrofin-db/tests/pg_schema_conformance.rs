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
use sqlx::{Connection, PgConnection, Row};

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

/// `PG-10` dialect consistency: a `COLLATE NOCASE` index key translates to
/// the same ASCII-only `translate(...)` expression `dialect::nocase` builds
/// for PostgreSQL predicates, so the index can serve such a predicate. The
/// previous `lower("Name")` form matched no predicate (and folds non-ASCII,
/// unlike SQLite `NOCASE`).
///
/// Live-PostgreSQL proof (skipped without `FERROFIN_TEST_DATABASE_URL`): the
/// translated schema is applied, 50,000 rows inserted and analysed so the
/// planner is not driven onto a tiny table, then `EXPLAIN` of a `nocase()`
/// predicate must choose the translated index — an Index Scan, not a
/// Seq Scan. PostgreSQL deparses the index expression with `::text` casts
/// on the `translate` string arguments; [`normalize_definition`] already
/// strips `::text`, which is what `postgres_integrity`'s boot check compares
/// through, so no special-casing is needed there.
#[tokio::test]
async fn translated_nocase_index_serves_nocase_predicate() {
    let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL proof");
        return;
    };
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let model = read_sqlite(sqlite.pool()).await.expect("read sqlite");
    let ddl = translate(&model);
    let predicate =
        ferrofin_db::dialect::nocase("\"Name\"", ferrofin_db::backend::DbDialect::Postgres);
    assert!(
        predicate.starts_with("translate("),
        "predicate is not the translate form: {predicate}"
    );

    let mut conn = PgConnection::connect(&url).await.expect("connect postgres");
    // Distinct from the conformance test's schema: tests in this binary run
    // in parallel under one pid.
    let schema = format!("conformance_nocase_{}", std::process::id());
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
    sqlx::query(
        "INSERT INTO \"Peoples\" (\"Id\", \"Name\", \"PersonType\") \
         SELECT g::text, 'Person' || g, 'Actor' FROM generate_series(1, 50000) AS g",
    )
    .execute(&mut conn)
    .await
    .expect("insert peoples");
    let inserted: i64 = sqlx::query_scalar("SELECT count(*) FROM \"Peoples\"")
        .fetch_one(&mut conn)
        .await
        .expect("count peoples");
    sqlx::query("ANALYZE \"Peoples\"")
        .execute(&mut conn)
        .await
        .expect("analyze peoples");
    let indexdef: String = sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes \
         WHERE schemaname = $1 AND indexname = 'FerrofinIX_Peoples_NameNoCase_Cover'",
    )
    .bind(&schema)
    .fetch_one(&mut conn)
    .await
    .expect("read indexdef");
    let plan_rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "EXPLAIN SELECT \"Id\" FROM \"Peoples\" WHERE {predicate} = 'person12345'"
    )))
    .fetch_all(&mut conn)
    .await
    .expect("explain nocase predicate");
    let plan: Vec<String> = plan_rows.iter().map(|r| r.get::<String, _>(0)).collect();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA \"{schema}\" CASCADE"
    )))
    .execute(&mut conn)
    .await
    .ok();

    assert_eq!(inserted, 50_000, "non-vacuity: rows inserted");
    // PG renders the translate arguments with ::text casts; the shared
    // normalisation (also the boot check's) strips them, and what remains
    // must be the predicate expression.
    assert!(
        normalize_definition(&indexdef).contains(&normalize_definition(&predicate)),
        "indexdef does not contain the predicate expression: {indexdef}"
    );
    let plan_text = plan.join("\n");
    assert!(
        plan_text.contains("Index Scan")
            && plan_text.contains("FerrofinIX_Peoples_NameNoCase_Cover"),
        "nocase predicate did not use the translated index:\n{plan_text}"
    );
    assert!(
        !plan_text.contains("Seq Scan"),
        "nocase predicate fell back to a Seq Scan:\n{plan_text}"
    );
}
