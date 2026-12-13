//! `PG-05`: PostgreSQL starts from the translated SQLite baseline.
//!
//! Exactly one baseline version is recorded in `_sqlx_migrations`, the schema
//! and the rows the SQLite chain seeds arrive with it, and a restart is a
//! no-op. Skipped unless `FERROFIN_TEST_DATABASE_URL` names a disposable
//! PostgreSQL server; each test owns a schema of its own.

use std::sync::atomic::{AtomicU64, Ordering};

use ferrofin_db::{Database, schema_head};
use sqlx::{AssertSqlSafe, Connection as _, PgConnection};

/// The next schema number, so the tests of one run never share a schema.
static NEXT: AtomicU64 = AtomicU64::new(0);

/// One schema of the test server, dropped at the end.
struct TestSchema {
    url: String,
    schema: String,
}

impl TestSchema {
    /// Opens the admin connection, or `None` without the test URL.
    async fn new() -> Option<Self> {
        let url = std::env::var("FERROFIN_TEST_DATABASE_URL").ok()?;
        let schema = format!(
            "pgbaseline_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        );
        let mut admin = PgConnection::connect(&url).await.expect("admin connection");
        for statement in [
            format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"),
            format!("CREATE SCHEMA \"{schema}\""),
        ] {
            sqlx::query(AssertSqlSafe(statement))
                .execute(&mut admin)
                .await
                .expect("admin statement");
        }
        Some(Self { url, schema })
    }

    /// A connection to the schema itself.
    async fn db(&self) -> Database {
        Database::connect_postgres_in_schema(&self.url, &self.schema)
            .await
            .expect("postgres database")
    }

    /// Runs `statement` against the schema.
    async fn execute(&self, statement: &str) {
        let mut admin = PgConnection::connect(&self.url).await.expect("admin");
        sqlx::query(AssertSqlSafe(format!(
            "SET search_path TO \"{}\"",
            self.schema
        )))
        .execute(&mut admin)
        .await
        .expect("search_path");
        sqlx::query(AssertSqlSafe(statement.to_owned()))
            .execute(&mut admin)
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }

    /// Drops the schema.
    async fn drop(self) {
        let Ok(mut admin) = PgConnection::connect(&self.url).await else {
            return;
        };
        sqlx::query(AssertSqlSafe(format!(
            "DROP SCHEMA \"{}\" CASCADE",
            self.schema
        )))
        .execute(&mut admin)
        .await
        .ok();
    }
}

/// The recorded migration versions, in order.
async fn versions(db: &Database) -> Vec<i64> {
    sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
        .fetch_all(db.postgres_pool().expect("pool"))
        .await
        .expect("read versions")
}

#[tokio::test]
async fn pg_05_baseline_is_created_once_and_a_restart_is_a_no_op() {
    let Some(test) = TestSchema::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL baseline");
        return;
    };
    let db = test.db().await;
    db.run_migrations().await.expect("baseline");
    assert_eq!(versions(&db).await, [schema_head()]);

    let pool = db.postgres_pool().expect("pool");
    // The schema arrived: a Jellyfin table, a Ferrofin table.
    let tables: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.tables \
         WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'",
    )
    .fetch_one(pool)
    .await
    .expect("count tables");
    assert!(tables > 30, "only {tables} tables");
    // The rows the chain seeds arrived with it, not only the DDL: the
    // compatibility level readiness reads, and the placeholder item.
    let level: Option<String> = sqlx::query_scalar(
        r#"SELECT "Value" FROM "FerrofinMeta" WHERE "Key" = 'SchemaCompatLevel'"#,
    )
    .fetch_optional(pool)
    .await
    .expect("level");
    assert_eq!(level.as_deref(), Some("1"));
    let placeholders: i64 = sqlx::query_scalar(
        r#"SELECT count(*) FROM "BaseItems"
           WHERE "Id" = '00000000-0000-0000-0000-000000000001'"#,
    )
    .fetch_one(pool)
    .await
    .expect("placeholder");
    assert_eq!(placeholders, 1);

    // A restart: no second baseline, no copied rows again.
    db.run_migrations().await.expect("restart");
    assert_eq!(versions(&db).await, [schema_head()]);
    let placeholders: i64 = sqlx::query_scalar(
        r#"SELECT count(*) FROM "BaseItems"
           WHERE "Id" = '00000000-0000-0000-0000-000000000001'"#,
    )
    .fetch_one(pool)
    .await
    .expect("placeholder");
    assert_eq!(placeholders, 1);

    db.close().await;
    test.drop().await;
}

#[tokio::test]
async fn pg_05_a_schema_without_a_baseline_is_refused() {
    let Some(test) = TestSchema::new().await else {
        return;
    };
    test.execute(r#"CREATE TABLE "something" ("x" INTEGER)"#)
        .await;
    let db = test.db().await;
    let error = db.run_migrations().await.expect_err("refused");
    assert!(error.to_string().contains("no baseline"), "{error}");
    db.close().await;
    test.drop().await;
}

#[tokio::test]
async fn pg_05_an_older_baseline_is_refused() {
    let Some(test) = TestSchema::new().await else {
        return;
    };
    let db = test.db().await;
    db.run_migrations().await.expect("baseline");
    test.execute(&format!(
        "UPDATE _sqlx_migrations SET version = {}",
        schema_head() - 1
    ))
    .await;
    let error = db.run_migrations().await.expect_err("refused");
    assert!(
        error.to_string().contains("older than this build's head"),
        "{error}"
    );
    db.close().await;
    test.drop().await;
}

#[tokio::test]
async fn pg_05_a_newer_baseline_is_refused() {
    let Some(test) = TestSchema::new().await else {
        return;
    };
    let db = test.db().await;
    db.run_migrations().await.expect("baseline");
    test.execute(&format!(
        "UPDATE _sqlx_migrations SET version = {}",
        schema_head() + 1
    ))
    .await;
    let error = db.run_migrations().await.expect_err("refused");
    assert!(error.to_string().contains("newer build"), "{error}");
    db.close().await;
    test.drop().await;
}

#[tokio::test]
async fn pg_05_two_recorded_versions_are_refused() {
    let Some(test) = TestSchema::new().await else {
        return;
    };
    let db = test.db().await;
    db.run_migrations().await.expect("baseline");
    test.execute(&format!(
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
         VALUES ({}, 'extra', TRUE, '\\x00'::bytea, 0)",
        schema_head() - 1
    ))
    .await;
    let error = db.run_migrations().await.expect_err("refused");
    assert!(error.to_string().contains("not one baseline"), "{error}");
    db.close().await;
    test.drop().await;
}
