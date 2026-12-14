//! A per-test PostgreSQL database for the crate's cross-backend tests.
//!
//! Runs only when `FERROFIN_TEST_DATABASE_URL` names a disposable server;
//! each test owns a schema built from the SQLite migration chain, so the tests
//! can run in parallel and drop only their own schema.

use std::sync::atomic::{AtomicU64, Ordering};

use ferrofin_db::Database;
use ferrofin_db::dialect::Sql;

/// Names each PostgreSQL schema of this process apart.
static NEXT_SCHEMA: AtomicU64 = AtomicU64::new(0);

/// A PostgreSQL database for one test, with its schema name to clean up.
pub(crate) struct PostgresTest {
    /// The database, in its own schema.
    pub(crate) db: Database,
    /// The schema, dropped by [`cleanup`](Self::cleanup).
    schema: String,
    /// The admin connection string.
    url: String,
}

impl PostgresTest {
    /// Opens a PostgreSQL database whose schema is the translation of the
    /// SQLite chain, or `None` without `FERROFIN_TEST_DATABASE_URL`.
    pub(crate) async fn new() -> Option<Self> {
        use sqlx::{AssertSqlSafe, Connection as _};

        let url = std::env::var("FERROFIN_TEST_DATABASE_URL").ok()?;
        let schema = format!(
            "livetv_{}_{}",
            std::process::id(),
            NEXT_SCHEMA.fetch_add(1, Ordering::Relaxed)
        );
        let mut admin = sqlx::PgConnection::connect(&url)
            .await
            .expect("admin connection");
        for statement in [
            format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"),
            format!("CREATE SCHEMA \"{schema}\""),
        ] {
            sqlx::query(AssertSqlSafe(statement))
                .execute(&mut admin)
                .await
                .expect("admin statement");
        }
        let db = Database::connect_postgres_in_schema(&url, &schema)
            .await
            .expect("postgres database");
        let sqlite = Database::connect_in_memory().await.expect("sqlite");
        sqlite.run_migrations().await.expect("migrate");
        let model = ferrofin_db::pg_schema::read_sqlite(sqlite.pool())
            .await
            .expect("read schema");
        let mut connection = db.acquire().await.expect("acquire");
        for statement in ferrofin_db::pg_schema::translate(&model) {
            connection
                .execute(&Sql::new(statement))
                .await
                .expect("apply schema");
        }
        Some(Self { db, schema, url })
    }

    /// Drops the schema.
    pub(crate) async fn cleanup(self) {
        use sqlx::{AssertSqlSafe, Connection as _};
        drop(self.db);
        let Ok(mut admin) = sqlx::PgConnection::connect(&self.url).await else {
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
