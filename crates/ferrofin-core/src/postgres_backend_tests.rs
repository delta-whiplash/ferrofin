//! Cross-backend executor tests, and the harness every future PostgreSQL port
//! uses.
//!
//! The PostgreSQL leg runs only when `FERROFIN_TEST_DATABASE_URL` names a
//! disposable server; the SQLite leg always runs. Each PostgreSQL test owns a
//! schema built from the SQLite migration chain, so it can run in parallel.

use ferrofin_db::Database;
use ferrofin_db::backend::DbDialect;
use ferrofin_db::dialect::Sql;
use ferrofin_db::transfer::Value;

/// A PostgreSQL database for one test, with its schema name to clean up.
struct PostgresTest {
    db: Database,
    schema: String,
    url: String,
}

impl PostgresTest {
    /// Opens a PostgreSQL database whose schema is the translation of the
    /// SQLite chain, or `None` without `FERROFIN_TEST_DATABASE_URL`.
    async fn new() -> Option<Self> {
        use sqlx::{AssertSqlSafe, Connection as _};
        let url = std::env::var("FERROFIN_TEST_DATABASE_URL").ok()?;
        let schema = format!("core_{}", std::process::id());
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
    async fn cleanup(self) {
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

/// Inserts, reads, commits and rolls back one `FerrofinMeta` row through
/// whichever backend `db` is.
async fn exercise(db: &Database) {
    let mut transaction = db.begin().await.expect("begin");
    let mut insert = Sql::new(
        r#"INSERT INTO "FerrofinMeta" ("Key", "Value") VALUES (?, ?)
           ON CONFLICT("Key") DO UPDATE SET "Value" = excluded."Value""#,
    );
    insert
        .bind(Value::Text("port".to_owned()))
        .bind(Value::Text("done".to_owned()));
    transaction.execute(&insert).await.expect("insert");
    transaction.commit().await.expect("commit");

    let mut connection = db.acquire().await.expect("acquire");
    let mut select = Sql::new(r#"SELECT "Value" FROM "FerrofinMeta" WHERE "Key" = ?"#);
    select.bind(Value::Text("port".to_owned()));
    let rows = connection.fetch_all(&select).await.expect("select");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].text("Value"), Some("done"));
    // Release the connection: an in-memory SQLite pool has exactly one.
    drop(connection);

    // A rolled-back row is gone.
    let mut transaction = db.begin().await.expect("begin");
    let mut insert = Sql::new(r#"INSERT INTO "FerrofinMeta" ("Key", "Value") VALUES (?, ?)"#);
    insert
        .bind(Value::Text("rolled".to_owned()))
        .bind(Value::Text("back".to_owned()));
    transaction.execute(&insert).await.expect("insert");
    transaction.rollback().await.expect("rollback");
    let mut connection = db.acquire().await.expect("acquire");
    let mut select = Sql::new(r#"SELECT "Value" FROM "FerrofinMeta" WHERE "Key" = ?"#);
    select.bind(Value::Text("rolled".to_owned()));
    let rows = connection.fetch_all(&select).await.expect("select");
    assert!(rows.is_empty(), "a rolled-back row survived");
}

#[tokio::test]
async fn sqlite_round_trips_a_transaction() {
    let db = Database::connect_in_memory().await.expect("sqlite");
    db.run_migrations().await.expect("migrate");
    exercise(&db).await;
}

#[tokio::test]
async fn postgres_round_trips_a_transaction() {
    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    assert_eq!(test.db.dialect(), DbDialect::Postgres);
    exercise(&test.db).await;
    test.cleanup().await;
}
