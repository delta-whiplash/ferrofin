//! `PG-05`: PostgreSQL starts from the translated SQLite baseline.
//!
//! Exactly one baseline version is recorded in `_sqlx_migrations`, the schema
//! and the rows the SQLite chain seeds arrive with it, a restart is a no-op,
//! and a database recorded at an older version is upgraded along the chain with
//! its rows intact. Skipped unless `FERROFIN_TEST_DATABASE_URL` names a
//! disposable PostgreSQL server; each test owns a schema of its own.

use std::sync::atomic::{AtomicU64, Ordering};

use ferrofin_db::{Database, schema_head};
use sqlx::{AssertSqlSafe, Connection as _, PgConnection};

/// The SQLite chain, to build an older schema version.
static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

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
async fn pg_05_concurrent_cold_boot_creates_the_schema_once() {
    let Some(test) = TestSchema::new().await else {
        return;
    };
    // Two handles are two pools, like two pods on one empty schema: both
    // pass the no-version read before either commits, so both must succeed
    // and exactly one baseline (and its seeded rows) may land.
    let first = test.db().await;
    let second = test.db().await;
    let (first_result, second_result) =
        tokio::join!(first.run_migrations(), second.run_migrations());
    first_result.expect("first cold boot");
    second_result.expect("second cold boot");
    assert_eq!(versions(&first).await, [schema_head()]);

    let pool = first.postgres_pool().expect("pool");
    let placeholders: i64 = sqlx::query_scalar(
        r#"SELECT count(*) FROM "BaseItems"
           WHERE "Id" = '00000000-0000-0000-0000-000000000001'"#,
    )
    .fetch_one(pool)
    .await
    .expect("placeholder");
    assert_eq!(placeholders, 1, "the baseline was copied more than once");

    first.close().await;
    second.close().await;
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
async fn pg_05_an_older_baseline_is_upgraded_to_head_with_its_rows_intact() {
    let Some(test) = TestSchema::new().await else {
        return;
    };
    let old = schema_head() - 2;

    // The SQLite chain at the older version, as the older binary translated it.
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    {
        let mut conn = sqlite.pool().acquire().await.expect("sqlite connection");
        sqlx::query("PRAGMA foreign_keys = OFF")
            .execute(&mut *conn)
            .await
            .expect("foreign keys off");
        for migration in MIGRATOR.iter().filter(|m| m.version <= old) {
            sqlx::raw_sql(migration.sql.clone())
                .execute(&mut *conn)
                .await
                .unwrap_or_else(|error| panic!("apply migration {}: {error}", migration.version));
        }
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&mut *conn)
            .await
            .expect("foreign keys on");
    }
    // Rows a running server wrote at that version: one in a table the missing
    // migrations alter, one in a table they leave alone.
    sqlx::query(
        r#"INSERT INTO "FerrofinTranscodeJobs"
           ("OutputId","State","LeaseExpiresAtMs","HeartbeatAtMs","StartedAtMs",
            "StagingDir","PlaylistPath")
           VALUES ('pg05-output','Active',1,2,3,'/staging','/playlist.m3u8')"#,
    )
    .execute(sqlite.pool())
    .await
    .expect("transcode job row");
    sqlx::query(r#"INSERT INTO "FerrofinMeta" ("Key","Value") VALUES ('pg05-probe','kept')"#)
        .execute(sqlite.pool())
        .await
        .expect("meta row");

    // The translated schema at that version, its rows, and one recorded row:
    // exactly what an older build's baseline left behind.
    let mut conn = PgConnection::connect(&test.url).await.expect("connect");
    sqlx::query(AssertSqlSafe(format!(
        "SET search_path TO \"{}\", public",
        test.schema
    )))
    .execute(&mut conn)
    .await
    .expect("search_path");
    ferrofin_db::transfer::copy_all_to_postgres(sqlite.pool(), &mut conn)
        .await
        .expect("baseline copy");
    sqlx::query(
        "CREATE TABLE _sqlx_migrations (
             version BIGINT PRIMARY KEY,
             description TEXT NOT NULL,
             installed_on TIMESTAMPTZ NOT NULL DEFAULT now(),
             success BOOLEAN NOT NULL,
             checksum BYTEA NOT NULL,
             execution_time BIGINT NOT NULL
         )",
    )
    .execute(&mut conn)
    .await
    .expect("history table");
    sqlx::query(
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
         VALUES ($1, 'older baseline', TRUE, '\\x00'::bytea, 0)",
    )
    .bind(old)
    .execute(&mut conn)
    .await
    .expect("baseline row");
    conn.close().await.expect("close");

    // Booting this build upgrades it: the deltas of the two missing
    // migrations, then the `PG-06` structural check inside `run_migrations`.
    let db = test.db().await;
    db.run_migrations()
        .await
        .expect("the older baseline upgrades to head");
    assert_eq!(versions(&db).await, [schema_head()]);

    let pool = db.postgres_pool().expect("pool");
    let probe: Option<String> =
        sqlx::query_scalar(r#"SELECT "Value" FROM "FerrofinMeta" WHERE "Key" = 'pg05-probe'"#)
            .fetch_optional(pool)
            .await
            .expect("probe row");
    assert_eq!(probe.as_deref(), Some("kept"), "an untouched row was lost");
    // The compatibility level the chain seeded is still readable: the upgrade
    // keeps system rows, so readiness still sees a schema it can serve.
    let level: Option<String> = sqlx::query_scalar(
        r#"SELECT "Value" FROM "FerrofinMeta" WHERE "Key" = 'SchemaCompatLevel'"#,
    )
    .fetch_optional(pool)
    .await
    .expect("compatibility level");
    assert_eq!(level.as_deref(), Some("1"));
    // The old values survived, and the columns the two migrations added have
    // their defaults on the pre-existing row.
    let job: (String, i64, i64, Option<i64>, Option<i64>) = sqlx::query_as(
        r#"SELECT "State", "Attempt", "RunStartSegment", "HandoffSegment", "ProcessId"
           FROM "FerrofinTranscodeJobs" WHERE "OutputId" = 'pg05-output'"#,
    )
    .fetch_one(pool)
    .await
    .expect("transcode job row");
    assert_eq!(job, ("Active".to_owned(), 0, 0, None, None));

    // A restart on the upgraded database is a no-op.
    db.run_migrations().await.expect("restart");
    assert_eq!(versions(&db).await, [schema_head()]);

    db.close().await;
    test.drop().await;
}

#[tokio::test]
async fn pg_05_a_restart_at_head_converges_the_helper_functions() {
    let Some(test) = TestSchema::new().await else {
        return;
    };
    let db = test.db().await;
    db.run_migrations().await.expect("baseline");
    let pool = db.postgres_pool().expect("pool");

    // Simulate an older build's database at the same head: one helper
    // dropped, one with a stale body, and a stale recorded checksum.
    test.execute("DROP FUNCTION ferrofin_upper_invariant(text)")
        .await;
    test.execute(
        "CREATE OR REPLACE FUNCTION ferrofin_lower_invariant(value text) \
         RETURNS text LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE \
         AS 'SELECT ''stale'''",
    )
    .await;
    test.execute("UPDATE _sqlx_migrations SET checksum = '\\x00'::bytea")
        .await;
    let missing: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_proc p \
         JOIN pg_namespace n ON n.oid = p.pronamespace \
         WHERE n.nspname = current_schema() \
           AND p.proname = 'ferrofin_upper_invariant'",
    )
    .fetch_one(pool)
    .await
    .expect("upper missing");
    assert_eq!(missing, 0);
    let stale: String = sqlx::query_scalar("SELECT ferrofin_lower_invariant('AbC')")
        .fetch_one(pool)
        .await
        .expect("stale lower");
    assert_eq!(stale, "stale");

    // A restart at head converges the functions and refreshes the checksum
    // instead of treating the unchanged recorded version as a no-op.
    db.run_migrations().await.expect("converge at head");
    assert_eq!(versions(&db).await, [schema_head()]);
    let lowered: String = sqlx::query_scalar("SELECT ferrofin_lower_invariant('AbC')")
        .fetch_one(pool)
        .await
        .expect("lower restored");
    assert_eq!(lowered, "abc");
    let uppered: String = sqlx::query_scalar("SELECT ferrofin_upper_invariant('AbC')")
        .fetch_one(pool)
        .await
        .expect("upper restored");
    assert_eq!(uppered, "ABC");
    let cleaned: String = sqlx::query_scalar("SELECT ferrofin_clean_value('  Hello,  World! ')")
        .fetch_one(pool)
        .await
        .expect("clean restored");
    assert_eq!(cleaned, "hello world");
    let checksum: Vec<u8> = sqlx::query_scalar("SELECT checksum FROM _sqlx_migrations")
        .fetch_one(pool)
        .await
        .expect("checksum refreshed");
    assert_eq!(checksum.len(), 48, "a SHA-384 baseline checksum");
    assert_ne!(checksum, vec![0u8], "the stale checksum was kept");

    // And a further restart is still a no-op that keeps them working.
    db.run_migrations().await.expect("second restart");
    let lowered: String = sqlx::query_scalar("SELECT ferrofin_lower_invariant('AbC')")
        .fetch_one(pool)
        .await
        .expect("lower still works");
    assert_eq!(lowered, "abc");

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
