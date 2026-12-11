//! The bus and the configuration lock against a real PostgreSQL.
//!
//! Gated on `FERROFIN_TEST_DATABASE_URL`, which must name a disposable server
//! (the same variable the rest of the workspace uses): without it every test
//! returns early with a message. Each test owns a schema built from the SQLite
//! migration chain, so they can run in parallel.

use std::time::Duration;

use ferrofin_cluster::config::KeyWrite;
use ferrofin_cluster::messaging::{Bus, DEFAULT_RETENTION_MS, Envelope, Error};
use ferrofin_db::Database;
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
        let schema = format!("cluster_{}", std::process::id());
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

/// A notification is only a wake-up carrying the id: the table is the truth,
/// so a dropped listener loses nothing, and a large body is not limited by
/// `NOTIFY`'s 8000 bytes.
#[tokio::test]
async fn ha_02_bus_survives_a_dropped_listener_and_an_oversized_payload() {
    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let db = test.db.clone();
    let bus_a = Bus::new(db.clone(), "pod-a");
    let bus_b = Bus::new(db.clone(), "pod-b");
    bus_a.save_cursor("cache", 0).await.expect("cursor");
    bus_b.save_cursor("cache", 0).await.expect("cursor");

    // The notification carries the id only.
    let mut listener =
        sqlx::postgres::PgListener::connect_with(db.postgres_pool().expect("pg pool"))
            .await
            .expect("listener");
    listener
        .listen(ferrofin_db::cluster::BUS_CHANNEL)
        .await
        .expect("listen");
    let id = bus_a
        .publish("cache", Some("k"), r#"{"v":1}"#)
        .await
        .expect("publish");
    let notification = listener.recv().await.expect("notification");
    assert_eq!(notification.payload(), id.to_string());

    // A 64 KiB body arrives intact through the table.
    let large = "x".repeat(64 * 1024);
    let large_id = bus_a
        .publish("cache", None, &large)
        .await
        .expect("large publish");
    let read = bus_b.read(0, &["cache"], 100).await.expect("read");
    assert_eq!(
        read.iter()
            .find(|m| m.id == large_id)
            .expect("large")
            .payload,
        large
    );

    // Over the cap is a typed error, and nothing is written.
    let capped = Bus::new(db.clone(), "pod-c").with_limits(16, DEFAULT_RETENTION_MS);
    let error = capped
        .publish("cache", None, "0123456789abcdefg")
        .await
        .expect_err("over the cap");
    assert!(
        matches!(error, Error::PayloadTooLarge { bytes: 17, max: 16 }),
        "{error}"
    );
    assert_eq!(bus_a.max_id().await.expect("max"), large_id);

    // The listener is dropped; the readers still get the message by polling.
    drop(listener);
    let last = bus_a
        .publish("cache", None, "after")
        .await
        .expect("publish");
    let read = bus_b.read(large_id, &["cache"], 100).await.expect("read");
    assert_eq!(read.iter().map(|m| m.id).collect::<Vec<_>>(), vec![last]);
    test.cleanup().await;
}

/// Writes a configuration document through the key's transaction.
async fn write_document(write: &mut KeyWrite, document: &str) {
    let mut sql = Sql::new(
        r#"INSERT INTO "FerrofinMeta" ("Key", "Value") VALUES ('document', ?)
           ON CONFLICT ("Key") DO UPDATE SET "Value" = excluded."Value""#,
    );
    sql.bind(Value::Text(document.to_owned()));
    write
        .transaction()
        .execute(&sql)
        .await
        .expect("write document");
}

/// One key's writes wait for each other, another key's do not, and the final
/// document and version are what the other pod reads.
#[tokio::test]
async fn ha_09_config_writes_serialise_per_key_and_not_across_keys() {
    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let db = test.db.clone();
    let mut first = KeyWrite::begin(&db, "system.xml").await.expect("begin");
    assert_eq!(first.version(), 0);
    write_document(&mut first, "from A").await;

    // The same key waits behind the held row lock.
    let (acquired, mut waiting) = tokio::sync::oneshot::channel();
    let second_db = db.clone();
    let second = tokio::spawn(async move {
        let mut write = KeyWrite::begin(&second_db, "system.xml")
            .await
            .expect("second begin");
        write_document(&mut write, "from B").await;
        acquired.send(write.version()).expect("receiver");
        write.commit(Some("pod-b")).await.expect("second commit")
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut waiting)
            .await
            .is_err(),
        "the same key must wait"
    );

    // A different key is a different row and does not wait.
    let other = tokio::time::timeout(Duration::from_secs(5), KeyWrite::begin(&db, "encoding.xml"))
        .await
        .expect("a different key must not wait")
        .expect("begin");
    other.rollback().await.expect("rollback");

    // Releasing K lets the waiting write in, in order.
    assert_eq!(first.commit(Some("pod-a")).await.expect("commit"), 1);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("released")
            .expect("version"),
        1
    );
    let second_version = tokio::time::timeout(Duration::from_secs(5), second)
        .await
        .expect("task")
        .expect("commit");
    assert_eq!(second_version, 2);

    // The other pod reads the final document and version.
    let mut reader = KeyWrite::begin(&db, "system.xml").await.expect("read");
    assert_eq!(reader.version(), 2);
    let rows = reader
        .transaction()
        .fetch_all(&Sql::new(
            r#"SELECT "Value" FROM "FerrofinMeta" WHERE "Key" = 'document'"#,
        ))
        .await
        .expect("read document");
    assert_eq!(rows[0].text("Value"), Some("from B"));
    reader.rollback().await.expect("rollback");

    // And the write published one config invalidation on the bus.
    let bus = Bus::new(db.clone(), "pod-reader");
    let messages = bus.read(0, &["config"], 100).await.expect("read bus");
    assert_eq!(messages.len(), 2);
    let envelope = Envelope::parse(&messages[1].payload).expect("envelope");
    assert_eq!(envelope.kind, "invalidate");
    assert_eq!(envelope.body["key"], "system.xml");
    assert_eq!(envelope.body["generation"], 2);
    test.cleanup().await;
}
