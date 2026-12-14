//! `RT-06` core: every SQLite storage class survives
//! `sqlite -> postgres -> sqlite`, and a lossy conversion is refused.
//!
//! The full adoption fixtures are still to come, so `RT-06` stays `todo` in the
//! requirements file: this proves the value domain, not the whole round trip.

use ferrofin_db::Database;
use ferrofin_db::transfer::{
    Value, copy_table_to_postgres, copy_table_to_sqlite, sqlite_row_values, table_digest,
};
use sqlx::{Connection, PgConnection, SqlitePool};

/// The synthetic table: one column per storage class.
const COLUMNS: &[(&str, &str)] = &[
    ("Id", "bigint"),
    ("Text", "text"),
    ("Real", "double precision"),
    ("Blob", "bytea"),
    ("Int", "bigint"),
];

const CREATE: &str = r#"CREATE TABLE "T" ("Id" INTEGER PRIMARY KEY, "Text" TEXT, "Real" REAL, "Blob" BLOB, "Int" INTEGER)"#;
const SELECT: &str = r#"SELECT "Id", "Text", "Real", "Blob", "Int" FROM "T""#;

/// The rows in the canonical model, read back from SQLite.
async fn values(pool: &SqlitePool) -> Vec<Vec<Value>> {
    let rows = sqlx::query(SELECT).fetch_all(pool).await.expect("select");
    rows.iter()
        .map(|row| sqlite_row_values(row, COLUMNS.len()).expect("row values"))
        .collect()
}

/// One seeded row: id, text, real, blob, int.
type SeedRow = (
    i64,
    Option<&'static str>,
    Option<f64>,
    Option<Vec<u8>>,
    Option<i64>,
);

/// Creates the source table and seeds one row per interesting case.
async fn seed(pool: &SqlitePool) {
    sqlx::query(CREATE).execute(pool).await.expect("create");
    let rows: [SeedRow; 6] = [
        (1, None, None, None, None),                     // every NULL
        (2, Some(""), Some(0.0), Some(vec![]), Some(0)), // empty, not NULL
        (
            3,
            Some("héllo 🌍"),
            Some(-1.5),
            Some(vec![0, 1, 255]),
            Some(-7),
        ),
        (
            4,
            Some("quote ' and \" double"),
            Some(1e300),
            Some(vec![0; 32]),
            Some(i64::MAX),
        ),
        (
            5,
            Some("line\nbreak"),
            Some(f64::MIN_POSITIVE),
            Some(vec![0xff; 8]),
            Some(i64::MIN),
        ),
        (6, Some("NUL below"), None, Some(vec![0, 0, 0]), Some(42)),
    ];
    for (id, text, real, blob, int) in rows {
        sqlx::query(r#"INSERT INTO "T" VALUES (?, ?, ?, ?, ?)"#)
            .bind(id)
            .bind(text)
            .bind(real)
            .bind(blob)
            .bind(int)
            .execute(pool)
            .await
            .expect("insert");
    }
}

#[tokio::test]
async fn rt_06_values_survive_sqlite_postgres_sqlite() {
    let source = Database::connect_in_memory().await.expect("source");
    seed(source.pool()).await;

    let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let mut conn = PgConnection::connect(&url).await.expect("connect");
    let schema = format!("transfer_{}", std::process::id());
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"
    )))
    .execute(&mut conn)
    .await
    .expect("drop");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA \"{schema}\"")))
        .execute(&mut conn)
        .await
        .expect("create");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SET search_path TO \"{schema}\""
    )))
    .execute(&mut conn)
    .await
    .expect("search_path");
    sqlx::query(
        r#"CREATE TABLE "T" ("Id" bigint, "Text" text, "Real" double precision, "Blob" bytea, "Int" bigint)"#,
    )
    .execute(&mut conn)
    .await
    .expect("create pg");

    let to_pg = copy_table_to_postgres(source.pool(), &mut conn, "T", COLUMNS)
        .await
        .expect("sqlite -> postgres");
    assert_eq!(to_pg, 6);

    let destination = Database::connect_in_memory().await.expect("destination");
    sqlx::query(CREATE)
        .execute(destination.pool())
        .await
        .expect("create destination");
    let back = copy_table_to_sqlite(&mut conn, destination.pool(), "T", COLUMNS)
        .await
        .expect("postgres -> sqlite");
    assert_eq!(back, 6);

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA \"{schema}\" CASCADE"
    )))
    .execute(&mut conn)
    .await
    .ok();

    let before = values(source.pool()).await;
    let after = values(destination.pool()).await;
    assert_eq!(
        table_digest(&before),
        table_digest(&after),
        "a value changed storage class or content across the round trip"
    );
    // The digest is order-insensitive; check the two nullable-vs-empty rows
    // explicitly, since that is the distinction a cast would erase.
    let empty = after
        .iter()
        .find(|row| row[0] == Value::Integer(2))
        .expect("row 2");
    assert_eq!(empty[1], Value::Text(String::new()));
    assert_eq!(empty[2], Value::Real(0.0));
    let nulls = after
        .iter()
        .find(|row| row[0] == Value::Integer(1))
        .expect("row 1");
    assert!(nulls[1..].iter().all(|value| *value == Value::Null));
}

#[tokio::test]
async fn rt_06_a_real_in_an_integer_column_is_refused_not_cast() {
    let source = Database::connect_in_memory().await.expect("source");
    sqlx::query(CREATE)
        .execute(source.pool())
        .await
        .expect("create");
    // INTEGER affinity keeps a REAL it cannot convert losslessly.
    sqlx::query(r#"INSERT INTO "T" ("Id", "Int") VALUES (1, 1.5)"#)
        .execute(source.pool())
        .await
        .expect("insert");

    let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let mut conn = PgConnection::connect(&url).await.expect("connect");
    let schema = format!("transfer_refuse_{}", std::process::id());
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"
    )))
    .execute(&mut conn)
    .await
    .expect("drop");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA \"{schema}\"")))
        .execute(&mut conn)
        .await
        .expect("create");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SET search_path TO \"{schema}\""
    )))
    .execute(&mut conn)
    .await
    .expect("search_path");
    sqlx::query(
        r#"CREATE TABLE "T" ("Id" bigint, "Text" text, "Real" double precision, "Blob" bytea, "Int" bigint)"#,
    )
    .execute(&mut conn)
    .await
    .expect("create pg");

    let error = copy_table_to_postgres(source.pool(), &mut conn, "T", COLUMNS)
        .await
        .expect_err("a REAL must not be cast into bigint");
    assert!(
        error.to_string().contains("REAL") && error.to_string().contains("bigint"),
        "{error}"
    );

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA \"{schema}\" CASCADE"
    )))
    .execute(&mut conn)
    .await
    .ok();
}

/// Chunk boundaries: the copy reads the source in chunks (512 rows in
/// `transfer.rs`), so an empty table, one ending exactly on a chunk, and one
/// spilling a single row past it must each arrive whole, in both directions.
#[tokio::test]
async fn copied_rows_survive_chunk_boundaries_in_both_directions() {
    const CHUNK: i64 = 512;
    let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let mut conn = PgConnection::connect(&url).await.expect("connect");
    let schema = format!("transfer_chunks_{}", std::process::id());
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"
    )))
    .execute(&mut conn)
    .await
    .expect("drop");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA \"{schema}\"")))
        .execute(&mut conn)
        .await
        .expect("create");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SET search_path TO \"{schema}\""
    )))
    .execute(&mut conn)
    .await
    .expect("search_path");
    sqlx::query(
        r#"CREATE TABLE "T" ("Id" bigint, "Text" text, "Real" double precision, "Blob" bytea, "Int" bigint)"#,
    )
    .execute(&mut conn)
    .await
    .expect("create pg");

    for count in [0, CHUNK, CHUNK + 1] {
        let source = Database::connect_in_memory().await.expect("source");
        sqlx::query(CREATE)
            .execute(source.pool())
            .await
            .expect("create");
        for id in 1..=count {
            sqlx::query(r#"INSERT INTO "T" VALUES (?, ?, ?, ?, ?)"#)
                .bind(id)
                .bind(format!("row-{id}"))
                .bind(1.5_f64)
                .bind(vec![u8::try_from(id % 251).expect("byte")])
                .bind(-id)
                .execute(source.pool())
                .await
                .expect("insert");
        }
        sqlx::query(r#"DELETE FROM "T""#)
            .execute(&mut conn)
            .await
            .expect("clear pg");

        let to_pg = copy_table_to_postgres(source.pool(), &mut conn, "T", COLUMNS)
            .await
            .expect("sqlite -> postgres");
        assert_eq!(to_pg, u64::try_from(count).expect("count fits"));

        let destination = Database::connect_in_memory().await.expect("destination");
        sqlx::query(CREATE)
            .execute(destination.pool())
            .await
            .expect("create destination");
        let back = copy_table_to_sqlite(&mut conn, destination.pool(), "T", COLUMNS)
            .await
            .expect("postgres -> sqlite");
        assert_eq!(back, u64::try_from(count).expect("count fits"));

        let before = values(source.pool()).await;
        let after = values(destination.pool()).await;
        assert_eq!(before.len(), usize::try_from(count).expect("count fits"));
        assert_eq!(
            table_digest(&before),
            table_digest(&after),
            "{count} rows changed across the round trip"
        );
    }

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA \"{schema}\" CASCADE"
    )))
    .execute(&mut conn)
    .await
    .ok();
}
