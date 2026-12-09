//! Proves the PostgreSQL driver is wired, against a disposable server.
//!
//! Skipped unless `FERROFIN_TEST_DATABASE_URL` names a PostgreSQL database; the
//! backend-matrix CI job and a local `docker run postgres` set it. When it is
//! unset the test returns early with a message, so a checkout without a server
//! still passes, but a build that lost the `postgres` sqlx feature fails here.

/// Connects to `FERROFIN_TEST_DATABASE_URL` and round-trips a value.
#[tokio::test]
async fn postgres_driver_connects_and_round_trips() {
    let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL probe");
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("connect to the test PostgreSQL");
    let value: String = sqlx::query_scalar("SELECT 'ok'::text")
        .fetch_one(&pool)
        .await
        .expect("round-trip a text value");
    assert_eq!(value, "ok");
    pool.close().await;
}
