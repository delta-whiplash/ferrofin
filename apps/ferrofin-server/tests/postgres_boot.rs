//! The server boots on PostgreSQL.
//!
//! Skipped unless `FERROFIN_TEST_DATABASE_URL` names a disposable PostgreSQL
//! server (the backend-matrix CI job and a local `docker run postgres` set it).
//! Each run creates a scratch database of its own, boots the composition root
//! on it exactly as the server does ([`open_database`] baselines the schema,
//! [`build_app_state`] wires every manager, [`seed_default_admin`] creates the
//! administrator), and drives the real router with `tower`'s
//! [`ServiceExt::oneshot`](tower::ServiceExt::oneshot): no network sockets.
//! The database is dropped afterwards.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use ferrofin_server::bootstrap::open_database;
use ferrofin_server::config::Config;
use ferrofin_server::seed::seed_default_admin;
use ferrofin_server::state::build_app_state;
use sqlx::{Connection as _, Executor as _, PgConnection};
use tower::ServiceExt as _;

/// `url` with its database name replaced by `database` (query parameters kept).
fn with_database(url: &str, database: &str) -> String {
    let (base, query) = url.split_once('?').unwrap_or((url, ""));
    let base = base.rsplit_once('/').map_or(base, |(head, _)| head);
    match query {
        "" => format!("{base}/{database}"),
        query => format!("{base}/{database}?{query}"),
    }
}

/// A scratch database, dropped at the end.
struct ScratchDatabase {
    /// The server's URL for it.
    url: String,
    /// Where the admin connection goes (the test URL itself).
    admin_url: String,
    /// Its name.
    name: String,
}

impl ScratchDatabase {
    /// Creates it, or `None` without `FERROFIN_TEST_DATABASE_URL`.
    async fn create() -> Option<Self> {
        /// The next name, so parallel tests never share a database.
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let admin_url = std::env::var("FERROFIN_TEST_DATABASE_URL").ok()?;
        // Names may only be reused once their old connections are gone.
        let name = format!(
            "ferrofin_boot_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        );
        let mut admin = PgConnection::connect(&admin_url)
            .await
            .expect("admin connection");
        admin
            .execute(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
            .await
            .expect("create scratch database");
        Some(Self {
            url: with_database(&admin_url, &name),
            admin_url,
            name,
        })
    }

    /// Drops it. Every pool on it must be closed first.
    async fn drop(self) {
        // A failed boot's pool closes its connections in the background, and
        // DROP DATABASE refuses while any session remains: retry briefly.
        for _ in 0..20 {
            let Ok(mut admin) = PgConnection::connect(&self.admin_url).await else {
                return;
            };
            let dropped = admin
                .execute(sqlx::AssertSqlSafe(format!(
                    "DROP DATABASE IF EXISTS \"{}\"",
                    self.name
                )))
                .await;
            if dropped.is_ok() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
}

/// One request through the real router, returning its status and body.
async fn get(router: &axum::Router, path: &str) -> (StatusCode, String) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("infallible router");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn the_server_boots_on_postgres_and_serves_public_info_and_health() {
    let Some(scratch) = ScratchDatabase::create().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL boot");
        return;
    };
    let tmp = tempfile::tempdir().expect("tempdir");
    let config = Config {
        database_url: Some(scratch.url.clone()),
        admin_password: "postgres-boot-pw".to_owned(),
        ..Config::test_stub(tmp.path())
    };

    let db = open_database(&config).await.expect("boot on postgres");
    assert_eq!(
        db.backend(),
        ferrofin_db::backend::DatabaseBackend::Postgres
    );
    // One baseline, not the 64 SQLite migrations.
    let versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
            .fetch_all(db.postgres_pool().expect("pool"))
            .await
            .expect("versions");
    assert_eq!(versions, [ferrofin_db::schema_head()]);

    let ffmpeg = ferrofin_server::bootstrap::FfmpegPaths {
        encoder_app_path_display: None,
        ffmpeg: std::path::PathBuf::from("ffmpeg"),
        ffprobe: std::path::PathBuf::from("ffprobe"),
        capabilities: ferrofin_mediaencoding::FfmpegCapabilities::default(),
        chromaprint_muxer: false,
    };
    let (shutdown_tx, _shutdown_rx) = tokio::sync::oneshot::channel();
    let wired = build_app_state(&db, &config, &ffmpeg, None, shutdown_tx)
        .await
        .expect("app state wires");
    seed_default_admin(wired.state.users.as_ref(), &config)
        .await
        .expect("admin seeds");
    // The role the server reaches once its listeners answer; `/health`'s role
    // check requires it.
    wired.lifecycle.set_serving();
    let admin: i64 =
        sqlx::query_scalar(r#"SELECT count(*) FROM "Users" WHERE "Username" = 'admin'"#)
            .fetch_one(db.postgres_pool().expect("pool"))
            .await
            .expect("admin row");
    assert_eq!(admin, 1);

    let router = ferrofin_api::create_router(wired.state.clone());
    let (status, body) = get(&router, "/System/Info/Public").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains(r#""ProductName":"Jellyfin Server""#),
        "{body}"
    );
    let (status, body) = get(&router, "/health").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("Healthy"), "{body}");

    // A restart on the same database: the baseline is a no-op, the wiring
    // comes up again, and readiness is served without a second administrator.
    drop(router);
    drop(wired);
    db.close().await;
    let db = open_database(&config).await.expect("restart on postgres");
    let versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
            .fetch_all(db.postgres_pool().expect("pool"))
            .await
            .expect("versions");
    assert_eq!(versions, [ferrofin_db::schema_head()]);
    let (shutdown_tx, _shutdown_rx) = tokio::sync::oneshot::channel();
    let wired = build_app_state(&db, &config, &ffmpeg, None, shutdown_tx)
        .await
        .expect("app state wires on restart");
    wired.lifecycle.set_serving();
    let router = ferrofin_api::create_router(wired.state.clone());
    let (status, body) = get(&router, "/health/ready").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let admin: i64 =
        sqlx::query_scalar(r#"SELECT count(*) FROM "Users" WHERE "Username" = 'admin'"#)
            .fetch_one(db.postgres_pool().expect("pool"))
            .await
            .expect("admin row");
    assert_eq!(admin, 1, "the restart seeded a second admin");

    drop(router);
    drop(wired);
    db.close().await;
    scratch.drop().await;
}

/// Runs `statements` in one transaction on `url`. `SET LOCAL` reverts at the
/// commit, so a session setting never leaks out of the helper.
async fn execute_all(url: &str, statements: &[&str]) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    let mut tx = conn.begin().await.expect("begin");
    for statement in statements {
        sqlx::query(sqlx::AssertSqlSafe((*statement).to_owned()))
            .execute(&mut *tx)
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    tx.commit().await.expect("commit");
    conn.close().await.expect("close");
}

/// A config that boots the server on `url`, with a private temporary dir.
fn boot_config(url: &str, tmp: &std::path::Path) -> Config {
    Config {
        database_url: Some(url.to_owned()),
        admin_password: "postgres-boot-pw".to_owned(),
        ..Config::test_stub(tmp)
    }
}

#[tokio::test]
async fn pg_06_a_dangling_foreign_key_refuses_the_postgres_boot() {
    let Some(scratch) = ScratchDatabase::create().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL integrity boot");
        return;
    };
    let tmp = tempfile::tempdir().expect("tempdir");
    let config = boot_config(&scratch.url, tmp.path());

    // A clean database boots.
    let db = open_database(&config)
        .await
        .expect("clean boot on postgres");
    db.close().await;

    // One row whose parent does not exist, written with the FK triggers off.
    // `session_replication_role` needs a superuser; the disposable test
    // server's role is one.
    execute_all(
        &scratch.url,
        &[
            "SET LOCAL session_replication_role = 'replica'",
            r#"INSERT INTO "AncestorIds" ("ItemId", "ParentItemId")
               VALUES ('pg-06-child', 'pg-06-parent')"#,
        ],
    )
    .await;

    let error = open_database(&config)
        .await
        .expect_err("the dangling row refuses the boot");
    let message = format!("{error:#}");
    assert!(message.contains("foreign-key violation"), "{message}");
    // Both columns of AncestorIds reference BaseItems.
    assert!(message.contains("AncestorIds → BaseItems: 2"), "{message}");

    // Removing it lets the next boot through again.
    execute_all(
        &scratch.url,
        &[
            "SET LOCAL session_replication_role = 'replica'",
            r#"DELETE FROM "AncestorIds" WHERE "ItemId" = 'pg-06-child'"#,
        ],
    )
    .await;
    let db = open_database(&config).await.expect("boot after the repair");
    db.close().await;
    scratch.drop().await;
}

#[tokio::test]
async fn pg_06_a_schema_that_drifted_from_this_build_is_refused() {
    let Some(scratch) = ScratchDatabase::create().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL schema check");
        return;
    };
    let tmp = tempfile::tempdir().expect("tempdir");
    let config = boot_config(&scratch.url, tmp.path());
    let db = open_database(&config).await.expect("clean boot");
    db.close().await;

    execute_all(&scratch.url, &[r#"DROP TABLE "KeyframeData""#]).await;
    let error = open_database(&config)
        .await
        .expect_err("the missing table refuses the boot");
    let message = format!("{error:#}");
    assert!(
        message.contains("PostgreSQL integrity check failed"),
        "{message}"
    );
    assert!(
        message.contains("table KeyframeData is missing"),
        "{message}"
    );
    scratch.drop().await;
}

#[tokio::test]
async fn pg_06_an_unvalidated_constraint_is_refused() {
    let Some(scratch) = ScratchDatabase::create().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL constraint check");
        return;
    };
    let tmp = tempfile::tempdir().expect("tempdir");
    let config = boot_config(&scratch.url, tmp.path());
    let db = open_database(&config).await.expect("clean boot");
    db.close().await;

    // The same foreign key, re-added NOT VALID: the model still matches, so
    // the constraint-validation check is the one that must refuse it.
    execute_all(
        &scratch.url,
        &[
            r#"ALTER TABLE "AncestorIds" DROP CONSTRAINT "AncestorIds_ItemId_fkey""#,
            r#"ALTER TABLE "AncestorIds" ADD CONSTRAINT "AncestorIds_ItemId_fkey"
               FOREIGN KEY ("ItemId") REFERENCES "BaseItems" ("Id") ON DELETE CASCADE
               DEFERRABLE INITIALLY IMMEDIATE NOT VALID"#,
        ],
    )
    .await;
    let error = open_database(&config)
        .await
        .expect_err("the NOT VALID constraint refuses the boot");
    let message = format!("{error:#}");
    assert!(message.contains("not validated"), "{message}");
    assert!(
        message.contains("AncestorIds.AncestorIds_ItemId_fkey"),
        "{message}"
    );

    execute_all(
        &scratch.url,
        &[r#"ALTER TABLE "AncestorIds" VALIDATE CONSTRAINT "AncestorIds_ItemId_fkey""#],
    )
    .await;
    let db = open_database(&config).await.expect("boot after validating");
    db.close().await;
    scratch.drop().await;
}
