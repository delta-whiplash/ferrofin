//! `RT-12`: `export-jellyfin` from a PostgreSQL-backed server produces the
//! same file as the export from the SQLite copy B.
//!
//! Skipped unless `FERROFIN_TEST_DATABASE_URL` names a disposable PostgreSQL
//! server; the scratch database is dropped afterwards. One data directory is
//! exported twice: once with the server's database on PostgreSQL, and once
//! with B, the SQLite copy `db-migrate` makes of the same database. The two
//! outputs must be identical.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use ferrofin_server::bootstrap::open_database;
use ferrofin_server::config::Config;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions as _, Connection as _, Executor as _, PgConnection};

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
        let admin_url = std::env::var("FERROFIN_TEST_DATABASE_URL").ok()?;
        let name = format!("ferrofin_export_{}", std::process::id());
        let mut admin = PgConnection::connect(&admin_url)
            .await
            .expect("admin connection");
        // A leftover of a killed run has the same name.
        admin
            .execute(sqlx::AssertSqlSafe(format!(
                "DROP DATABASE IF EXISTS \"{name}\""
            )))
            .await
            .expect("drop the old scratch database");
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

/// Every file under `root`, relative to it, with its bytes.
fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut pending = vec![root.to_owned()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(dir).expect("read dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                pending.push(path);
            } else {
                let bytes = std::fs::read(&path).expect("read file");
                found.insert(path.strip_prefix(root).expect("relative").to_owned(), bytes);
            }
        }
    }
    found
}

/// Copies the tree at `from` to `to`.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create dir");
    for entry in std::fs::read_dir(from).expect("read dir") {
        let path = entry.expect("entry").path();
        let dest = to.join(path.file_name().expect("name"));
        if path.is_dir() {
            copy_dir(&path, &dest);
        } else {
            std::fs::copy(&path, &dest).expect("copy file");
        }
    }
}

/// The server id the export keeps.
const SERVER_ID: &str = "3f25fe64f745407b88841fa775eef31b";

/// A data directory the export reads: Ferrofin's configuration, a library and
/// some artwork.
fn write_source(source: &Path) {
    std::fs::create_dir_all(source.join("config")).expect("config");
    std::fs::write(
        source.join("config/system.json"),
        br#"{"ServerName": "pg export", "IsStartupWizardCompleted": true}"#,
    )
    .expect("system.json");
    std::fs::write(source.join("config/system_id"), format!("{SERVER_ID}\n")).expect("system_id");
    std::fs::create_dir_all(source.join("root/default/Movies")).expect("library");
    std::fs::write(
        source.join("root/default/Movies/options.json"),
        br#"{"SaveLocalMetadata": true, "PathInfos": [{"Path": "/media/movies"}]}"#,
    )
    .expect("options.json");
    std::fs::create_dir_all(source.join("metadata/library/ab/ab12")).expect("metadata");
    std::fs::write(
        source.join("metadata/library/ab/ab12/poster.jpg"),
        b"jpeg bytes",
    )
    .expect("poster");
}

/// Runs `ferrofin-server` with `args`, with the `FERROFIN_*` variables of the
/// test's environment removed (they would outrank the flags).
fn run(args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ferrofin-server"));
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("FERROFIN_") {
            command.env_remove(key);
        }
    }
    command.args(args);
    command.output().expect("run ferrofin-server")
}

/// Asserts the command succeeded, printing both streams when it did not.
fn succeeded(run: &Output) {
    assert!(
        run.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&run.stdout),
        String::from_utf8_lossy(&run.stderr)
    );
}

/// A port nothing listens on.
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("address")
        .port()
}

#[tokio::test]
async fn rt_12_export_from_postgres_matches_the_sqlite_copy() {
    let Some(database) = ScratchDatabase::create().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL export");
        return;
    };
    let tmp = tempfile::tempdir().expect("tempdir");
    let source = tmp.path().join("source");
    write_source(&source);

    // The server's database on PostgreSQL, booted and holding a row.
    let config = Config {
        database_url: Some(database.url.clone()),
        ..Config::test_stub(tmp.path())
    };
    let db = open_database(&config).await.expect("boot on postgres");
    db.record_started(ferrofin_health::build_version())
        .await
        .expect("record the start");
    db.meta_set("rt_12_marker", "from-postgres")
        .await
        .expect("a marker row");
    sqlx::query(
        r#"UPDATE "BaseItems" SET "Name" = 'from postgres'
           WHERE "Id" = '00000000-0000-0000-0000-000000000001'"#,
    )
    .execute(db.postgres_pool().expect("pool"))
    .await
    .expect("rename the placeholder");
    db.close().await;

    // B: the SQLite copy of the same database, through the db-migrate command.
    let sqlite = tmp.path().join("b.db");
    let sqlite_url = format!("sqlite://{}", sqlite.display());
    succeeded(&run(&[
        "db-migrate",
        "--from",
        &database.url,
        "--to",
        &sqlite_url,
    ]));
    let source_b = tmp.path().join("source-b");
    copy_dir(&source, &source_b);
    std::fs::copy(&sqlite, source_b.join("ferrofin.db")).expect("place B");

    // Export from PostgreSQL...
    let out_pg = tmp.path().join("out-pg");
    let port = free_port().to_string();
    succeeded(&run(&[
        "--database-url",
        &database.url,
        "--bind",
        "127.0.0.1",
        "--port",
        &port,
        "export-jellyfin",
        "--data-dir",
        source.to_str().expect("path"),
        "--out",
        out_pg.to_str().expect("path"),
    ]));
    // ...and from the SQLite copy B.
    let out_sqlite = tmp.path().join("out-sqlite");
    let port = free_port().to_string();
    succeeded(&run(&[
        "--bind",
        "127.0.0.1",
        "--port",
        &port,
        "export-jellyfin",
        "--data-dir",
        source_b.to_str().expect("path"),
        "--out",
        out_sqlite.to_str().expect("path"),
    ]));

    let exported_pg = files(&out_pg);
    let exported_sqlite = files(&out_sqlite);
    assert!(
        !exported_pg.is_empty() && exported_pg.contains_key(Path::new("data/jellyfin.db")),
        "{:?}",
        exported_pg.keys().collect::<Vec<_>>()
    );
    assert_eq!(
        exported_pg, exported_sqlite,
        "the export from PostgreSQL differs from the one from its SQLite copy"
    );

    // Non-vacuity: the row written on PostgreSQL is in the exported database.
    let mut conn = SqliteConnectOptions::new()
        .filename(out_pg.join("data/jellyfin.db"))
        .read_only(true)
        .connect()
        .await
        .expect("open the exported database");
    let names: Vec<String> =
        sqlx::query_scalar(r#"SELECT "Name" FROM "BaseItems" WHERE "Name" = 'from postgres'"#)
            .fetch_all(&mut conn)
            .await
            .expect("read the exported rows");
    sqlx::Connection::close(conn).await.expect("close");
    assert_eq!(names, ["from postgres".to_owned()]);

    database.drop().await;
}
