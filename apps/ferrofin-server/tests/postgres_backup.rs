//! `PG-07`: backup and restore on PostgreSQL.
//!
//! Skipped unless `FERROFIN_TEST_DATABASE_URL` names a disposable PostgreSQL
//! server. Each run creates its own scratch databases and drops them after.
//! The server boots through the composition root as in `postgres_boot`, the
//! backup goes through the real `/Backup` service (whose database snapshot is
//! `pg_dump`), and the archive is restored by the boot hook into a second
//! database: Ferrofin then boots on that one, and per-table digests prove it
//! holds the same data. A restore that fails must leave its database as it
//! was.

use std::collections::BTreeMap;
use std::io::Read as _;
use std::path::Path;

use ferrofin_core::backup::{RestoreDatabase, TreeRoots, apply_pending_restore};
use ferrofin_db::Database;
use ferrofin_db::pg_schema::read_postgres;
use ferrofin_db::transfer::{Value, postgres_row_values, table_digest};
use ferrofin_model::backup::BackupOptions;
use ferrofin_server::bootstrap::open_database;
use ferrofin_server::config::Config;
use ferrofin_server::seed::seed_default_admin;
use ferrofin_server::state::build_app_state;
use sqlx::{AssertSqlSafe, Connection as _, Executor as _, PgConnection};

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
            "ferrofin_backup_{}_{}",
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

/// A config that uses `url` as its database, with the private temporary
/// directory `tmp`.
fn config_on(url: &str, tmp: &Path) -> Config {
    Config {
        database_url: Some(url.to_owned()),
        admin_password: "pg07-pw".to_owned(),
        ..Config::test_stub(tmp)
    }
}

/// The ffmpeg paths a boot needs (the transcodes are never used here).
fn ffmpeg() -> ferrofin_server::bootstrap::FfmpegPaths {
    ferrofin_server::bootstrap::FfmpegPaths {
        encoder_app_path_display: None,
        ffmpeg: std::path::PathBuf::from("ffmpeg"),
        ffprobe: std::path::PathBuf::from("ffprobe"),
        capabilities: ferrofin_mediaencoding::FfmpegCapabilities::default(),
        chromaprint_muxer: false,
    }
}

/// Every table's digest on a PostgreSQL database (sqlx's own bookkeeping table
/// left out: the copy tool does not carry it, and it holds timestamps and
/// booleans the value model does not).
async fn postgres_digests(pool: &sqlx::PgPool) -> BTreeMap<String, String> {
    let mut conn = pool.acquire().await.expect("connection");
    let schema = read_postgres(&mut conn, "public")
        .await
        .expect("read the schema");
    let mut digests = BTreeMap::new();
    for (table, shape) in &schema.tables {
        if table == "_sqlx_migrations" {
            continue;
        }
        let columns: Vec<String> = shape.columns.keys().map(|c| format!("\"{c}\"")).collect();
        let types: Vec<&str> = shape
            .columns
            .values()
            .map(|column| column.pg_type.as_str())
            .collect();
        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT {} FROM \"{table}\"",
            columns.join(", ")
        )))
        .fetch_all(&mut *conn)
        .await
        .unwrap_or_else(|error| panic!("select {table}: {error}"));
        let values: Vec<Vec<Value>> = rows
            .iter()
            .map(|row| postgres_row_values(row, &types).expect("row values"))
            .collect();
        digests.insert(table.clone(), table_digest(&values));
    }
    digests
}

/// Fails, naming each table that differs with its row count on both sides,
/// when the restored database does not match `before`.
async fn assert_same(source: &Database, restored: &Database, before: &BTreeMap<String, String>) {
    use std::fmt::Write as _;

    let after = postgres_digests(restored.postgres_pool().expect("pool")).await;
    let mismatched: Vec<&String> = before
        .iter()
        .filter(|(table, digest)| after.get(*table) != Some(*digest))
        .map(|(table, _)| table)
        .collect();
    if mismatched.is_empty() {
        return;
    }
    let mut detail = String::new();
    for table in mismatched {
        let mut rows = Vec::new();
        for pool in [
            source.postgres_pool().expect("pool"),
            restored.postgres_pool().expect("pool"),
        ] {
            let count: i64 =
                sqlx::query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM \"{table}\"")))
                    .fetch_one(pool)
                    .await
                    .unwrap_or(-1);
            rows.push(count);
        }
        let _ = writeln!(detail, "{table}: source {}, restored {}", rows[0], rows[1]);
    }
    panic!("the restored database differs:\n{detail}");
}

/// The first bytes of one archive entry.
fn entry_header(archive: &Path, name: &str) -> Vec<u8> {
    let file = std::fs::File::open(archive).expect("archive");
    let mut zip = zip::ZipArchive::new(file).expect("zip");
    let mut entry = zip.by_name(name).expect("entry");
    let mut header = [0_u8; 5];
    entry.read_exact(&mut header).expect("header");
    header.to_vec()
}

/// Writes a minimal backup archive holding `database` as its database entry,
/// with a restorable manifest and this build's schema head.
fn write_archive(archive: &Path, database: &[u8]) {
    use std::io::Write as _;
    let manifest = format!(
        r#"{{"DateCreated":"2024-01-01T00:00:00Z","ServerVersion":"0.4.1","BackupEngineVersion":"{}","Options":{{}}}}"#,
        ferrofin_core::backup::BACKUP_ENGINE_VERSION
    );
    let file = std::fs::File::create(archive).expect("archive");
    let mut zip = zip::ZipWriter::new(file);
    let opts = zip::write::SimpleFileOptions::default();
    zip.start_file("manifest.json", opts).expect("manifest");
    zip.write_all(manifest.as_bytes()).expect("manifest");
    zip.start_file("ferrofin-schema-head", opts).expect("head");
    zip.write_all(ferrofin_db::schema_head().to_string().as_bytes())
        .expect("head");
    zip.start_file("data/ferrofin.db", opts).expect("database");
    zip.write_all(database).expect("database");
    zip.finish().expect("finish");
}

#[tokio::test]
async fn pg_07_a_postgres_backup_restores_into_a_second_database() {
    let Some(source) = ScratchDatabase::create().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL backup");
        return;
    };
    let target = ScratchDatabase::create().await.expect("second database");
    let tmp = tempfile::tempdir().expect("tempdir");
    let config = config_on(&source.url, tmp.path());

    let db = open_database(&config).await.expect("boot on postgres");
    db.record_started(ferrofin_health::build_version())
        .await
        .expect("record the start");
    db.meta_set("pg_07_marker", "kept")
        .await
        .expect("a marker row");
    let (shutdown_tx, _shutdown_rx) = tokio::sync::oneshot::channel();
    let wired = build_app_state(&db, &config, &ffmpeg(), None, shutdown_tx)
        .await
        .expect("app state wires");
    seed_default_admin(wired.state.users.as_ref(), &config)
        .await
        .expect("admin seeds");
    wired.lifecycle.set_serving();
    // The background tasks (the trigger scheduler, the HA sweeps) write lease
    // rows and heartbeats. Aborted, the database should be still; when a digest
    // shows it moved while it was dumped, the backup is taken again, so the
    // archive is known to hold the state compared below (pg_dump's snapshot is
    // between the two digests).
    for task in &wired.background {
        task.abort();
    }
    let backup = wired.state.backup.as_ref().expect("backup service");
    let pool = db.postgres_pool().expect("pool");
    let mut attempts = 0;
    let (before, manifest) = loop {
        let before = postgres_digests(pool).await;
        let manifest = backup
            .create_backup(BackupOptions::default())
            .await
            .expect("backup");
        let after = postgres_digests(pool).await;
        attempts += 1;
        assert!(
            before == after || attempts < 5,
            "the database kept changing during the backup; it cannot be compared"
        );
        if before == after {
            break (before, manifest);
        }
    };
    let archive = std::path::PathBuf::from(&manifest.path);
    let backups = config.data_dir.join("data/backups");
    assert!(archive.starts_with(&backups), "{}", archive.display());
    assert!(
        archive
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with("ferrofin-backup-")),
        "{}",
        archive.display()
    );
    assert_ne!(manifest.backup_engine_version, "");
    assert_eq!(entry_header(&archive, "data/ferrofin.db"), b"PGDMP");

    // Scheduling the restore writes the marker the boot hook applies.
    let name = archive
        .file_name()
        .expect("archive name")
        .to_string_lossy()
        .into_owned();
    backup
        .schedule_restore(&name)
        .await
        .expect("schedule restore");
    let marker = backups.join("restore-pending");
    assert_eq!(std::fs::read_to_string(&marker).expect("marker"), name);

    // The boot hook restores it into the second database. While another
    // session holds that database the restore is refused, and its one
    // transaction leaves it untouched.
    let roots = TreeRoots::defaults(
        &config.data_dir,
        &config.config_dir,
        &config.database_path(),
    );
    let held = PgConnection::connect(&target.url)
        .await
        .expect("second session");
    let refused = apply_pending_restore(&roots, RestoreDatabase::Postgres { url: &target.url })
        .expect_err("a held database is refused");
    assert!(!refused.partially_applied, "{refused}");
    assert!(refused.to_string().contains("another client"), "{refused}");
    drop(held);
    // The marker is one-shot: the refused attempt consumed it, so a boot that
    // retries writes it again.
    std::fs::write(&marker, &name).expect("marker again");
    let applied = apply_pending_restore(&roots, RestoreDatabase::Postgres { url: &target.url })
        .expect("restore");
    assert_eq!(applied.as_deref(), Some(archive.as_path()));
    assert!(!marker.exists(), "the marker is consumed");

    // Ferrofin boots on the restored database, and every table matches.
    let restored = open_database(&config_on(&target.url, tmp.path()))
        .await
        .expect("boot on the restored database");
    assert_same(&db, &restored, &before).await;
    assert_eq!(
        restored.meta_get("pg_07_marker").await.expect("marker"),
        Some("kept".to_owned())
    );
    restored.close().await;
    db.close().await;
    source.drop().await;
    target.drop().await;
}

#[tokio::test]
async fn pg_07_a_failed_restore_leaves_the_database_intact() {
    let Some(target) = ScratchDatabase::create().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL restore");
        return;
    };
    let tmp = tempfile::tempdir().expect("tempdir");
    let config = config_on(&target.url, tmp.path());
    let db = open_database(&config).await.expect("boot on postgres");
    db.record_started(ferrofin_health::build_version())
        .await
        .expect("record the start");
    db.meta_set("pg_07_keep", "this")
        .await
        .expect("a marker row");
    let before = postgres_digests(db.postgres_pool().expect("pool")).await;

    let backups = config.data_dir.join("data/backups");
    std::fs::create_dir_all(&backups).expect("backups");
    let roots = TreeRoots::defaults(
        &config.data_dir,
        &config.config_dir,
        &config.database_path(),
    );
    let marker = backups.join("restore-pending");

    // A database entry with the pg_dump magic but a body pg_restore cannot
    // read: the restore fails, and the database must be untouched.
    let corrupt = backups.join("ferrofin-backup-corrupt.zip");
    write_archive(&corrupt, b"PGDMP truncated");
    std::fs::write(&marker, "ferrofin-backup-corrupt.zip").expect("marker");
    let failure = apply_pending_restore(&roots, RestoreDatabase::Postgres { url: &target.url })
        .expect_err("the dump is corrupt");
    assert!(!failure.partially_applied, "{failure}");
    assert!(!marker.exists(), "the marker is consumed");
    assert_eq!(
        postgres_digests(db.postgres_pool().expect("pool")).await,
        before,
        "a failed restore changed the database"
    );

    // A SQLite backup is refused for a PostgreSQL server, touched by nothing.
    let foreign = backups.join("ferrofin-backup-sqlite.zip");
    write_archive(&foreign, b"SQLite format 3\0");
    std::fs::write(&marker, "ferrofin-backup-sqlite.zip").expect("marker");
    let failure = apply_pending_restore(&roots, RestoreDatabase::Postgres { url: &target.url })
        .expect_err("a SQLite backup cannot restore into PostgreSQL");
    assert!(!failure.partially_applied, "{failure}");
    assert!(failure.to_string().contains("Sqlite"), "{failure}");
    assert_eq!(
        postgres_digests(db.postgres_pool().expect("pool")).await,
        before,
        "the refused restore changed the database"
    );
    assert_eq!(
        db.meta_get("pg_07_keep").await.expect("marker"),
        Some("this".to_owned())
    );
    db.close().await;
    target.drop().await;
}
