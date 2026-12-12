//! `HA-17`: two processes never write one SQLite database file.
//!
//! The first opener takes an exclusive lock on `<database>.ferrofin-lock`; a
//! second process is refused and told who holds it. The proof is a real second
//! process: this test binary spawned as a pod that opens the database and
//! parks, then killed.

use std::path::Path;
use std::time::Duration;

use ferrofin_db::Database;

/// The environment variable that turns this test binary into a pod.
const POD_MODE: &str = "FERROFIN_HA_POD";

/// The name the harness gives this test, for spawning a pod process. An
/// integration test is its binary's crate root, so the name has no module.
fn test_name() -> &'static str {
    "ha_17_second_process_on_one_sqlite_file_is_refused"
}

/// Spawns this test binary as a pod that opens `database` and parks.
fn spawn_pod(database: &Path, ready: &Path) -> std::process::Child {
    std::process::Command::new(std::env::current_exe().expect("the test binary"))
        .arg("--exact")
        .arg(test_name())
        .arg("--nocapture")
        .env(POD_MODE, "hold")
        .env("FERROFIN_HA_DB", database)
        .env("FERROFIN_HA_READY", ready)
        .spawn()
        .expect("spawn a pod process")
}

/// What the pod does: open the database, say so, and keep it open.
async fn run_pod() {
    let path = std::env::var("FERROFIN_HA_DB").expect("pod database");
    let db = Database::connect(&format!("sqlite://{path}"))
        .await
        .expect("the first process opens the database");
    std::fs::write(
        std::env::var("FERROFIN_HA_READY").expect("ready path"),
        b"1",
    )
    .expect("ready");
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        // Keeps the handle alive for the whole loop.
        let _ = &db;
    }
}

#[tokio::test]
async fn ha_17_second_process_on_one_sqlite_file_is_refused() {
    if std::env::var(POD_MODE).is_ok() {
        run_pod().await;
        return;
    }
    let directory = tempfile::tempdir().expect("tempdir");
    let database = directory.path().join("ferrofin.db");
    let ready = directory.path().join("ready");
    let url = format!("sqlite://{}", database.display());

    let mut pod = spawn_pod(&database, &ready);
    tokio::time::timeout(Duration::from_secs(60), async {
        while !ready.exists() {
            if let Some(status) = pod.try_wait().expect("wait the pod") {
                panic!("the pod exited before opening the database: {status}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the pod opened the database");

    // This process is the second server on the same file: refused, and told
    // which process holds it.
    let refused = Database::connect(&url).await;
    let error = match refused {
        Ok(_) => panic!("a second process must not open one SQLite database"),
        Err(error) => error.to_string(),
    };
    assert!(error.contains("already open"), "{error}");
    assert!(
        error.contains(&pod.id().to_string()),
        "the refusal names the holder's pid: {error}"
    );

    // The holder dies: the OS releases the lock, and the file opens again.
    pod.kill().expect("kill the pod");
    pod.wait().expect("reap the pod");
    let _reopened = Database::connect(&url)
        .await
        .expect("the database opens once its holder is gone");
}
