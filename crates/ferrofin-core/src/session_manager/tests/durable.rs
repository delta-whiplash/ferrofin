//! `HA-01`: on PostgreSQL the session pool is `FerrofinSessions` rows, so a
//! session survives the pod that created it, a reconnect lands on the same id,
//! and an idle window that lapses makes it invisible at once and then swept.
//!
//! The proof needs a real PostgreSQL server (`FERROFIN_TEST_DATABASE_URL`);
//! without one it returns early, like the other PostgreSQL legs. Two flavours:
//! two managers over one database (the shared rows, in one process), and two
//! real OS processes running this same test binary as "pods", one of them
//! `SIGKILL`ed.

use std::process::{Child, Command};
use std::time::Duration;

use ferrofin_db::Database;
use ferrofin_db::dialect::{Sql, now_ms};
use ferrofin_traits::session::SessionManager;
use uuid::Uuid;

use super::{manager, test_db};
use crate::postgres_backend_tests::PostgresTest;

/// The environment variable that turns this test binary into a pod.
const POD_MODE: &str = "FERROFIN_HA_POD";

/// The name the harness gives this test, for spawning a pod process.
fn test_name() -> String {
    let module = module_path!();
    format!(
        "{}::ha_01_sessions_survive_a_pod_restart",
        module.split_once("::").map_or(module, |(_, rest)| rest)
    )
}

/// Spawns this test binary as one pod process.
fn spawn_pod(test: &PostgresTest, mode: &str, session: Option<&str>) -> Child {
    let mut command = Command::new(std::env::current_exe().expect("the test binary"));
    command
        .arg("--exact")
        .arg(test_name())
        .arg("--nocapture")
        .env(POD_MODE, mode)
        .env("FERROFIN_HA_URL", &test.url)
        .env("FERROFIN_HA_SCHEMA", &test.schema);
    if let Some(session) = session {
        command.env("FERROFIN_HA_SESSION", session);
    }
    command.spawn().expect("spawn a pod process")
}

/// What a pod process does, then exits (the create pod parks until killed).
async fn run_pod(mode: &str) {
    let url = std::env::var("FERROFIN_HA_URL").expect("pod url");
    let schema = std::env::var("FERROFIN_HA_SCHEMA").expect("pod schema");
    let db = Database::connect_postgres_in_schema(&url, &schema)
        .await
        .expect("pod database");
    let pod = manager(&db);
    let session = || std::env::var("FERROFIN_HA_SESSION").expect("pod session id");
    match mode {
        // A pod serves a login, then stays alive until the parent kills it.
        "create" => {
            pod.log_session_activity("Web", "1.0", "dev-process", "Chrome", "1.2.3.4", None)
                .await
                .expect("login");
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
        // Another pod sees the session in the rows.
        "list" => {
            let want = session();
            let listed = pod
                .get_sessions(Uuid::nil(), None, None, None, true)
                .await
                .expect("list");
            std::process::exit(i32::from(
                !listed
                    .iter()
                    .any(|listed| listed.id.as_deref() == Some(want.as_str())),
            ));
        }
        // A restarted pod reuses the same id for the same client and device.
        "reconnect" => {
            let want = session();
            let again = pod
                .log_session_activity("Web", "1.0", "dev-process", "Chrome", "1.2.3.4", None)
                .await
                .expect("reconnect");
            std::process::exit(i32::from(again.id.as_deref() != Some(want.as_str())));
        }
        // The sweep deletes the expired row.
        "sweep" => pod.sweep_sessions().await,
        other => panic!("unknown pod mode {other}"),
    }
}

#[tokio::test]
async fn ha_01_sessions_survive_a_pod_restart() {
    if let Ok(mode) = std::env::var(POD_MODE) {
        run_pod(&mode).await;
        return;
    }
    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let db = &test.db;

    // Pod A serves a request, creating the session row.
    let pod_a = manager(db);
    let first = pod_a
        .log_session_activity("Web", "1.0", "dev-ha", "Chrome", "1.2.3.4", None)
        .await
        .expect("first request");
    let id = first.id.clone().expect("session id");
    assert_ne!(id, "");

    // Pod A dies: its process memory (the manager) is gone. Pod A' starts,
    // and pod B never served a request for this client at all.
    drop(pod_a);
    let pod_a2 = manager(db);
    let pod_b = manager(db);
    let listed = pod_b
        .get_sessions(Uuid::nil(), None, None, None, true)
        .await
        .expect("listing");
    assert!(
        listed
            .iter()
            .any(|session| session.id.as_deref() == Some(id.as_str())),
        "the session survived the pod that created it: {listed:?}"
    );

    // The client reconnects to the restarted pod: the same key, the same id.
    let again = pod_a2
        .log_session_activity("Web", "1.0", "dev-ha", "Chrome", "1.2.3.4", None)
        .await
        .expect("reconnect");
    assert_eq!(
        again.id.as_deref(),
        Some(id.as_str()),
        "a reconnect reuses the session id"
    );

    // The idle window lapses (injected, never slept): invisible at once.
    let mut connection = db.acquire_writer().await.expect("acquire");
    connection
        .execute(&Sql::new(format!(
            r#"UPDATE "FerrofinSessions" SET "ExpiresAtMs" = {} - 1 WHERE "Id" = '{}'"#,
            now_ms(connection.dialect()),
            id
        )))
        .await
        .expect("expire");
    drop(connection);
    assert!(
        pod_b
            .get_sessions(Uuid::nil(), None, None, None, true)
            .await
            .expect("listing")
            .is_empty(),
        "an expired session is invisible before the sweep"
    );

    // The sweep deletes the row and runs the end-of-session cleanup.
    pod_b.sweep_sessions().await;
    assert_eq!(session_row_count(db).await, 0, "the sweep removed the row");

    test.cleanup().await;
}

/// The same restart across real processes: a pod process logs in, the parent
/// `SIGKILL`s it, and other pod processes list, reconnect and sweep the row.
#[tokio::test]
async fn ha_01_sessions_survive_a_pod_process_restart() {
    if let Ok(mode) = std::env::var(POD_MODE) {
        run_pod(&mode).await;
        return;
    }
    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let db = &test.db;

    // Pod A is a real process; wait for its row by polling the database.
    let mut pod_a = spawn_pod(&test, "create", None);
    let id = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let mut connection = db.acquire().await.expect("acquire");
            let rows = connection
                .fetch_all(&Sql::new(
                    r#"SELECT "Id" FROM "FerrofinSessions" WHERE "DeviceId" = 'dev-process'"#,
                ))
                .await
                .expect("read the pod's row");
            if let Some(id) = rows.first().and_then(|row| row.text("Id")) {
                return id.to_owned();
            }
            drop(connection);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the pod process wrote its session row");

    // SIGKILL: no shutdown path, no chance to clean up.
    pod_a.kill().expect("kill the pod");
    pod_a.wait().expect("reap the pod");

    // A new process lists the session the dead one left.
    assert!(
        spawn_pod(&test, "list", Some(&id))
            .wait()
            .expect("list pod")
            .success(),
        "a second pod process lists the session of the killed one"
    );
    // And a restarted pod reconnects onto the same id.
    assert!(
        spawn_pod(&test, "reconnect", Some(&id))
            .wait()
            .expect("reconnect pod")
            .success(),
        "a restarted pod reuses the session id"
    );

    // Inject the expiry, prove it is invisible, then sweep it in another pod.
    let mut connection = db.acquire_writer().await.expect("acquire");
    connection
        .execute(&Sql::new(format!(
            r#"UPDATE "FerrofinSessions" SET "ExpiresAtMs" = {} - 1"#,
            now_ms(connection.dialect())
        )))
        .await
        .expect("expire");
    drop(connection);
    assert!(
        !spawn_pod(&test, "list", Some(&id))
            .wait()
            .expect("list pod")
            .success(),
        "an expired session is invisible to every pod before the sweep"
    );
    assert!(
        spawn_pod(&test, "sweep", None)
            .wait()
            .expect("sweep pod")
            .success()
    );
    assert_eq!(session_row_count(db).await, 0, "the sweep removed the row");

    test.cleanup().await;
}

/// What one run of [`exercise_access_token`] observed.
#[derive(Debug, PartialEq, Eq)]
struct TokenObservations {
    devices_at_start: i64,
    bogus_logout_ok: bool,
    devices_after_bogus_logout: i64,
    logout_ok: bool,
    devices_after_logout: i64,
    second_logout_ok: bool,
    devices_after_second_logout: i64,
}

/// Seeds one `Users` row through the neutral executor, so the same fixture
/// runs on SQLite and PostgreSQL (mirrors `seed_named_user`'s insert).
async fn seed_user_neutral(db: &Database, id: Uuid, username: &str) {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_db::transfer::Value;

    let mut connection = db.acquire_writer().await.expect("writer");
    let mut insert = Sql::new(
        r#"INSERT INTO "Users"
           ("Id", "AuthenticationProviderId", "DisplayCollectionsView",
            "DisplayMissingEpisodes", "EnableAutoLogin", "EnableLocalPassword",
            "EnableNextEpisodeAutoPlay", "EnableUserPreferenceAccess",
            "HidePlayedInLatest", "InternalId", "InvalidLoginAttemptCount",
            "MaxActiveSessions", "MustUpdatePassword",
            "PasswordResetProviderId", "PlayDefaultAudioTrack",
            "RememberAudioSelections", "RememberSubtitleSelections",
            "RowVersion", "SubtitleMode", "SyncPlayAccess", "Username", "NormalizedUsername")
           VALUES (?1, '', 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, '', 1, 1, 1, 0, 0, 0, ?2, ?3)"#,
    );
    insert.bind(Value::Text(guid_to_db(id)));
    insert.bind(Value::Text(username.to_owned()));
    insert.bind(Value::Text(
        ferrofin_util::string_extensions::upper_invariant(username),
    ));
    connection.execute(&insert).await.expect("seed user");
}

/// How many `Devices` rows there are, read through the neutral executor.
async fn device_count(db: &Database) -> i64 {
    let mut connection = db.acquire().await.expect("acquire");
    let rows = connection
        .fetch_all(&Sql::new(r#"SELECT COUNT(*) AS "Total" FROM "Devices""#))
        .await
        .expect("count devices");
    rows.first()
        .and_then(|row| row.integer("Total"))
        .unwrap_or(-1)
}

/// Logs a fixed device out by token through the session manager: a bogus
/// token leaves the row, the real token deletes it, and a second logout is
/// a no-op — returning everything observed. This is the
/// `device_by_access_token` port's both-backends exercise: the token,
/// username and device fields are fixed, so only the backend varies. The
/// exercise goes through `logout` rather than
/// `get_session_by_authentication_token` because the latter's session
/// upsert stamps user activity through `user_activity_repository.rs`, a
/// separate unported site outside this port's scope.
async fn exercise_access_token(db: &Database) -> TokenObservations {
    use ferrofin_db::entities::security::DeviceEntity;
    use ferrofin_db::store::guid_to_db;
    use ferrofin_traits::devices::DeviceManager as _;

    let user_id = Uuid::from_u128(0x5E55_0001);
    seed_user_neutral(db, user_id, "tokenuser").await;
    let stamp = chrono::DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
        .expect("stamp")
        .with_timezone(&chrono::Utc);
    crate::device_manager::FerrofinDeviceManager::new(db.clone())
        .create_device(&DeviceEntity {
            id: 0,
            access_token: "tok-session-1".to_owned(),
            app_name: "Web".to_owned(),
            app_version: "1.0".to_owned(),
            date_created: stamp,
            date_last_activity: stamp,
            date_modified: stamp,
            device_id: "dev-token".to_owned(),
            device_name: "Chrome".to_owned(),
            is_active: true,
            user_id: guid_to_db(user_id),
        })
        .await
        .expect("create device");

    let mgr = manager(db);
    let devices_at_start = device_count(db).await;
    let bogus_logout_ok = mgr.logout("tok-bogus").await.is_ok();
    let devices_after_bogus_logout = device_count(db).await;
    let logout_ok = mgr.logout("tok-session-1").await.is_ok();
    let devices_after_logout = device_count(db).await;
    let second_logout_ok = mgr.logout("tok-session-1").await.is_ok();
    let devices_after_second_logout = device_count(db).await;

    TokenObservations {
        devices_at_start,
        bogus_logout_ok,
        devices_after_bogus_logout,
        logout_ok,
        devices_after_logout,
        second_logout_ok,
        devices_after_second_logout,
    }
}

/// `device_by_access_token` (the last direct-SQL site in
/// `session_manager.rs`) finds the device bearing a token, misses a bogus
/// one, and so logs out identically on SQLite and PostgreSQL.
#[tokio::test]
async fn device_by_access_token_agrees_on_both_backends() {
    let sqlite = test_db().await;
    let expected = exercise_access_token(&sqlite).await;
    assert_eq!(expected.devices_at_start, 1);
    assert!(expected.bogus_logout_ok);
    assert_eq!(expected.devices_after_bogus_logout, 1);
    assert!(expected.logout_ok);
    assert_eq!(expected.devices_after_logout, 0);
    assert!(expected.second_logout_ok);
    assert_eq!(expected.devices_after_second_logout, 0);

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_access_token(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual, "the token round trip agrees");
}

/// How many session rows there are.
async fn session_row_count(db: &Database) -> i64 {
    let mut connection = db.acquire().await.expect("acquire");
    let rows = connection
        .fetch_all(&Sql::new(
            r#"SELECT COUNT(*) AS "Total" FROM "FerrofinSessions""#,
        ))
        .await
        .expect("count");
    rows.first()
        .and_then(|row| row.integer("Total"))
        .unwrap_or(0)
}
