//! Claiming shared work in the HA cluster: the scan queue and Live TV
//! ownership rows.
//!
//! The tables live in `ferrofin-db` (`cluster_scan_requests`, `cluster_livetv`)
//! and the library/Live TV managers own the work; this is the worker side they
//! claim through: a pod takes a row with a fence, heartbeats it, and finishes
//! it, and a crashed pod's row is reset for the next attempt
//! (`docs/investigations/postgres-ha-state-design.md`, sections 4.8 and 4.9).
//!
//! On SQLite the single process keeps its own queues; nothing here runs.

use ferrofin_db::Database;
use ferrofin_db::cluster_livetv;
use ferrofin_db::cluster_scan_requests::{self, ScanRequestRecord};
use ferrofin_traits::error::ServiceError;
use ferrofin_traits::stubs::RecordingOwnership;

use crate::ha_leases::instance_id;

/// How long a claimed row stays valid without a heartbeat.
pub const CLAIM_TTL_MS: i64 = 60_000;

/// One pod's handle on the shared claim tables.
pub struct ClaimWorker {
    db: Database,
    owner: String,
}

impl std::fmt::Debug for ClaimWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClaimWorker")
            .field("owner", &self.owner)
            .finish_non_exhaustive()
    }
}

impl ClaimWorker {
    /// A worker for this process.
    #[must_use]
    pub fn new(db: Database) -> Self {
        Self {
            db,
            owner: instance_id(),
        }
    }

    /// A worker with an explicit owner id (two pods in one process, in tests).
    #[must_use]
    pub fn with_owner(db: Database, owner: &str) -> Self {
        Self {
            db,
            owner: owner.to_owned(),
        }
    }

    /// The pod id this worker claims as.
    #[must_use]
    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// Queues a scan, coalescing onto an active row with the same key.
    ///
    /// # Errors
    /// A database error.
    pub async fn enqueue_scan(
        &self,
        request_key: &str,
        target_kind: &str,
        target_id: Option<&str>,
        priority: i64,
        requested_by: Option<&str>,
    ) -> Result<Option<i64>, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_scan_requests::enqueue(
            &mut connection,
            &ScanRequestRecord {
                request_key: request_key.to_owned(),
                target_kind: target_kind.to_owned(),
                target_id: target_id.map(ToOwned::to_owned),
                priority,
                requested_by: requested_by.map(ToOwned::to_owned),
                ..ScanRequestRecord::default()
            },
        )
        .await
        .map_err(|err| ServiceError::backend(format!("scan queue: {err}")))
    }

    /// Claims the next pending scan for this pod, bumping its fence and
    /// attempt.
    ///
    /// # Errors
    /// A database error.
    pub async fn claim_scan(&self, ttl_ms: i64) -> Result<Option<ScanRequestRecord>, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_scan_requests::claim(&mut connection, &self.owner, ttl_ms)
            .await
            .map_err(|err| ServiceError::backend(format!("scan queue: {err}")))
    }

    /// Claims one specific pending scan for this pod, bumping its fence and
    /// attempt; `None` when another worker claimed it first. The runtime
    /// enqueues the request it is about to run and claims that row
    /// ([`claim_scan`](Self::claim_scan) takes the oldest pending one).
    ///
    /// # Errors
    /// A database error.
    pub async fn claim_scan_row(
        &self,
        id: i64,
        ttl_ms: i64,
    ) -> Result<Option<ScanRequestRecord>, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_scan_requests::claim_by_id(&mut connection, id, &self.owner, ttl_ms)
            .await
            .map_err(|err| ServiceError::backend(format!("scan queue: {err}")))
    }

    /// The active (pending or running) row for `request_key`, if any.
    ///
    /// # Errors
    /// A database error.
    pub async fn active_scan(
        &self,
        request_key: &str,
    ) -> Result<Option<ScanRequestRecord>, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_scan_requests::active(&mut connection, request_key)
            .await
            .map_err(|err| ServiceError::backend(format!("scan queue: {err}")))
    }

    /// Pushes a claimed scan's expiry out; `false` means the claim was lost.
    ///
    /// # Errors
    /// A database error.
    pub async fn heartbeat_scan(
        &self,
        claim: &ScanRequestRecord,
        ttl_ms: i64,
    ) -> Result<bool, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_scan_requests::heartbeat(
            &mut connection,
            claim.id,
            &self.owner,
            claim.fencing_token,
            ttl_ms,
        )
        .await
        .map_err(|err| ServiceError::backend(format!("scan queue: {err}")))
    }

    /// Ends a claimed scan; `false` means the claim was lost and the outcome
    /// is discarded.
    ///
    /// # Errors
    /// A database error.
    pub async fn finish_scan(
        &self,
        claim: &ScanRequestRecord,
        status: &str,
        result: Option<&str>,
    ) -> Result<bool, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_scan_requests::finish(
            &mut connection,
            claim.id,
            &self.owner,
            claim.fencing_token,
            status,
            result,
        )
        .await
        .map_err(|err| ServiceError::backend(format!("scan queue: {err}")))
    }

    /// Returns a crashed worker's running scans to pending.
    ///
    /// # Errors
    /// A database error.
    pub async fn reset_expired_scans(&self) -> Result<u64, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_scan_requests::reset_expired(&mut connection)
            .await
            .map_err(|err| ServiceError::backend(format!("scan queue: {err}")))
    }

    /// Claims a recording for this pod, or `None` while a live owner holds it.
    ///
    /// # Errors
    /// A database error.
    pub async fn claim_recording(
        &self,
        recording_id: &str,
        channel_id: Option<&str>,
        ttl_ms: i64,
    ) -> Result<Option<i64>, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_livetv::claim_recording(
            &mut connection,
            recording_id,
            &self.owner,
            channel_id,
            "starting",
            ttl_ms,
        )
        .await
        .map_err(|err| ServiceError::backend(format!("live tv ownership: {err}")))
    }

    /// Claims a tuner for `recording_id`, or `None` while a live lease (or the
    /// recording's own other tuner) holds it.
    ///
    /// # Errors
    /// A database error.
    pub async fn claim_tuner(
        &self,
        tuner_key: &str,
        recording_id: &str,
        ttl_ms: i64,
    ) -> Result<Option<i64>, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_livetv::claim_tuner(
            &mut connection,
            tuner_key,
            recording_id,
            &self.owner,
            ttl_ms,
        )
        .await
        .map_err(|err| ServiceError::backend(format!("live tv ownership: {err}")))
    }

    /// A connection to the shared database.
    async fn connect(&self) -> Result<ferrofin_db::executor::DbConnection, ServiceError> {
        self.db
            .acquire()
            .await
            .map_err(|err| ServiceError::backend(format!("claim database: {err}")))
    }
}

#[async_trait::async_trait]
impl RecordingOwnership for ClaimWorker {
    async fn claim_recording(
        &self,
        recording_id: &str,
        channel_id: Option<&str>,
        ttl_ms: i64,
    ) -> Result<Option<i64>, ServiceError> {
        Self::claim_recording(self, recording_id, channel_id, ttl_ms).await
    }

    async fn heartbeat_recording(
        &self,
        recording_id: &str,
        token: i64,
        state: &str,
        ttl_ms: i64,
    ) -> Result<bool, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_livetv::heartbeat_recording(
            &mut connection,
            recording_id,
            &self.owner,
            token,
            state,
            ttl_ms,
        )
        .await
        .map_err(|err| ServiceError::backend(format!("live tv ownership: {err}")))
    }

    async fn release_recording(
        &self,
        recording_id: &str,
        token: i64,
    ) -> Result<bool, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_livetv::release_recording(&mut connection, recording_id, &self.owner, token)
            .await
            .map_err(|err| ServiceError::backend(format!("live tv ownership: {err}")))
    }

    async fn claim_tuner(
        &self,
        tuner_key: &str,
        recording_id: &str,
        ttl_ms: i64,
    ) -> Result<Option<i64>, ServiceError> {
        Self::claim_tuner(self, tuner_key, recording_id, ttl_ms).await
    }

    async fn heartbeat_tuner(
        &self,
        tuner_key: &str,
        recording_id: &str,
        token: i64,
        ttl_ms: i64,
    ) -> Result<bool, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_livetv::heartbeat_tuner(
            &mut connection,
            tuner_key,
            recording_id,
            &self.owner,
            token,
            ttl_ms,
        )
        .await
        .map_err(|err| ServiceError::backend(format!("live tv ownership: {err}")))
    }

    async fn release_tuner(&self, tuner_key: &str, token: i64) -> Result<bool, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_livetv::release_tuner(&mut connection, tuner_key, &self.owner, token)
            .await
            .map_err(|err| ServiceError::backend(format!("live tv ownership: {err}")))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ferrofin_db::Database;
    use ferrofin_db::cluster_leases::DEFAULT_TTL_MS;
    use ferrofin_db::cluster_livetv;
    use ferrofin_db::cluster_scan_requests;
    use ferrofin_db::dialect::{Sql, now_ms};

    use super::ClaimWorker;
    use crate::postgres_backend_tests::PostgresTest;

    /// The environment variable that turns this test binary into a pod.
    const POD_MODE: &str = "FERROFIN_HA_POD";

    /// The name the harness gives HA-06's test, for spawning a pod process.
    fn test_name() -> String {
        let module = module_path!();
        format!(
            "{}::ha_06_scan_is_claimed_once_and_reclaimed_after_a_crash",
            module.split_once("::").map_or(module, |(_, rest)| rest)
        )
    }

    /// Spawns this test binary as one pod process.
    fn spawn_pod(test: &PostgresTest, mode: &str, extra: &[(&str, String)]) -> std::process::Child {
        let mut command =
            std::process::Command::new(std::env::current_exe().expect("the test binary"));
        command
            .arg("--exact")
            .arg(test_name())
            .arg("--nocapture")
            .env(POD_MODE, mode)
            .env("FERROFIN_HA_URL", &test.url)
            .env("FERROFIN_HA_SCHEMA", &test.schema);
        for (key, value) in extra {
            command.env(key, value);
        }
        command.spawn().expect("spawn a pod process")
    }

    /// What a pod process does.
    async fn run_pod(mode: &str) {
        let url = std::env::var("FERROFIN_HA_URL").expect("pod url");
        let schema = std::env::var("FERROFIN_HA_SCHEMA").expect("pod schema");
        let db = Database::connect_postgres_in_schema(&url, &schema)
            .await
            .expect("pod database");
        match mode {
            // Pod A claims the queued scan, then parks until SIGKILLed.
            "hold" => {
                let worker = ClaimWorker::with_owner(db, "ha-06-a");
                let claim = worker
                    .claim_scan(DEFAULT_TTL_MS)
                    .await
                    .expect("claim")
                    .expect("the pod claims the queued scan");
                assert_eq!(claim.attempt, 1);
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
            other => panic!("unknown pod mode {other}"),
        }
    }

    /// `HA-06`: two queued scans coalesce to one active row, one pod claims it,
    /// a crash leaves it running, and after expiry the next pod re-claims it
    /// with a higher attempt and fence.
    #[tokio::test]
    async fn ha_06_scan_is_claimed_once_and_reclaimed_after_a_crash() {
        if let Ok(mode) = std::env::var(POD_MODE) {
            run_pod(&mode).await;
            return;
        }
        let Some(test) = PostgresTest::new().await else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let db = &test.db;
        let parent = ClaimWorker::with_owner(db.clone(), "ha-06-parent");

        // Two requests for the same work coalesce to one row.
        let queued = parent
            .enqueue_scan("library:ha", "library", Some("ha"), 1, Some("monitor"))
            .await
            .expect("enqueue")
            .expect("the first request is queued");
        assert!(
            parent
                .enqueue_scan("library:ha", "library", Some("ha"), 0, Some("api"))
                .await
                .expect("enqueue")
                .is_none(),
            "the second request coalesces onto the active row"
        );
        assert_eq!(
            cluster_scan_requests::active_count(&mut db.acquire().await.expect("acquire"))
                .await
                .expect("count"),
            1
        );

        // Pod A (a real process) claims it; the parent cannot claim it too.
        let mut pod = spawn_pod(&test, "hold", &[]);
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let mut connection = db.acquire().await.expect("acquire");
                let row = cluster_scan_requests::by_id(&mut connection, queued)
                    .await
                    .expect("read")
                    .expect("the row");
                drop(connection);
                if row.status == "running" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the pod claimed the scan");
        assert!(
            parent
                .claim_scan(DEFAULT_TTL_MS)
                .await
                .expect("claim")
                .is_none(),
            "a running row is not claimed twice"
        );

        // SIGKILL the owner, inject expiry, and the next attempt reclaims it.
        pod.kill().expect("kill the pod");
        pod.wait().expect("reap the pod");
        let mut connection = db.acquire_writer().await.expect("writer");
        connection
            .execute(&Sql::new(format!(
                r#"UPDATE "FerrofinScanRequests" SET "ExpiresAtMs" = {} - 1
                    WHERE "Id" = {queued}"#,
                now_ms(connection.dialect())
            )))
            .await
            .expect("expire");
        drop(connection);
        assert_eq!(parent.reset_expired_scans().await.expect("reset"), 1);
        let reclaimed = parent
            .claim_scan(DEFAULT_TTL_MS)
            .await
            .expect("claim")
            .expect("the crashed scan is reclaimed");
        assert_eq!(reclaimed.id, queued);
        assert_eq!(reclaimed.attempt, 2, "the second attempt");
        assert_eq!(reclaimed.fencing_token, 2, "the fence grew");
        assert!(
            parent
                .finish_scan(&reclaimed, "completed", Some(r#"{"items":0}"#))
                .await
                .expect("finish"),
            "the new owner finishes it"
        );
        test.cleanup().await;
    }

    /// `HA-07`: one owner per recording and one tuner per recording; an expired
    /// owner is taken over with a higher fence, and the zombie's heartbeat is
    /// refused.
    #[tokio::test]
    async fn ha_07_recording_and_tuner_ownership_is_exclusive_and_fails_over() {
        let Some(test) = PostgresTest::new().await else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let db = &test.db;
        let a = ClaimWorker::with_owner(db.clone(), "ha-07-a");
        let b = ClaimWorker::with_owner(db.clone(), "ha-07-b");

        // Both pods' timers fire for the same recording: one claim wins.
        let first = a
            .claim_recording("recording-1", Some("channel-1"), DEFAULT_TTL_MS)
            .await
            .expect("claim")
            .expect("pod A wins");
        assert!(
            b.claim_recording("recording-1", Some("channel-1"), DEFAULT_TTL_MS)
                .await
                .expect("claim")
                .is_none(),
            "pod B cannot own the same recording"
        );

        // The tuner is exclusive too, and one recording holds one tuner.
        let first_tuner = a
            .claim_tuner("tuner-1", "recording-1", DEFAULT_TTL_MS)
            .await
            .expect("claim")
            .expect("pod A takes the tuner");
        assert!(
            b.claim_tuner("tuner-1", "recording-2", DEFAULT_TTL_MS)
                .await
                .expect("claim")
                .is_none(),
            "the tuner is busy"
        );
        assert!(
            a.claim_tuner("tuner-2", "recording-1", DEFAULT_TTL_MS)
                .await
                .expect("claim")
                .is_none(),
            "the recording already holds a tuner"
        );

        // Pod A dies: its ownership expires and B takes over with a higher
        // fence; A's heartbeat is then refused.
        let mut connection = db.acquire_writer().await.expect("writer");
        let now = now_ms(connection.dialect());
        connection
            .execute(&Sql::new(format!(
                r#"UPDATE "FerrofinRecordingOwners" SET "ExpiresAtMs" = {now} - 1"#
            )))
            .await
            .expect("expire owners");
        connection
            .execute(&Sql::new(format!(
                r#"UPDATE "FerrofinTunerLeases" SET "ExpiresAtMs" = {now} - 1"#
            )))
            .await
            .expect("expire tuners");
        drop(connection);
        let second = b
            .claim_recording("recording-1", Some("channel-1"), DEFAULT_TTL_MS)
            .await
            .expect("claim")
            .expect("pod B takes over");
        assert!(second > first, "the takeover bumps the fence");
        let mut connection = db.acquire().await.expect("acquire");
        assert!(
            !cluster_livetv::heartbeat_recording(
                &mut connection,
                "recording-1",
                "ha-07-a",
                first,
                "recording",
                DEFAULT_TTL_MS,
            )
            .await
            .expect("heartbeat"),
            "the zombie cannot heartbeat"
        );
        drop(connection);
        assert!(
            b.claim_tuner("tuner-1", "recording-1", DEFAULT_TTL_MS)
                .await
                .expect("claim")
                .is_some(),
            "the survivor takes the tuner"
        );
        let mut connection = db.acquire().await.expect("acquire");
        assert!(
            !cluster_livetv::heartbeat_tuner(
                &mut connection,
                "tuner-1",
                "recording-1",
                "ha-07-a",
                first_tuner,
                DEFAULT_TTL_MS,
            )
            .await
            .expect("heartbeat"),
            "the zombie cannot heartbeat its tuner"
        );
        test.cleanup().await;
    }
}
