//! The transcode-ownership runtime over `FerrofinTranscodeJobs`.
//!
//! The table's SQL is `ferrofin-db`'s (`cluster_transcodes`) and the transcode
//! manager drives it through the [`TranscodeOwnership`] seam: a job claims its
//! row before starting ffmpeg, heartbeats the lease (committing its last
//! completed segment under the fence), and releases it on teardown
//! (`docs/investigations/postgres-ha-state-design.md`, section 4.10).
//!
//! On SQLite the single process keeps its own registry and no implementation is
//! installed, so nothing here runs. The drain's handoff of the same rows is
//! [`crate::ha_drain`].

use async_trait::async_trait;
use ferrofin_db::Database;
use ferrofin_db::cluster_transcodes::{self, TranscodeJob};
use ferrofin_traits::error::ServiceError;
use ferrofin_traits::media_encoding::{TranscodeJobDescriptor, TranscodeOwnership};

use crate::ha_leases::instance_id;

/// The runtime writing this pod's transcode rows.
#[derive(Debug)]
pub struct TranscodeJobOwnership {
    db: Database,
    owner: String,
}

impl TranscodeJobOwnership {
    /// The ownership runtime for this pod.
    #[must_use]
    pub fn new(db: Database) -> Self {
        Self {
            db,
            owner: instance_id(),
        }
    }

    /// A runtime with an explicit owner id (two pods in one process, in tests).
    #[must_use]
    pub fn with_owner(db: Database, owner: &str) -> Self {
        Self {
            db,
            owner: owner.to_owned(),
        }
    }

    async fn connect(&self) -> Result<ferrofin_db::executor::DbConnection, ServiceError> {
        self.db
            .acquire_writer()
            .await
            .map_err(|err| ServiceError::backend(format!("transcode ownership: {err}")))
    }
}

#[async_trait]
impl TranscodeOwnership for TranscodeJobOwnership {
    fn owner(&self) -> &str {
        &self.owner
    }

    async fn claim(
        &self,
        job: &TranscodeJobDescriptor<'_>,
        ttl_ms: i64,
    ) -> Result<Option<i64>, ServiceError> {
        let mut connection = self.connect().await?;
        let row = TranscodeJob {
            output_id: job.output_id.to_owned(),
            play_session_id: job.play_session_id.map(ToOwned::to_owned),
            device_id: job.device_id.map(ToOwned::to_owned),
            user_id: job.user_id.map(ToOwned::to_owned),
            owner_instance_id: Some(self.owner.clone()),
            staging_dir: job.staging_dir.to_owned(),
            playlist_path: job.playlist_path.to_owned(),
            args_hash: job.args_hash.map(ToOwned::to_owned),
            ..TranscodeJob::default()
        };
        let token = cluster_transcodes::acquire(&mut connection, &row, ttl_ms)
            .await
            .map_err(|err| ServiceError::backend(format!("transcode ownership: {err}")))?;
        if token.is_some() {
            return Ok(token);
        }
        // The upsert matched nothing: another owner's lease is valid, or this
        // process already owns the row (a re-entrant request under the same
        // fence, never a second generation).
        let existing = cluster_transcodes::by_id(&mut connection, job.output_id)
            .await
            .map_err(|err| ServiceError::backend(format!("transcode ownership: {err}")))?;
        Ok(existing
            .filter(|row| row.owner_instance_id.as_deref() == Some(self.owner.as_str()))
            .map(|row| row.fencing_token))
    }

    async fn heartbeat(
        &self,
        output_id: &str,
        token: i64,
        completed_segment: Option<i64>,
        ttl_ms: i64,
    ) -> Result<bool, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_transcodes::heartbeat(
            &mut connection,
            output_id,
            &self.owner,
            token,
            completed_segment,
            ttl_ms,
        )
        .await
        .map_err(|err| ServiceError::backend(format!("transcode heartbeat: {err}")))
    }

    async fn finish(
        &self,
        output_id: &str,
        token: i64,
        failed: bool,
        error: Option<&str>,
    ) -> Result<bool, ServiceError> {
        let mut connection = self.connect().await?;
        let state = if failed { "failed" } else { "finished" };
        let finished = cluster_transcodes::finish(
            &mut connection,
            output_id,
            &self.owner,
            token,
            state,
            error,
        )
        .await
        .map_err(|err| ServiceError::backend(format!("transcode finish: {err}")))?;
        if !finished {
            return Ok(false);
        }
        // Only a committed terminal state is released: a lost fence is not
        // ours to clear.
        cluster_transcodes::release(&mut connection, output_id, &self.owner, token)
            .await
            .map_err(|err| ServiceError::backend(format!("transcode release: {err}")))
    }
}

#[cfg(test)]
mod tests {
    use ferrofin_db::Database;
    use ferrofin_db::cluster_transcodes;
    use ferrofin_traits::media_encoding::{TranscodeJobDescriptor, TranscodeOwnership};

    use super::TranscodeJobOwnership;

    async fn test_db() -> Database {
        let db = Database::connect_in_memory().await.expect("sqlite");
        db.run_migrations().await.expect("migrate");
        db
    }

    fn job(output_id: &str) -> TranscodeJobDescriptor<'_> {
        TranscodeJobDescriptor {
            output_id,
            play_session_id: Some("sess"),
            device_id: Some("dev"),
            user_id: None,
            staging_dir: "/transcodes",
            playlist_path: "/transcodes/out.m3u8",
            args_hash: Some("abc"),
        }
    }

    /// One row per output: a second pod's identical claim attaches, a
    /// released one is re-acquirable under a higher fence, and a stale fence
    /// cannot heartbeat.
    async fn exercise_claim(db: Database) {
        let a = TranscodeJobOwnership::with_owner(db.clone(), "pod-a");
        let b = TranscodeJobOwnership::with_owner(db.clone(), "pod-b");

        let token = a
            .claim(&job("out-1"), 60_000)
            .await
            .expect("claim")
            .expect("A owns it");
        assert_eq!(
            a.claim(&job("out-1"), 60_000).await.expect("reentrant"),
            Some(token),
            "same owner re-enters under the same fence"
        );
        assert_eq!(
            b.claim(&job("out-1"), 60_000).await.expect("attaches"),
            None,
            "B attaches, never starts"
        );

        assert!(
            a.heartbeat("out-1", token, Some(4), 60_000)
                .await
                .expect("heartbeat")
        );
        assert!(
            a.finish("out-1", token, false, None).await.expect("finish"),
            "A releases"
        );

        let second = b
            .claim(&job("out-1"), 60_000)
            .await
            .expect("claim")
            .expect("B takes the released row");
        assert!(second > token, "the fence only grows");
        assert!(
            !a.heartbeat("out-1", token, Some(5), 60_000)
                .await
                .expect("stale heartbeat"),
            "A's fence is gone"
        );

        let mut connection = db.acquire_writer().await.expect("writer");
        let row = cluster_transcodes::by_id(&mut connection, "out-1")
            .await
            .expect("read")
            .expect("row");
        assert_eq!(row.owner_instance_id.as_deref(), Some("pod-b"));
        assert_eq!(row.completed_segment, 4, "the cursor survives the handover");
    }

    #[tokio::test]
    async fn claim_attaches_reacquires_and_fences() {
        exercise_claim(test_db().await).await;
    }

    /// The same statements against a real PostgreSQL server, whose `ON
    /// CONFLICT ... WHERE` and `RETURNING` decide the fence there.
    #[tokio::test]
    async fn claim_attaches_reacquires_and_fences_on_postgres() {
        let Some(test) = crate::postgres_backend_tests::PostgresTest::new().await else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        exercise_claim(test.db.clone()).await;
        test.cleanup().await;
    }
}
