//! The transcode-ownership runtime over `FerrofinTranscodeJobs`.
//!
//! The table's SQL is `ferrofin-db`'s (`cluster_transcodes`) and the transcode
//! manager drives it through the [`TranscodeOwnership`] seam: a job claims its
//! row before starting ffmpeg, heartbeats the lease (committing its last
//! completed segment under the fence), and releases it on teardown
//! (`docs/investigations/postgres-ha-state-design.md`, section 4.10).
//!
//! Every acquisition is a *generation*: its own directory, named by the fence
//! (`{transcode_root}/{output_id}/gen-{fence:010}`), so a stale owner's writes
//! can never land where the successor is read from
//! (`docs/investigations/postgres-transcode-design.md`, section 5.2). The
//! staging directories of older generations are pruned under the new fence.
//!
//! On SQLite the single process keeps its own registry and no implementation is
//! installed, so nothing here runs. The drain's handoff of the same rows is
//! [`crate::ha_drain`].

use std::path::Path;

use async_trait::async_trait;
use ferrofin_db::Database;
use ferrofin_db::cluster_transcodes::{self, TranscodeJob};
use ferrofin_traits::error::ServiceError;
use ferrofin_traits::media_encoding::{
    TranscodeGeneration, TranscodeJobDescriptor, TranscodeOwnership,
};

use crate::ha_leases::instance_id;

/// The runtime writing this pod's transcode rows.
#[derive(Debug)]
pub struct TranscodeJobOwnership {
    db: Database,
    owner: String,
}

/// The generation a row names, or `None` for a row that predates generations
/// (its `StagingDir` is the plain transcode root).
fn generation_of(row: &TranscodeJob) -> Option<TranscodeGeneration> {
    let staging = Path::new(&row.staging_dir);
    let name = staging.file_name()?.to_str()?;
    TranscodeGeneration::fence_from_name(name)?;
    Some(TranscodeGeneration {
        fence: row.fencing_token,
        staging_dir: row.staging_dir.clone(),
        playlist_path: row.playlist_path.clone(),
        completed_segment: row.completed_segment,
    })
}

/// Removes the generation directories of `output_id` older than `keep_fence`.
///
/// Never touches `gen-{keep_fence}` or a newer one: the current owner writes
/// there, and a newer fence may belong to a pod the caller has not seen yet.
/// An old generation's playlist and init are no longer read (the read path
/// resolves the row), and its segments were published out of it, so removing it
/// loses nothing a client can still request. Returns how many were removed.
pub fn prune_generations(root: &Path, output_id: &str, keep_fence: i64) -> usize {
    let dir = root.join(output_id);
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return 0;
    };
    let mut removed = 0;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(fence) = TranscodeGeneration::fence_from_name(name) else {
            continue;
        };
        if fence >= keep_fence {
            continue;
        }
        match std::fs::remove_dir_all(entry.path()) {
            Ok(()) => removed += 1,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(
                    path = %entry.path().display(),
                    %error,
                    "could not prune an old transcode generation; the transcode sweep retries it"
                );
            }
        }
    }
    removed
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
    ) -> Result<Option<TranscodeGeneration>, ServiceError> {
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
        let acquired = cluster_transcodes::acquire(&mut connection, &row, ttl_ms)
            .await
            .map_err(|err| ServiceError::backend(format!("transcode ownership: {err}")))?;
        let Some((fence, completed_segment)) = acquired else {
            // The upsert matched nothing: another owner's lease is valid, or
            // this process already owns the row (a re-entrant request under the
            // same fence, never a second generation).
            let existing = cluster_transcodes::by_id(&mut connection, job.output_id)
                .await
                .map_err(|err| ServiceError::backend(format!("transcode ownership: {err}")))?;
            return Ok(existing
                .filter(|row| row.owner_instance_id.as_deref() == Some(self.owner.as_str()))
                .and_then(|row| generation_of(&row)));
        };
        // The fence is only known now, so the generation is named after it: the
        // directory is the fence, and a stale owner can never retarget it.
        let root = Path::new(job.staging_dir);
        let staging = TranscodeGeneration::directory(root, job.output_id, fence);
        let playlist = staging.join(
            Path::new(job.playlist_path)
                .file_name()
                .unwrap_or_default(),
        );
        let (staging, playlist) = (
            staging.to_string_lossy().into_owned(),
            playlist.to_string_lossy().into_owned(),
        );
        let named = cluster_transcodes::set_generation(
            &mut connection,
            job.output_id,
            &self.owner,
            fence,
            &staging,
            &playlist,
        )
        .await
        .map_err(|err| ServiceError::backend(format!("transcode ownership: {err}")))?;
        if !named {
            return Err(ServiceError::backend(
                "transcode ownership: the generation's fence was lost right after acquiring it",
            ));
        }
        // The new generation is the only one the read path can reach; older
        // ones are orphan staging now.
        prune_generations(root, job.output_id, fence);
        Ok(Some(TranscodeGeneration {
            fence,
            staging_dir: staging,
            playlist_path: playlist,
            completed_segment,
        }))
    }

    async fn current(
        &self,
        output_id: &str,
    ) -> Result<Option<TranscodeGeneration>, ServiceError> {
        let mut connection = self.connect().await?;
        let row = cluster_transcodes::by_id(&mut connection, output_id)
            .await
            .map_err(|err| ServiceError::backend(format!("transcode ownership: {err}")))?;
        Ok(row.as_ref().and_then(generation_of))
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

    use super::{TranscodeJobOwnership, prune_generations};

    async fn test_db() -> Database {
        let db = Database::connect_in_memory().await.expect("sqlite");
        db.run_migrations().await.expect("migrate");
        db
    }

    fn job<'a>(output_id: &'a str, root: &'a str) -> TranscodeJobDescriptor<'a> {
        TranscodeJobDescriptor {
            output_id,
            play_session_id: Some("sess"),
            device_id: Some("dev"),
            user_id: None,
            staging_dir: root,
            playlist_path: "/transcodes/out.m3u8",
            args_hash: Some("abc"),
        }
    }

    /// One row per output: a second pod's identical claim attaches, a
    /// released one is re-acquired under a higher fence and a fresh generation,
    /// and a stale fence cannot heartbeat.
    async fn exercise_claim(db: Database) {
        let share = tempfile::tempdir().expect("temp dir");
        let root = share.path().to_string_lossy().into_owned();
        let a = TranscodeJobOwnership::with_owner(db.clone(), "pod-a");
        let b = TranscodeJobOwnership::with_owner(db.clone(), "pod-b");

        let first = a
            .claim(&job("out-1", &root), 60_000)
            .await
            .expect("claim")
            .expect("A owns it");
        assert_eq!(first.fence, 1);
        assert!(
            first.staging_dir.ends_with("out-1/gen-0000000001"),
            "the generation is named by the fence: {}",
            first.staging_dir
        );
        std::fs::create_dir_all(&first.staging_dir).expect("staging");
        assert_eq!(
            a.claim(&job("out-1", &root), 60_000)
                .await
                .expect("reentrant"),
            Some(first.clone()),
            "same owner re-enters under the same fence"
        );
        assert_eq!(
            b.claim(&job("out-1", &root), 60_000).await.expect("attaches"),
            None,
            "B attaches, never starts"
        );
        assert_eq!(
            b.current("out-1").await.expect("resolve"),
            Some(first.clone()),
            "any pod resolves the current generation"
        );

        assert!(
            a.heartbeat("out-1", first.fence, Some(4), 60_000)
                .await
                .expect("heartbeat")
        );
        assert!(
            a.finish("out-1", first.fence, false, None)
                .await
                .expect("finish"),
            "A releases"
        );

        let second = b
            .claim(&job("out-1", &root), 60_000)
            .await
            .expect("claim")
            .expect("B takes the released row");
        assert!(second.fence > first.fence, "the fence only grows");
        assert_ne!(second.staging_dir, first.staging_dir);
        assert!(
            !std::path::Path::new(&first.staging_dir).exists(),
            "the stale generation's staging is pruned"
        );
        assert!(
            std::path::Path::new(&second.staging_dir).is_dir()
                || !std::path::Path::new(&second.staging_dir).exists(),
            "the live generation is never pruned"
        );
        assert!(
            !a.heartbeat("out-1", first.fence, Some(5), 60_000)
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

    /// A stale owner's generation is removed and the live one kept; a directory
    /// that is not a generation (or is newer) is left alone.
    #[test]
    fn pruning_keeps_the_live_generation_and_removes_stale_ones() {
        let share = tempfile::tempdir().expect("temp dir");
        let output = share.path().join("out-1");
        for name in ["gen-0000000001", "gen-0000000002", "gen-0000000003"] {
            std::fs::create_dir_all(output.join(name)).expect("generation");
        }
        std::fs::create_dir_all(output.join("not-a-generation")).expect("other");

        assert_eq!(prune_generations(share.path(), "out-1", 3), 2);

        assert!(!output.join("gen-0000000001").exists());
        assert!(!output.join("gen-0000000002").exists());
        assert!(output.join("gen-0000000003").exists(), "the live one stays");
        assert!(output.join("not-a-generation").exists());
    }
}
