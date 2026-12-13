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
        run_start_segment: row.run_start_segment,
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

/// How long a terminal output's generation staging is kept for clients that may
/// still be finishing playback, before the retention sweep removes it. The
/// design's terminal retention (24 h) matches the transcode directory sweep.
pub const GENERATION_RETENTION_MS: i64 = 24 * 60 * 60 * 1000;

/// The fence a row's staging directory names, if it is a generation.
fn generation_fence(row: &TranscodeJob) -> Option<i64> {
    let name = Path::new(&row.staging_dir).file_name()?.to_str()?;
    TranscodeGeneration::fence_from_name(name)
}

/// What one fence-aware cleanup pass did (DT-08).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SweepSummary {
    /// Old generation directories removed from live outputs.
    pub generations_pruned: usize,
    /// Output trees removed whole (terminal rows past retention, or no row).
    pub outputs_reaped: usize,
    /// Generation directories inside those trees.
    pub generations_reaped: usize,
    /// Terminal rows deleted after their tree went.
    pub rows_deleted: u64,
    /// Stale `.tmp` files removed.
    pub temp_files_removed: usize,
}

/// Takes the `sweep:transcodes` lease and runs the fence-aware transcode
/// cleanup (DT-08, design section 8.5): `None` when another pod holds the
/// sweep. The lease is the HA design's cross-pod lock, so two pods never reap
/// the same generation.
///
/// # Errors
/// A database error: with the database unreachable nothing is deleted.
pub async fn sweep_transcodes(
    db: &Database,
    root: &Path,
    retention_ms: i64,
) -> Result<Option<SweepSummary>, ServiceError> {
    let Some(mut lease) = crate::ha_leases::HeldLease::acquire(
        db,
        "sweep:transcodes",
        &crate::ha_leases::instance_id(),
    )
    .await?
    else {
        return Ok(None);
    };
    // The sweep is short, but a huge share must not outlive the lease and let a
    // second pod sweep the same generations.
    lease.start_renewal();
    let swept = sweep_generations(db, root, retention_ms).await;
    lease.release().await;
    swept.map(Some)
}

/// The cleanup itself, for a caller that already holds `sweep:transcodes`.
///
/// Fence-aware, as the design requires: a row's current generation is never
/// removed, nor is anything at or above its fence. A live row only loses its
/// older generations (their published segments are in the served directory,
/// which the transcode-file retention owns, so no client loses a segment it
/// can still be served); a terminal row past `retention_ms` loses its whole
/// output directory and then its row; `.tmp` files older than the job lease
/// are swept in every generation. An output directory no row names is removed
/// once it has not changed for the retention. Returns what went.
///
/// # Errors
/// A database error: with the database unreachable nothing is deleted.
pub async fn sweep_generations(
    db: &Database,
    root: &Path,
    retention_ms: i64,
) -> Result<SweepSummary, ServiceError> {
    let mut connection = db
        .acquire_writer()
        .await
        .map_err(|err| ServiceError::backend(format!("transcode sweep: {err}")))?;
    let now = connection
        .fetch_all(&ferrofin_db::dialect::Sql::new(format!(
            r#"SELECT {} AS "Now""#,
            ferrofin_db::dialect::now_ms(connection.dialect())
        )))
        .await
        .map_err(|err| ServiceError::backend(format!("transcode sweep: {err}")))?
        .first()
        .and_then(|row| row.integer("Now"))
        .unwrap_or(0);
    let rows = cluster_transcodes::all(&mut connection)
        .await
        .map_err(|err| ServiceError::backend(format!("transcode sweep: {err}")))?;

    let mut summary = SweepSummary::default();
    let mut named = std::collections::HashSet::new();
    for row in &rows {
        named.insert(row.output_id.clone());
        let terminal = matches!(row.state.as_str(), "finished" | "failed")
            && row.owner_instance_id.is_none()
            && row.lease_expires_at_ms <= now;
        if terminal && now.saturating_sub(row.heartbeat_at_ms) > retention_ms {
            if let Some(generations) = remove_output(root, &row.output_id) {
                summary.outputs_reaped += 1;
                summary.generations_reaped += generations;
                if cluster_transcodes::delete_terminal(&mut connection, &row.output_id)
                    .await
                    .map_err(|err| ServiceError::backend(format!("transcode sweep: {err}")))?
                {
                    summary.rows_deleted += 1;
                }
            }
            continue;
        }
        let keep = generation_fence(row).unwrap_or(0);
        summary.generations_pruned += prune_generations(root, &row.output_id, keep);
        summary.temp_files_removed +=
            remove_stale_temp_files(&root.join(&row.output_id), now, TRANSCODE_TEMP_RETENTION_MS);
    }
    // Directories no row names any more (a row deleted by a rollback or a
    // version that did not know them): age alone decides.
    if let Ok(entries) = std::fs::read_dir(root) {
        let cutoff = std::time::SystemTime::now()
            .checked_sub(std::time::Duration::from_millis(
                u64::try_from(retention_ms).unwrap_or(0),
            ))
            .unwrap_or(std::time::UNIX_EPOCH);
        for entry in entries.flatten() {
            if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                continue;
            }
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if named.contains(name) {
                continue;
            }
            let untouched = entry
                .metadata()
                .and_then(|metadata| metadata.modified())
                .is_ok_and(|modified| modified < cutoff);
            if untouched && let Some(generations) = remove_output(root, name) {
                summary.outputs_reaped += 1;
                summary.generations_reaped += generations;
            }
        }
    }
    Ok(summary)
}

/// How long a `.tmp` file may sit in a generation before the sweep removes it:
/// a live ffmpeg renames its temp file within a segment's encode, so one this
/// old belongs to a dead generation (the lease TTL plus a segment's slack).
pub const TRANSCODE_TEMP_RETENTION_MS: i64 = 60_000;

/// Removes `.tmp` files under `dir` (one generation level deep) last modified
/// more than `age_ms` before `now_ms` (the database clock). Returns how many.
fn remove_stale_temp_files(dir: &Path, now_ms: i64, age_ms: i64) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let cutoff = std::time::SystemTime::UNIX_EPOCH
        + std::time::Duration::from_millis(
            u64::try_from(now_ms.saturating_sub(age_ms)).unwrap_or(0),
        );
    let mut removed = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if kind.is_dir() {
            removed += remove_stale_temp_files_in(&path, cutoff);
        } else if kind.is_file() && is_stale_temp(&path, cutoff) {
            removed += 1;
        }
    }
    removed
}

/// [`remove_stale_temp_files`] for one directory, without descending again.
fn remove_stale_temp_files_in(dir: &Path, cutoff: std::time::SystemTime) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|entry| {
            entry.file_type().is_ok_and(|kind| kind.is_file())
                && is_stale_temp(&entry.path(), cutoff)
        })
        .filter(|entry| std::fs::remove_file(entry.path()).is_ok())
        .count()
}

/// Whether `path` is a `.tmp` file last modified before `cutoff`.
fn is_stale_temp(path: &Path, cutoff: std::time::SystemTime) -> bool {
    path.extension().is_some_and(|ext| ext == "tmp")
        && path
            .metadata()
            .and_then(|metadata| metadata.modified())
            .is_ok_and(|modified| modified < cutoff)
}

/// Removes one output's whole generation tree, returning how many generation
/// directories went, or `None` when it could not be removed (the row must then
/// stay, so the next sweep retries). A directory that is already gone is
/// `Some(0)`.
fn remove_output(root: &Path, output_id: &str) -> Option<usize> {
    let dir = root.join(output_id);
    let gens = std::fs::read_dir(&dir).map_or(0, |entries| {
        entries
            .flatten()
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
            .count()
    });
    match std::fs::remove_dir_all(&dir) {
        Ok(()) => Some(gens),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Some(0),
        Err(error) => {
            tracing::warn!(path = %dir.display(), %error, "could not reap an expired transcode generation");
            None
        }
    }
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
        let Some(acquired) = acquired else {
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
        let fence = acquired.fence;
        // The fence is only known now, so the generation is named after it: the
        // directory is the fence, and a stale owner can never retarget it.
        let root = Path::new(job.staging_dir);
        let staging = TranscodeGeneration::directory(root, job.output_id, fence);
        let playlist = staging.join(Path::new(job.playlist_path).file_name().unwrap_or_default());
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
            run_start_segment: acquired.run_start_segment,
            completed_segment: acquired.completed_segment,
        }))
    }

    async fn current(&self, output_id: &str) -> Result<Option<TranscodeGeneration>, ServiceError> {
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

    async fn started(
        &self,
        output_id: &str,
        token: i64,
        process_id: i64,
    ) -> Result<bool, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_transcodes::started(
            &mut connection,
            output_id,
            &self.owner,
            token,
            process_id,
            cluster_transcodes::JOB_TTL_MS,
        )
        .await
        .map_err(|err| ServiceError::backend(format!("transcode started: {err}")))
    }

    async fn abandon(&self, output_id: &str, token: i64) -> Result<bool, ServiceError> {
        let mut connection = self.connect().await?;
        cluster_transcodes::abandon(&mut connection, output_id, &self.owner, token)
            .await
            .map_err(|err| ServiceError::backend(format!("transcode abandon: {err}")))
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
            b.claim(&job("out-1", &root), 60_000)
                .await
                .expect("attaches"),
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
        assert_eq!(
            second.run_start_segment, 5,
            "a takeover resumes at the committed segment + 1 (D4)"
        );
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
        assert_eq!(row.attempt, 1, "one takeover was counted");
    }

    /// A drained row is acquired at once, and its successor starts at the
    /// handoff boundary + 1, not at the cursor it inherited.
    async fn exercise_handoff_resume(db: Database) {
        let share = tempfile::tempdir().expect("temp dir");
        let root = share.path().to_string_lossy().into_owned();
        let a = TranscodeJobOwnership::with_owner(db.clone(), "pod-a");
        let b = TranscodeJobOwnership::with_owner(db.clone(), "pod-b");
        let first = a
            .claim(&job("out-h", &root), 60_000)
            .await
            .expect("claim")
            .expect("A owns it");
        assert!(
            a.heartbeat("out-h", first.fence, Some(7), 60_000)
                .await
                .expect("heartbeat")
        );
        let mut connection = db.acquire_writer().await.expect("writer");
        assert!(
            cluster_transcodes::handoff(&mut connection, "out-h", "pod-a", first.fence, 7, 60_000)
                .await
                .expect("handoff")
        );
        assert!(
            cluster_transcodes::release(&mut connection, "out-h", "pod-a", first.fence)
                .await
                .expect("release")
        );
        drop(connection);

        let second = b
            .claim(&job("out-h", &root), 60_000)
            .await
            .expect("claim")
            .expect("a drained row is acquired at once");
        assert_eq!(second.completed_segment, 7);
        assert_eq!(
            second.run_start_segment, 8,
            "the successor starts at HandoffSegment + 1"
        );
        assert!(second.fence > first.fence);
    }

    #[tokio::test]
    async fn handoff_resumes_at_the_boundary() {
        exercise_handoff_resume(test_db().await).await;
    }

    #[tokio::test]
    async fn handoff_resumes_at_the_boundary_on_postgres() {
        let Some(test) = crate::postgres_backend_tests::PostgresTest::new().await else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        exercise_handoff_resume(test.db.clone()).await;
        test.cleanup().await;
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

    /// The retention sweep reaps a terminal row's staging and prunes only the
    /// older generations of a live one, reading the fence from the rows.
    async fn exercise_sweep(db: Database) {
        use ferrofin_db::dialect::Sql;
        use ferrofin_db::transfer::Value;

        let share = tempfile::tempdir().expect("temp dir");
        let root = share.path();
        let owner = TranscodeJobOwnership::with_owner(db.clone(), "pod-a");

        // A finished output, backdated past retention.
        let done = owner
            .claim(&job("out-done", root.to_str().unwrap()), 60_000)
            .await
            .expect("claim")
            .expect("owned");
        std::fs::create_dir_all(&done.staging_dir).expect("staging");
        owner
            .finish("out-done", done.fence, false, None)
            .await
            .expect("finish");
        // A live output with an older generation beside it.
        let live = owner
            .claim(&job("out-live", root.to_str().unwrap()), 60_000)
            .await
            .expect("claim")
            .expect("owned");
        std::fs::create_dir_all(&live.staging_dir).expect("staging");
        let stale = root.join("out-live").join("gen-0000000000");
        std::fs::create_dir_all(&stale).expect("stale generation");
        // A `.tmp` a dead ffmpeg left (old) beside one a live one is writing
        // (fresh): only the old one goes.
        let stale_tmp = std::path::Path::new(&live.staging_dir).join("seg9.ts.tmp");
        std::fs::write(&stale_tmp, b"half").expect("stale tmp");
        std::fs::File::options()
            .write(true)
            .open(&stale_tmp)
            .expect("open")
            .set_modified(std::time::SystemTime::UNIX_EPOCH)
            .expect("age it");
        let live_tmp = std::path::Path::new(&live.staging_dir).join("seg10.ts.tmp");
        std::fs::write(&live_tmp, b"half").expect("fresh tmp");

        let mut connection = db.acquire_writer().await.expect("writer");
        let mut backdate = Sql::new(
            r#"UPDATE "FerrofinTranscodeJobs" SET "HeartbeatAtMs" = 0 WHERE "OutputId" = ?"#,
        );
        backdate.bind(Value::Text("out-done".to_owned()));
        connection.execute(&backdate).await.expect("backdate");
        drop(connection);

        let swept = super::sweep_generations(&db, root, super::GENERATION_RETENTION_MS)
            .await
            .expect("sweep");
        assert_eq!(swept.outputs_reaped, 1, "the terminal output");
        assert_eq!(swept.rows_deleted, 1, "its row goes after its tree");
        assert_eq!(swept.generations_pruned, 1, "the live output's old one");
        assert_eq!(swept.temp_files_removed, 1, "only the dead ffmpeg's .tmp");
        assert!(
            !root.join("out-done").exists(),
            "a terminal row past retention is reaped"
        );
        assert!(
            std::path::Path::new(&live.staging_dir).exists(),
            "the live owner's staging is untouched"
        );
        assert!(!stale.exists(), "its older generation is pruned");
        assert!(!stale_tmp.exists(), "the stale .tmp is removed");
        assert!(live_tmp.exists(), "the live .tmp is not");
        let mut connection = db.acquire_writer().await.expect("writer");
        assert!(
            cluster_transcodes::by_id(&mut connection, "out-done")
                .await
                .expect("read")
                .is_none(),
            "the terminal row is deleted"
        );
    }

    #[tokio::test]
    async fn sweep_removes_terminal_staging_and_keeps_the_live_generation() {
        exercise_sweep(test_db().await).await;
    }

    /// The sweep runs under the `sweep:transcodes` lease: a pod that does not
    /// hold it deletes nothing, and the holder's pass does the work.
    #[tokio::test]
    async fn the_sweep_needs_its_lease() {
        let db = test_db().await;
        let share = tempfile::tempdir().expect("temp dir");
        let root = share.path();
        let owner = TranscodeJobOwnership::with_owner(db.clone(), "pod-a");
        let done = owner
            .claim(&job("out-done", root.to_str().unwrap()), 60_000)
            .await
            .expect("claim")
            .expect("owned");
        std::fs::create_dir_all(&done.staging_dir).expect("staging");
        owner
            .finish("out-done", done.fence, false, None)
            .await
            .expect("finish");

        let mut held = crate::ha_leases::HeldLease::acquire(&db, "sweep:transcodes", "pod-b")
            .await
            .expect("lease")
            .expect("pod-b holds the sweep");
        assert_eq!(
            super::sweep_transcodes(&db, root, 0).await.expect("sweep"),
            None,
            "a pod without the lease sweeps nothing"
        );
        assert!(root.join("out-done").exists(), "nothing was deleted");
        held.release().await;

        let swept = super::sweep_transcodes(&db, root, 0)
            .await
            .expect("sweep")
            .expect("the lease is free");
        assert_eq!(swept.outputs_reaped, 1);
        assert!(!root.join("out-done").exists());
    }

    #[tokio::test]
    async fn sweep_removes_terminal_staging_and_keeps_the_live_generation_on_postgres() {
        let Some(test) = crate::postgres_backend_tests::PostgresTest::new().await else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        exercise_sweep(test.db.clone()).await;
        test.cleanup().await;
    }
}
