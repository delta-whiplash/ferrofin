//! [`FerrofinPlaybackMetrics`] — the concrete [`PlaybackMetrics`].
//!
//! Writes one `FerrofinPlaybackSessions` row per PlaybackInfo decision and updates it
//! on playstate start/stop. The point is ranking `TranscodeReasons` by
//! frequency and cost to find transcodes that
//! a better profile decision would have avoided. The rows expire with the
//! activity log: the Optimize Database task deletes those older than
//! `ActivityLogRetentionDays` (`playback_sessions_repository::prune`).
//!
//! Storage failures are logged and swallowed — metrics must never break
//! playback (the trait contract).
//!
//! # Why the writes are queued
//!
//! Every trait method used to `await` its own statement on the single writer
//! connection, inside the request that produced it. Each one is its own
//! transaction, so each appends a commit frame to the WAL; the WAL then hits
//! its autocheckpoint threshold, and the checkpoint blocks the writer while it
//! folds pages back into the database — with a client waiting on the other end.
//! Measured on the bench fixture over an NVMe-backed data directory,
//! `POST /Items/{id}/PlaybackInfo` at its calibrated 1,278 req/s: p50 0.6 ms but
//! **p95 1,063 ms / p99 1,267 ms**, against p95 0.5 ms / p99 0.8 ms for the
//! `GET` form, which takes no decision and therefore writes nothing. The same
//! fixture on tmpfs shows p95 0.9 ms — the stall is invisible there, which is
//! why it only ever surfaced in the containerised benchmark.
//!
//! So the recorder hands each event to a bounded queue and returns. One
//! background task drains the queue and applies a whole batch in a single
//! transaction: one commit for up to `BATCH` events instead of one per event,
//! and no checkpoint ever lands on a request. Events go through one queue in
//! submission order, so a start/stop update can never overtake the insert that
//! creates its row. A full queue drops the event with a warning rather than
//! blocking playback, which is the trait's standing contract.
//!
//! The checkpoint has since left the writer for a connection of its own
//! (`ferrofin_db`'s WAL checkpoint task), so no write waits for its syncs any
//! more. The queue still keeps these writes off the request path, one commit
//! per batch.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use tracing::warn;

use ferrofin_db::Database;
use ferrofin_db::dialect::Sql;
use ferrofin_db::executor::ExecError;
use ferrofin_db::store::{datetime_to_db, guid_to_db};
use ferrofin_db::transfer::Value;
use ferrofin_traits::error::ServiceError;
use ferrofin_traits::metrics::{PlaybackDecision, PlaybackMetrics};

/// Default depth of the pending-write queue, in events.
///
/// Roughly a second of the benchmark's peak PlaybackInfo rate, so a burst is
/// absorbed rather than dropped, while the memory it can pin stays trivial.
/// Overridable per deployment — see `Config::playback_metrics_queue`.
pub const DEFAULT_QUEUE_DEPTH: usize = 1024;

/// How many queued events one transaction applies.
///
/// The drain takes whatever is waiting up to this many; the batch is what turns
/// N commit frames into one, so it only needs to be large enough that a burst
/// collapses. Beyond a few hundred the marginal WAL saving is nil.
const BATCH: usize = 256;

/// One queued write, stamped at submission so a slow drain never back-dates the
/// row to when it happened to reach the database.
enum Event {
    /// A PlaybackInfo decision — the row-creating `INSERT`.
    Decided(Box<PlaybackDecision>, DateTime<Utc>),
    /// Playback began for a play session.
    Started(String, DateTime<Utc>),
    /// Playback stopped for a play session, at an optional position.
    Stopped(String, DateTime<Utc>, Option<i64>),
}

/// The concrete playback-metrics recorder.
#[derive(Clone)]
pub struct FerrofinPlaybackMetrics {
    tx: mpsc::Sender<Event>,
}

impl std::fmt::Debug for FerrofinPlaybackMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FerrofinPlaybackMetrics")
            .finish_non_exhaustive()
    }
}

impl FerrofinPlaybackMetrics {
    /// Creates the recorder over the given database, with the default queue
    /// depth ([`DEFAULT_QUEUE_DEPTH`]).
    ///
    /// Spawns the drain task, so it must be called from within a Tokio runtime.
    #[must_use]
    pub fn new(db: Database) -> Self {
        Self::with_queue_depth(db, DEFAULT_QUEUE_DEPTH)
    }

    /// [`Self::new`] with an explicit queue depth; `0` falls back to the
    /// default (an `mpsc` channel of capacity 0 panics, and "unset" is how
    /// every other numeric knob spells zero).
    ///
    /// Spawns the drain task, so it must be called from within a Tokio runtime.
    #[must_use]
    pub fn with_queue_depth(db: Database, depth: usize) -> Self {
        let (tx, rx) = mpsc::channel(if depth == 0 {
            DEFAULT_QUEUE_DEPTH
        } else {
            depth
        });
        tokio::spawn(drain(db, rx));
        Self { tx }
    }

    /// Queues `event`, dropping it (with a warning) when the queue is full.
    ///
    /// Never blocks and never fails: the caller is on a playback path and the
    /// trait contract is that metrics must not break it.
    fn enqueue(&self, event: Event) {
        if self.tx.try_send(event).is_err() {
            warn!("playback-metrics queue full or closed; dropping one event");
        }
    }
}

/// Applies queued events to the database, batching whatever is waiting into one
/// transaction. Ends when every recorder handle has been dropped.
async fn drain(db: Database, mut rx: mpsc::Receiver<Event>) {
    let mut batch: Vec<Event> = Vec::with_capacity(BATCH);
    while rx.recv_many(&mut batch, BATCH).await > 0 {
        if let Err(err) = apply(&db, &batch).await {
            warn!(%err, count = batch.len(), "failed to record playback metrics");
        }
        batch.clear();
    }
}

/// Binds one optional text column: a value, or a NULL carrying the
/// PostgreSQL `text` type it must take.
fn bind_opt_text(sql: &mut Sql, value: Option<&String>) {
    match value {
        Some(value) => sql.bind(Value::Text(value.clone())),
        None => sql.bind_typed(Value::Null, "text"),
    };
}

/// Runs `batch` in submission order inside a single transaction.
async fn apply(db: &Database, batch: &[Event]) -> Result<(), ExecError> {
    let mut tx = db.begin().await?;
    for event in batch {
        match event {
            Event::Decided(decision, at) => {
                let mut sql = Sql::new(
                    r#"INSERT INTO "FerrofinPlaybackSessions"
                       ("PlaySessionId", "ItemId", "UserId", "Client", "DeviceId",
                        "PlayMethod", "TranscodeReasons", "Container", "VideoCodec",
                        "AudioCodec", "TargetContainer", "TargetVideoCodec",
                        "TargetAudioCodec", "DecidedAt")
                       VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
                       ON CONFLICT("PlaySessionId") DO NOTHING"#,
                );
                sql.bind(Value::Text(decision.play_session_id.clone()));
                sql.bind(Value::Text(guid_to_db(decision.item_id)));
                sql.bind(Value::Text(guid_to_db(decision.user_id)));
                bind_opt_text(&mut sql, decision.client.as_ref());
                bind_opt_text(&mut sql, decision.device_id.as_ref());
                sql.bind(Value::Text(decision.play_method.clone()));
                sql.bind(Value::Text(decision.transcode_reasons.clone()));
                bind_opt_text(&mut sql, decision.container.as_ref());
                bind_opt_text(&mut sql, decision.video_codec.as_ref());
                bind_opt_text(&mut sql, decision.audio_codec.as_ref());
                bind_opt_text(&mut sql, decision.target_container.as_ref());
                bind_opt_text(&mut sql, decision.target_video_codec.as_ref());
                bind_opt_text(&mut sql, decision.target_audio_codec.as_ref());
                sql.bind(Value::Text(datetime_to_db(*at)));
                tx.execute(&sql).await?;
            }
            Event::Started(play_session_id, at) => {
                let mut sql = Sql::new(
                    r#"UPDATE "FerrofinPlaybackSessions" SET "StartedAt" = COALESCE("StartedAt", ?2)
                       WHERE "PlaySessionId" = ?1"#,
                );
                sql.bind(Value::Text(play_session_id.clone()));
                sql.bind(Value::Text(datetime_to_db(*at)));
                tx.execute(&sql).await?;
            }
            Event::Stopped(play_session_id, at, position_ticks) => {
                let mut sql = Sql::new(
                    r#"UPDATE "FerrofinPlaybackSessions"
                       SET "StoppedAt" = ?2, "PositionTicks" = ?3
                       WHERE "PlaySessionId" = ?1"#,
                );
                sql.bind(Value::Text(play_session_id.clone()));
                sql.bind(Value::Text(datetime_to_db(*at)));
                match position_ticks {
                    Some(position) => sql.bind(Value::Integer(*position)),
                    None => sql.bind_typed(Value::Null, "bigint"),
                };
                tx.execute(&sql).await?;
            }
        }
    }
    tx.commit().await
}

#[async_trait]
impl PlaybackMetrics for FerrofinPlaybackMetrics {
    async fn record_decision(&self, decision: &PlaybackDecision) -> Result<(), ServiceError> {
        self.enqueue(Event::Decided(Box::new(decision.clone()), Utc::now()));
        Ok(())
    }

    async fn record_started(&self, play_session_id: &str) -> Result<(), ServiceError> {
        self.enqueue(Event::Started(play_session_id.to_owned(), Utc::now()));
        Ok(())
    }

    async fn record_stopped(
        &self,
        play_session_id: &str,
        position_ticks: Option<i64>,
    ) -> Result<(), ServiceError> {
        self.enqueue(Event::Stopped(
            play_session_id.to_owned(),
            Utc::now(),
            position_ticks,
        ));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    async fn test_db() -> Database {
        let db = Database::connect_in_memory().await.expect("connect");
        db.run_migrations().await.expect("migrate");
        db
    }

    /// `PlayMethod`, `TranscodeReasons`, `StartedAt`, `StoppedAt`,
    /// `PositionTicks` — the columns the lifecycle assertions read.
    type SessionRow = (String, String, Option<String>, Option<String>, Option<i64>);

    /// Polls until the queued writes have landed. The recorder returns before
    /// the drain runs, which is the whole point of it; a test that read once and
    /// asserted would be racing the background task.
    async fn await_row(db: &Database, psid: &str) -> SessionRow {
        for _ in 0..200 {
            let mut connection = db.acquire().await.expect("acquire");
            let mut sql = Sql::new(
                r#"SELECT "PlayMethod", "TranscodeReasons", "StartedAt", "StoppedAt",
                              "PositionTicks"
                       FROM "FerrofinPlaybackSessions" WHERE "PlaySessionId" = ?1"#,
            );
            sql.bind(Value::Text(psid.to_owned()));
            let rows = connection.fetch_all(&sql).await.expect("read session row");
            // Only the fully-applied row settles the assertions below, so keep
            // polling until the stop update has landed too.
            if let Some(row) = rows.first()
                && row.text("StoppedAt").is_some()
            {
                return (
                    row.text("PlayMethod").expect("PlayMethod").to_owned(),
                    row.text("TranscodeReasons")
                        .expect("TranscodeReasons")
                        .to_owned(),
                    row.text("StartedAt").map(str::to_owned),
                    row.text("StoppedAt").map(str::to_owned),
                    row.integer("PositionTicks"),
                );
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("queued playback metrics never reached the database");
    }

    #[tokio::test]
    async fn decision_start_stop_lifecycle_writes_one_row() {
        let db = test_db().await;
        let metrics = FerrofinPlaybackMetrics::new(db.clone());
        let psid = Uuid::new_v4().to_string();

        metrics
            .record_decision(&PlaybackDecision {
                play_session_id: psid.clone(),
                item_id: Uuid::new_v4(),
                user_id: Uuid::new_v4(),
                client: Some("Jellyfin Web".to_owned()),
                play_method: "Transcode".to_owned(),
                transcode_reasons: "AudioCodecNotSupported".to_owned(),
                container: Some("mkv".to_owned()),
                video_codec: Some("hevc".to_owned()),
                audio_codec: Some("eac3".to_owned()),
                target_container: Some("mp4".to_owned()),
                target_audio_codec: Some("aac".to_owned()),
                ..PlaybackDecision::default()
            })
            .await
            .unwrap();
        metrics.record_started(&psid).await.unwrap();
        metrics.record_stopped(&psid, Some(1234)).await.unwrap();

        let row = await_row(&db, &psid).await;
        assert_eq!(row.0, "Transcode");
        assert_eq!(row.1, "AudioCodecNotSupported");
        assert!(row.2.is_some());
        assert!(row.3.is_some());
        assert_eq!(row.4, Some(1234));
    }

    /// The updates are queued behind the insert that creates their row, so a
    /// start/stop submitted in the same breath as the decision can never be
    /// applied first and lost — the failure a per-call `spawn` would have.
    #[tokio::test]
    async fn a_start_submitted_immediately_after_the_decision_is_not_lost() {
        let db = test_db().await;
        let metrics = FerrofinPlaybackMetrics::new(db.clone());
        let psid = Uuid::new_v4().to_string();
        metrics
            .record_decision(&PlaybackDecision {
                play_session_id: psid.clone(),
                play_method: "DirectPlay".to_owned(),
                ..PlaybackDecision::default()
            })
            .await
            .unwrap();
        metrics.record_started(&psid).await.unwrap();
        metrics.record_stopped(&psid, None).await.unwrap();

        let row = await_row(&db, &psid).await;
        assert!(row.2.is_some(), "StartedAt must survive the queue ordering");
    }

    #[tokio::test]
    async fn unknown_session_updates_are_harmless_noops() {
        let db = test_db().await;
        let metrics = FerrofinPlaybackMetrics::new(db.clone());
        metrics.record_started("nope").await.unwrap();
        metrics.record_stopped("nope", None).await.unwrap();
        // The drain must survive updates that match no row; if it did not, the
        // next event would never land.
        let psid = Uuid::new_v4().to_string();
        metrics
            .record_decision(&PlaybackDecision {
                play_session_id: psid.clone(),
                play_method: "DirectPlay".to_owned(),
                ..PlaybackDecision::default()
            })
            .await
            .unwrap();
        metrics.record_stopped(&psid, None).await.unwrap();
        await_row(&db, &psid).await;
    }

    /// A full queue drops the event rather than blocking the caller: playback
    /// must not wait on observability. Nothing else here can prove the bound is
    /// real — a queue that silently grew would pass every assertion above.
    #[tokio::test]
    async fn a_full_queue_drops_events_instead_of_blocking() {
        let db = test_db().await;
        let metrics = FerrofinPlaybackMetrics::with_queue_depth(db, 1);
        // The drain is parked on its own task and cannot run while this loop
        // holds the thread, so the channel fills and every later send is
        // refused. The assertion is that the loop finishes at all.
        for _ in 0..10_000 {
            metrics.record_started("psid").await.unwrap();
        }
    }

    /// What one run of [`exercise_playback_metrics`] observed for a session:
    /// every recorded column except the wall-clock timestamps, whose presence
    /// (not value) is kept, so SQLite and PostgreSQL observations compare.
    #[derive(Debug, PartialEq, Eq)]
    struct SessionSnapshot {
        item_id: String,
        user_id: String,
        client: Option<String>,
        device_id: Option<String>,
        play_method: String,
        transcode_reasons: String,
        container: Option<String>,
        video_codec: Option<String>,
        audio_codec: Option<String>,
        target_container: Option<String>,
        target_video_codec: Option<String>,
        target_audio_codec: Option<String>,
        started: bool,
        stopped: bool,
        position_ticks: Option<i64>,
    }

    /// What one run of [`exercise_playback_metrics`] observed.
    #[derive(Debug, PartialEq, Eq)]
    struct PlaybackObservations {
        first: SessionSnapshot,
        second: SessionSnapshot,
        row_count: i64,
    }

    /// Reads one session row back through the neutral executor.
    async fn read_session(db: &Database, psid: &str) -> SessionSnapshot {
        let mut connection = db.acquire().await.expect("acquire");
        let mut sql = Sql::new(
            r#"SELECT "ItemId", "UserId", "Client", "DeviceId", "PlayMethod",
                      "TranscodeReasons", "Container", "VideoCodec", "AudioCodec",
                      "TargetContainer", "TargetVideoCodec", "TargetAudioCodec",
                      "StartedAt", "StoppedAt", "PositionTicks"
               FROM "FerrofinPlaybackSessions" WHERE "PlaySessionId" = ?1"#,
        );
        sql.bind(Value::Text(psid.to_owned()));
        let rows = connection.fetch_all(&sql).await.expect("read session");
        let row = rows.first().expect("session row exists");
        SessionSnapshot {
            item_id: row.text("ItemId").expect("ItemId").to_owned(),
            user_id: row.text("UserId").expect("UserId").to_owned(),
            client: row.text("Client").map(str::to_owned),
            device_id: row.text("DeviceId").map(str::to_owned),
            play_method: row.text("PlayMethod").expect("PlayMethod").to_owned(),
            transcode_reasons: row
                .text("TranscodeReasons")
                .expect("TranscodeReasons")
                .to_owned(),
            container: row.text("Container").map(str::to_owned),
            video_codec: row.text("VideoCodec").map(str::to_owned),
            audio_codec: row.text("AudioCodec").map(str::to_owned),
            target_container: row.text("TargetContainer").map(str::to_owned),
            target_video_codec: row.text("TargetVideoCodec").map(str::to_owned),
            target_audio_codec: row.text("TargetAudioCodec").map(str::to_owned),
            started: row.text("StartedAt").is_some(),
            stopped: row.text("StoppedAt").is_some(),
            position_ticks: row.integer("PositionTicks"),
        }
    }

    /// Records a full decision, a duplicate decision, a minimal decision and
    /// their start/stop lifecycle through the recorder, returning everything
    /// observed back from the table.
    #[allow(clippy::too_many_lines)] // one linear scenario over the recorder
    async fn exercise_playback_metrics(db: &Database) -> PlaybackObservations {
        let metrics = FerrofinPlaybackMetrics::new(db.clone());
        let item_id = Uuid::from_u128(0x9A11_0001);
        let user_id = Uuid::from_u128(0x9A11_0002);

        // Updates for a session that was never recorded are harmless no-ops.
        metrics.record_started("nope").await.expect("unknown start");
        metrics
            .record_stopped("nope", None)
            .await
            .expect("unknown stop");

        metrics
            .record_decision(&PlaybackDecision {
                play_session_id: "playmetrics-ps-1".to_owned(),
                item_id,
                user_id,
                client: Some("Jellyfin Web".to_owned()),
                device_id: Some("device-1".to_owned()),
                play_method: "Transcode".to_owned(),
                transcode_reasons: "AudioCodecNotSupported".to_owned(),
                container: Some("mkv".to_owned()),
                video_codec: Some("hevc".to_owned()),
                audio_codec: Some("eac3".to_owned()),
                target_container: Some("mp4".to_owned()),
                target_video_codec: Some("h264".to_owned()),
                target_audio_codec: Some("aac".to_owned()),
            })
            .await
            .expect("record first decision");
        // A second decision for the same play session conflicts and is
        // ignored: the first row, Transcode and all, stands.
        metrics
            .record_decision(&PlaybackDecision {
                play_session_id: "playmetrics-ps-1".to_owned(),
                item_id,
                user_id,
                play_method: "DirectPlay".to_owned(),
                ..PlaybackDecision::default()
            })
            .await
            .expect("record duplicate decision");
        metrics
            .record_started("playmetrics-ps-1")
            .await
            .expect("start first");
        metrics
            .record_started("playmetrics-ps-1")
            .await
            .expect("start first again");
        metrics
            .record_stopped("playmetrics-ps-1", Some(1234))
            .await
            .expect("stop first");

        // A decision carrying no optional fields at all: every nullable text
        // column takes a typed NULL, and the stop carries no position.
        metrics
            .record_decision(&PlaybackDecision {
                play_session_id: "playmetrics-ps-2".to_owned(),
                item_id,
                user_id,
                play_method: "DirectPlay".to_owned(),
                ..PlaybackDecision::default()
            })
            .await
            .expect("record second decision");
        metrics
            .record_started("playmetrics-ps-2")
            .await
            .expect("start second");
        metrics
            .record_stopped("playmetrics-ps-2", None)
            .await
            .expect("stop second");

        await_row(db, "playmetrics-ps-1").await;
        await_row(db, "playmetrics-ps-2").await;
        let first = read_session(db, "playmetrics-ps-1").await;
        let second = read_session(db, "playmetrics-ps-2").await;

        let mut connection = db.acquire().await.expect("acquire");
        let rows = connection
            .fetch_all(&Sql::new(
                r#"SELECT COUNT(*) AS "n" FROM "FerrofinPlaybackSessions""#,
            ))
            .await
            .expect("count sessions");
        let row_count = rows.first().expect("count row").integer("n").expect("n");

        drop(metrics);
        PlaybackObservations {
            first,
            second,
            row_count,
        }
    }

    /// The playback-metrics round trip — decision insert (including a
    /// conflicting duplicate), start/stop updates, typed NULLs — runs
    /// identically on SQLite and PostgreSQL.
    #[tokio::test]
    async fn playback_metrics_runs_on_both_backends() {
        use ferrofin_db::Database;
        use ferrofin_db::dialect::Sql;
        use ferrofin_db::executor::DbExec as _;
        use sqlx::Connection as _;
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT_SCHEMA: AtomicU64 = AtomicU64::new(0);

        let sqlite = test_db().await;
        let expected = exercise_playback_metrics(&sqlite).await;
        assert_eq!(expected.row_count, 2, "the duplicate decision adds no row");
        assert_eq!(expected.first.play_method, "Transcode");
        assert_eq!(expected.first.transcode_reasons, "AudioCodecNotSupported");
        assert_eq!(expected.first.client.as_deref(), Some("Jellyfin Web"));
        assert_eq!(expected.first.device_id.as_deref(), Some("device-1"));
        assert_eq!(expected.first.container.as_deref(), Some("mkv"));
        assert_eq!(expected.first.video_codec.as_deref(), Some("hevc"));
        assert_eq!(expected.first.audio_codec.as_deref(), Some("eac3"));
        assert_eq!(expected.first.target_container.as_deref(), Some("mp4"));
        assert_eq!(expected.first.target_video_codec.as_deref(), Some("h264"));
        assert_eq!(expected.first.target_audio_codec.as_deref(), Some("aac"));
        assert!(expected.first.started && expected.first.stopped);
        assert_eq!(expected.first.position_ticks, Some(1234));
        assert_eq!(expected.second.play_method, "DirectPlay");
        assert_eq!(expected.second.transcode_reasons, "");
        assert_eq!(expected.second.client, None);
        assert_eq!(expected.second.device_id, None);
        assert_eq!(expected.second.container, None);
        assert_eq!(expected.second.video_codec, None);
        assert_eq!(expected.second.audio_codec, None);
        assert_eq!(expected.second.target_container, None);
        assert_eq!(expected.second.target_video_codec, None);
        assert_eq!(expected.second.target_audio_codec, None);
        assert!(expected.second.started && expected.second.stopped);
        assert_eq!(expected.second.position_ticks, None);

        let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let schema = format!(
            "playmetrics_{}_{}",
            std::process::id(),
            NEXT_SCHEMA.fetch_add(1, Ordering::Relaxed)
        );
        let mut admin = sqlx::PgConnection::connect(&url)
            .await
            .expect("admin connection");
        for statement in [
            format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"),
            format!("CREATE SCHEMA \"{schema}\""),
        ] {
            admin
                .execute(&Sql::new(statement))
                .await
                .expect("admin statement");
        }
        let pg_db = Database::connect_postgres_in_schema(&url, &schema)
            .await
            .expect("postgres database");
        let model_db = Database::connect_in_memory().await.expect("sqlite model");
        model_db.run_migrations().await.expect("migrate model");
        let model = ferrofin_db::pg_schema::read_sqlite(model_db.pool())
            .await
            .expect("read schema");
        {
            let mut connection = pg_db.acquire().await.expect("acquire");
            for statement in ferrofin_db::pg_schema::translate(&model) {
                connection
                    .execute(&Sql::new(statement))
                    .await
                    .expect("apply schema");
            }
        }
        let actual = exercise_playback_metrics(&pg_db).await;
        drop(pg_db);
        admin
            .execute(&Sql::new(format!("DROP SCHEMA \"{schema}\" CASCADE")))
            .await
            .ok();
        assert_eq!(expected, actual, "the playback-metrics round trip agrees");
    }
}
