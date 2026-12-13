//! The three-process DT harness: pods against one PostgreSQL and one share.
//!
//! The design ([`docs/investigations/postgres-transcode-design.md`], section
//! 12.1) asks for three real `ferrofin-server` processes, each with its own
//! data dir and instance id, one shared PostgreSQL and one shared transcode
//! directory standing in for the RWX volume. The server binary cannot be
//! pointed at PostgreSQL yet (its bootstrap still opens the SQLite file under
//! `data_dir`), so this harness runs the same three-process shape one layer
//! down: three copies of the test binary act as pods, each driving the real
//! [`TranscodeJobOwnership`] runtime over the shared database and a scripted
//! encoder over the shared directory. The races it proves - two starts, a
//! lease expiry, a kill - are the ownership and publication races DT-02/05/06/
//! 07/09 name; the HTTP HLS routes are not driven here.
//!
//! Environment: the parent needs `FERROFIN_TEST_DATABASE_URL`; pods get the
//! URL, schema, share, scenario, output and their pod name through
//! `FERROFIN_DT_*` variables. Without a database the tests skip with a
//! message, as every PostgreSQL leg in this repo does.

use std::path::{Path, PathBuf};
use std::time::Duration;

use ferrofin_core::ha_transcodes::TranscodeJobOwnership;
use ferrofin_db::Database;
use ferrofin_db::dialect::Sql;
use ferrofin_db::transfer::Value;
use ferrofin_traits::media_encoding::{
    TranscodeGeneration, TranscodeJobDescriptor, TranscodeOwnership,
};

/// The PostgreSQL URL (the parent's, inherited by pods).
pub const URL: &str = "FERROFIN_TEST_DATABASE_URL";
/// The schema this run owns.
pub const SCHEMA: &str = "FERROFIN_DT_SCHEMA";
/// The shared transcode root (the RWX stand-in).
pub const SHARE: &str = "FERROFIN_DT_SHARE";
/// The pod this process is (`A`, `B`, `C`).
pub const POD: &str = "FERROFIN_DT_POD";
/// The scenario a pod runs.
pub const SCENARIO: &str = "FERROFIN_DT_SCENARIO";
/// The output id every pod of a scenario shares.
pub const OUTPUT: &str = "FERROFIN_DT_OUTPUT";

/// The job lease the harness uses: the design's 10 s.
pub const TTL_MS: i64 = 10_000;

/// A fake segment's duration, for the gap budget (2 x this, design 8.4).
pub const FAKE_SEGMENT: Duration = Duration::from_millis(100);

/// One run's shared cluster: the schema, the share and the parent's handle.
pub struct Cluster {
    /// The parent's database handle.
    pub db: Database,
    url: String,
    schema: String,
    /// The shared transcode root, deleted on drop.
    pub share: tempfile::TempDir,
}

impl Cluster {
    /// Creates a fresh schema (migrated from the SQLite chain, as the backend
    /// tests do) and a fresh share, or `None` without
    /// `FERROFIN_TEST_DATABASE_URL`.
    pub async fn new() -> Option<Self> {
        use sqlx::{AssertSqlSafe, Connection as _};
        let url = std::env::var(URL).ok()?;
        let schema = format!("dt_{}_{}", std::process::id(), now_suffix());
        let mut admin = sqlx::PgConnection::connect(&url)
            .await
            .expect("admin connection");
        for statement in [
            format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"),
            format!("CREATE SCHEMA \"{schema}\""),
        ] {
            sqlx::query(AssertSqlSafe(statement))
                .execute(&mut admin)
                .await
                .expect("admin statement");
        }
        let db = Database::connect_postgres_in_schema(&url, &schema)
            .await
            .expect("postgres database");
        let sqlite = Database::connect_in_memory().await.expect("sqlite");
        sqlite.run_migrations().await.expect("migrate");
        let model = ferrofin_db::pg_schema::read_sqlite(sqlite.pool())
            .await
            .expect("read schema");
        let mut connection = db.acquire().await.expect("acquire");
        for statement in ferrofin_db::pg_schema::translate(&model) {
            connection
                .execute(&Sql::new(statement))
                .await
                .expect("apply schema");
        }
        drop(connection);
        let share = tempfile::Builder::new()
            .prefix("dt-share-")
            .tempdir_in(share_parent())
            .expect("share dir");
        Some(Self {
            db,
            url,
            schema,
            share,
        })
    }

    /// The shared transcode root.
    pub fn root(&self) -> PathBuf {
        self.share.path().join("transcodes")
    }

    /// The directory every generation publishes its committed segments into.
    pub fn served(&self) -> PathBuf {
        self.share.path().join("served")
    }

    /// Spawns `pod` as a child process running `test_name` for `scenario` on
    /// `output`.
    pub fn spawn_pod(
        &self,
        pod: &str,
        scenario: &str,
        output: &str,
        test_name: &str,
    ) -> std::process::Child {
        std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .arg("--exact")
            .arg(test_name)
            .arg("--nocapture")
            .env(POD, pod)
            .env(SCENARIO, scenario)
            .env(OUTPUT, output)
            .env(SHARE, self.share.path())
            .env(SCHEMA, &self.schema)
            .env(URL, &self.url)
            .spawn()
            .expect("spawn a pod")
    }

    /// Reads a pod's result file, waiting until it exists or `wait` passes.
    pub async fn pod_result(&self, pod: &str, wait: Duration) -> Option<String> {
        let path = self.share.path().join("results").join(format!("{pod}.txt"));
        let deadline = std::time::Instant::now() + wait;
        loop {
            if let Ok(text) = std::fs::read_to_string(&path) {
                return Some(text);
            }
            if std::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Sets a row's lease to the past, as the design's time injection does.
    pub async fn expire(&self, output: &str) {
        let mut connection = self.db.acquire_writer().await.expect("writer");
        let mut sql = Sql::new(
            r#"UPDATE "FerrofinTranscodeJobs" SET "LeaseExpiresAtMs" = 0 WHERE "OutputId" = ?"#,
        );
        sql.bind(Value::Text(output.to_owned()));
        connection.execute(&sql).await.expect("expire");
    }

    /// The row, if any.
    pub async fn row(&self, output: &str) -> Option<ferrofin_db::cluster_transcodes::TranscodeJob> {
        let mut connection = self.db.acquire().await.expect("connection");
        ferrofin_db::cluster_transcodes::by_id(&mut connection, output)
            .await
            .expect("read row")
    }

    /// Every published segment of `output` in the served directory, sorted by
    /// index, with its contents.
    pub fn served_segments(&self, output: &str) -> Vec<(i64, String)> {
        let mut segments: Vec<(i64, String)> = std::fs::read_dir(self.served()).map_or_else(
            |_| Vec::new(),
            |entries| {
                entries
                    .flatten()
                    .filter_map(|entry| {
                        let name = entry.file_name();
                        let name = name.to_str()?;
                        let rest = name.strip_prefix(output)?;
                        let index: i64 = rest.strip_suffix(".ts")?.parse().ok()?;
                        let text = std::fs::read_to_string(entry.path()).ok()?;
                        Some((index, text))
                    })
                    .collect()
            },
        );
        segments.sort_by_key(|(index, _)| *index);
        segments
    }

    /// Waits until the served directory has segment `index` of `output`.
    pub async fn wait_for_served(&self, output: &str, index: i64, wait: Duration) -> bool {
        let deadline = std::time::Instant::now() + wait;
        loop {
            if self
                .served_segments(output)
                .iter()
                .any(|(have, _)| *have == index)
            {
                return true;
            }
            if std::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Drops the schema and the share.
    pub async fn cleanup(self) {
        use sqlx::{AssertSqlSafe, Connection as _};
        drop(self.db);
        let Ok(mut admin) = sqlx::PgConnection::connect(&self.url).await else {
            return;
        };
        sqlx::query(AssertSqlSafe(format!(
            "DROP SCHEMA \"{}\" CASCADE",
            self.schema
        )))
        .execute(&mut admin)
        .await
        .ok();
    }
}

/// A per-run suffix so two runs against one server never share a schema.
fn now_suffix() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos())
}

/// Where the shared directory lives: the repo's `target/tmp` when the test
/// runs from the workspace, the system temp directory otherwise.
fn share_parent() -> PathBuf {
    let candidate = std::env::current_dir()
        .unwrap_or_else(|_| PathBuf::from("."))
        .join("target")
        .join("tmp");
    if candidate.is_dir() {
        candidate
    } else {
        std::env::temp_dir()
    }
}

/// The full test name to spawn this pod as: the calling test's module path and
/// function name.
///
/// Libtest names a unit test `module::tests::fn` (no crate name) and an
/// integration test `crate::fn` (the crate root is the module), so the module
/// path as written is the name - callers pass their own `module_path!()`.
pub fn test_name(module: &str, function: &str) -> String {
    match module.split_once("::").map(|(_, rest)| rest) {
        Some(rest) => format!("{rest}::{function}"),
        // The crate root: libtest names an integration test just `fn`.
        None => function.to_owned(),
    }
}

/// Runs this process as a pod when the parent spawned it so; returns whether
/// it did.
pub async fn run_pod_if_child() -> bool {
    let Some(pod) = std::env::var_os(POD) else {
        return false;
    };
    let pod = pod.to_string_lossy().into_owned();
    let scenario = std::env::var(SCENARIO).expect("scenario");
    let output = std::env::var(OUTPUT).expect("output");
    let share = PathBuf::from(std::env::var(SHARE).expect("share"));
    let url = std::env::var(URL).expect("url");
    let schema = std::env::var(SCHEMA).expect("schema");
    let db = Database::connect_postgres_in_schema(&url, &schema)
        .await
        .expect("pod database");
    let ownership = TranscodeJobOwnership::with_owner(db, &pod);
    let served = share.join("served");
    std::fs::create_dir_all(&served).expect("served dir");
    std::fs::create_dir_all(share.join("results")).expect("results dir");
    let root = share.join("transcodes").to_string_lossy().into_owned();
    let playlist = served.join(format!("{output}.m3u8"));
    let playlist = playlist.to_string_lossy().into_owned();
    let descriptor = TranscodeJobDescriptor {
        output_id: &output,
        play_session_id: Some("dt-session"),
        device_id: Some("dt-device"),
        user_id: None,
        staging_dir: &root,
        playlist_path: &playlist,
        args_hash: Some("dt-args"),
    };

    let result = match scenario.as_str() {
        "simultaneous" => pod_simultaneous(&ownership, &descriptor, &share, &served).await,
        "expiry" => pod_expiry(&ownership, &descriptor, &share, &served).await,
        "kill" => pod_kill(&ownership, &descriptor, &served).await,
        "successor" => pod_successor(&ownership, &descriptor, &served).await,
        other => panic!("unknown scenario {other}"),
    };
    let result = format!("pod={pod} scenario={scenario}\n{result}");
    std::fs::write(share.join("results").join(format!("{pod}.txt")), result).expect("result");
    true
}

/// Appends one `key=value` line.
fn record(result: &mut String, args: std::fmt::Arguments<'_>) {
    use std::fmt::Write as _;
    writeln!(result, "{args}").expect("a String write cannot fail");
}

/// The racing pods: every pod claims at once after the parent's barrier; the
/// winner encodes, the losers attach and read from the share.
async fn pod_simultaneous(
    ownership: &TranscodeJobOwnership,
    descriptor: &TranscodeJobDescriptor<'_>,
    share: &Path,
    served: &Path,
) -> String {
    let output = descriptor.output_id;
    wait_for_file(
        &share.join("results").join("start"),
        Duration::from_secs(30),
    )
    .await;
    let claimed = ownership.claim(descriptor, TTL_MS).await.expect("claim");
    let mut result = String::new();
    record(&mut result, format_args!("claim={}", claimed.is_some()));
    if let Some(generation) = claimed {
        let last = encode(ownership, served, output, &generation, 0..=19, FAKE_SEGMENT).await;
        record(&mut result, format_args!("encoded_until={last:?}"));
        ownership
            .finish(output, generation.fence, false, None)
            .await
            .expect("finish");
    } else {
        // Attach: wait for the owner's segments, then serve its playlist, init
        // and segment from the share as any pod would.
        let generation = wait_for_generation(ownership, output, 3, Duration::from_secs(20))
            .await
            .expect("the owner names a generation");
        let text = std::fs::read_to_string(&generation.playlist_path)
            .expect("an attached pod reads the owner's playlist");
        let init = std::fs::read_to_string(
            Path::new(&generation.staging_dir).join(format!("{output}-1.ts")),
        )
        .expect("an attached pod reads the owner's init");
        let body = std::fs::read_to_string(served.join(format!("{output}2.ts")))
            .expect("an attached pod reads the owner's segment");
        let extinf = text
            .lines()
            .filter(|line| line.starts_with("#EXTINF"))
            .count();
        record(
            &mut result,
            format_args!(
                "attached fence={} playlist_extinf={extinf} init={init:?} segment2={body:?}",
                generation.fence
            ),
        );
    }
    result
}

/// A pod stopped mid-generation: it commits the first segments, signals the
/// parent, then keeps encoding past a takeover (where its commits are fenced).
async fn pod_expiry(
    ownership: &TranscodeJobOwnership,
    descriptor: &TranscodeJobDescriptor<'_>,
    share: &Path,
    served: &Path,
) -> String {
    let output = descriptor.output_id;
    let generation = ownership
        .claim(descriptor, TTL_MS)
        .await
        .expect("claim")
        .expect("A owns a fresh output");
    let first = encode(ownership, served, output, &generation, 0..=2, FAKE_SEGMENT).await;
    let mut result = String::new();
    record(&mut result, format_args!("first={first:?}"));
    std::fs::write(share.join("results").join("ready"), b"").expect("ready");
    // Keep encoding: the parent stops this process, expires the lease and lets
    // another pod take over. On resume the staging is pruned and the commits
    // are fenced, so this generation writes nothing more that is visible.
    let rest = encode(ownership, served, output, &generation, 3..=20, FAKE_SEGMENT).await;
    record(&mut result, format_args!("rest={rest:?}"));
    result
}

/// A pod encoding until the parent `SIGKILL`s it.
async fn pod_kill(
    ownership: &TranscodeJobOwnership,
    descriptor: &TranscodeJobDescriptor<'_>,
    served: &Path,
) -> String {
    let output = descriptor.output_id;
    let generation = ownership
        .claim(descriptor, TTL_MS)
        .await
        .expect("claim")
        .expect("A owns a fresh output");
    let mut result = String::new();
    record(&mut result, format_args!("fence={}", generation.fence));
    let last = encode(
        ownership,
        served,
        output,
        &generation,
        0..=100,
        FAKE_SEGMENT,
    )
    .await;
    record(&mut result, format_args!("encoded_until={last:?}"));
    result
}

/// The pod that takes an expired (or drained) row over and encodes from its
/// run start.
async fn pod_successor(
    ownership: &TranscodeJobOwnership,
    descriptor: &TranscodeJobDescriptor<'_>,
    served: &Path,
) -> String {
    let output = descriptor.output_id;
    let generation = ownership
        .claim(descriptor, TTL_MS)
        .await
        .expect("claim")
        .expect("the expired row is acquirable");
    let mut result = String::new();
    record(
        &mut result,
        format_args!(
            "run_start={} completed={} fence={}",
            generation.run_start_segment, generation.completed_segment, generation.fence
        ),
    );
    let start = generation.run_start_segment;
    let last = encode(
        ownership,
        served,
        output,
        &generation,
        start..=start + 4,
        FAKE_SEGMENT,
    )
    .await;
    record(&mut result, format_args!("encoded_until={last:?}"));
    ownership
        .finish(output, generation.fence, false, None)
        .await
        .expect("finish");
    result
}

/// Waits until `path` exists, polling; gives up after `wait`.
pub async fn wait_for_file(path: &Path, wait: Duration) -> bool {
    let deadline = std::time::Instant::now() + wait;
    loop {
        if path.exists() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The generation the row names once it lists at least `segments` `#EXTINF`
/// entries, polled (inotify does not cross nodes and the harness never sleeps
/// blindly).
pub async fn wait_for_generation(
    ownership: &TranscodeJobOwnership,
    output: &str,
    segments: usize,
    wait: Duration,
) -> Option<TranscodeGeneration> {
    let deadline = std::time::Instant::now() + wait;
    loop {
        if let Some(generation) = ownership.current(output).await.expect("resolve") {
            let listed = std::fs::read_to_string(&generation.playlist_path).map_or(0, |text| {
                text.lines()
                    .filter(|line| line.starts_with("#EXTINF"))
                    .count()
            });
            if listed >= segments {
                return Some(generation);
            }
        }
        if std::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The fake encoder: writes each segment into the generation's staging
/// directory, commits it under the fence (the heartbeat), and only then moves
/// it into the served directory - the same order as
/// `publish_owned_segments`. Returns the last committed index, or `None` when
/// the fence was lost.
async fn encode(
    ownership: &TranscodeJobOwnership,
    served: &Path,
    output: &str,
    generation: &TranscodeGeneration,
    range: std::ops::RangeInclusive<i64>,
    pace: Duration,
) -> Option<i64> {
    use std::fmt::Write as _;

    let staging = PathBuf::from(&generation.staging_dir);
    std::fs::create_dir_all(&staging).expect("staging");
    // The fMP4/TS init lives only in the generation (a successor writes its
    // own), so an attached pod reads it from there, not from the served dir.
    std::fs::write(
        staging.join(format!("{output}-1.ts")),
        format!("init gen={}\n", generation.fence),
    )
    .expect("init");
    let playlist = PathBuf::from(&generation.playlist_path);
    if !playlist.exists() {
        std::fs::write(&playlist, b"#EXTM3U\n#EXT-X-TARGETDURATION:1\n").expect("playlist header");
    }
    let mut last = None;
    for index in range {
        let staged = staging.join(format!("{output}{index}.ts"));
        // A takeover prunes the old generation's staging (DT-08): a write that
        // finds it gone is fenced just like a rejected commit, and the segment
        // never reaches the served directory.
        if std::fs::write(&staged, format!("gen={} seg={index}\n", generation.fence)).is_err() {
            return None;
        }
        let committed = ownership
            .heartbeat(output, generation.fence, Some(index), TTL_MS)
            .await
            .expect("heartbeat");
        if !committed {
            // Fenced: the segment stays in the old generation, which nothing
            // reads. The served directory never sees it.
            return None;
        }
        std::fs::rename(&staged, served.join(format!("{output}{index}.ts"))).expect("publish");
        let mut text = std::fs::read_to_string(&playlist).expect("playlist");
        writeln!(text, "#EXTINF:1.0,\n{output}{index}.ts").expect("playlist append");
        std::fs::write(&playlist, text).expect("playlist append");
        last = Some(index);
        tokio::time::sleep(pace).await;
    }
    last
}
