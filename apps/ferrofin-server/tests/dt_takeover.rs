//! DT-02/05/06/07/09 at the ownership and publication layer, across real
//! processes: see `dt_harness` for why the harness runs pods as test-binary
//! processes rather than HTTP servers.
//!
//! Each test skips (with a message) unless `FERROFIN_TEST_DATABASE_URL` names a
//! disposable PostgreSQL server. Pods are this same test binary spawned with
//! `FERROFIN_DT_*` set; the parent coordinates them, injects time with SQL and
//! sends the signals.

#[path = "dt_harness/mod.rs"]
mod dt_harness;

use std::time::{Duration, Instant};

use dt_harness::{Cluster, FAKE_SEGMENT, TTL_MS, run_pod_if_child, test_name, wait_for_file};

/// The module path libtest prefixes this file's test names with.
fn module() -> &'static str {
    module_path!()
}

/// A per-test output id (the schema is per process, so the id only has to be
/// unique inside it).
fn output(name: &str) -> String {
    format!("{name}-{}", std::process::id())
}

/// Waits for `child` to exit, at most `wait`.
async fn wait_exit(
    child: &mut std::process::Child,
    wait: Duration,
) -> Option<std::process::ExitStatus> {
    let deadline = Instant::now() + wait;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return Some(status);
        }
        if Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Sends `-<signal>` to `pid` through kill(1), as the HA harness does.
fn signal(pid: u32, signal: &str) {
    let status = std::process::Command::new("kill")
        .arg(format!("-{signal}"))
        .arg(pid.to_string())
        .status()
        .expect("send signal");
    assert!(status.success(), "kill -{signal} {pid} failed");
}

/// The integer after `prefix` in a pod's result (a debug-formatted
/// `Some(5)` stops at the parenthesis).
fn number(result: &str, prefix: &str) -> i64 {
    result
        .lines()
        .find_map(|line| line.strip_prefix(prefix))
        .map(|rest| {
            rest.chars()
                .take_while(|c| c.is_ascii_digit() || *c == '-')
                .collect::<String>()
        })
        .filter(|digits| !digits.is_empty())
        .unwrap_or_else(|| panic!("no {prefix} in {result:?}"))
        .parse()
        .unwrap_or_else(|_| panic!("bad {prefix} in {result:?}"))
}

/// The segment indices a generation's playlist lists, in file order.
fn playlist_indices(playlist: &str) -> Vec<i64> {
    playlist
        .lines()
        .filter(|line| !line.starts_with('#') && !line.trim().is_empty())
        .filter_map(|uri| {
            let stem = uri.rsplit('/').next()?.rsplit_once('.')?.0;
            let digits = stem.trim_end_matches(|c: char| c.is_ascii_digit()).len();
            stem[digits..].parse().ok()
        })
        .collect()
}

/// Boots three pods racing on one output: exactly one publishes, the other two
/// attach and read the owner's playlist, init and segment from the share.
async fn race_three_pods(function: &str) -> (String, Vec<(String, String)>, Cluster) {
    let cluster = Cluster::new().await.expect("a database");
    let output = output("race");
    let name = test_name(module(), function);
    let mut pods: Vec<(String, std::process::Child)> = ["A", "B", "C"]
        .iter()
        .map(|pod| {
            (
                (*pod).to_owned(),
                cluster.spawn_pod(pod, "simultaneous", &output, &name),
            )
        })
        .collect();
    std::fs::create_dir_all(cluster.share.path().join("results")).expect("results");
    // Every pod is up (it connects first); only then the barrier, so the
    // claims really are simultaneous.
    tokio::time::sleep(Duration::from_millis(500)).await;
    std::fs::write(cluster.share.path().join("results").join("start"), b"").expect("barrier");
    let mut results = Vec::new();
    for (pod, child) in &mut pods {
        let status = wait_exit(child, Duration::from_mins(1))
            .await
            .unwrap_or_else(|| panic!("pod {pod} never finished"));
        assert!(status.success(), "pod {pod} exited with {status}");
        results.push((
            pod.clone(),
            cluster
                .pod_result(pod, Duration::from_secs(5))
                .await
                .unwrap_or_else(|| panic!("pod {pod} wrote no result")),
        ));
    }
    (output, results, cluster)
}

/// DT-02: two (three) processes request the same output at once - one row,
/// one publisher, one generation, one playlist.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dt_02_simultaneous_start_runs_one_publisher() {
    if run_pod_if_child().await {
        return;
    }
    let Some(_) = std::env::var_os("FERROFIN_TEST_DATABASE_URL") else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the DT harness");
        return;
    };
    let (output, results, cluster) =
        race_three_pods("dt_02_simultaneous_start_runs_one_publisher").await;

    let publishers = results
        .iter()
        .filter(|(_, text)| text.contains("claim=true"))
        .count();
    assert_eq!(publishers, 1, "exactly one publisher: {results:?}");
    let row = cluster.row(&output).await.expect("one row");
    assert_eq!(row.attempt, 0, "one acquire, ever");
    assert_eq!(
        std::fs::read_dir(cluster.root().join(&output))
            .expect("output dir")
            .count(),
        1,
        "one generation"
    );
    for (pod, text) in results.iter().filter(|(_, text)| text.contains("attached")) {
        assert!(
            text.contains(&format!("fence={}", row.fencing_token)),
            "{pod} attached to the owner's generation: {text}"
        );
        assert!(
            text.contains("playlist_extinf=") && !text.contains("playlist_extinf=0"),
            "{pod} read the owner's playlist: {text}"
        );
    }
    cluster.cleanup().await;
}

/// DT-05: any pod serves - the attached pods read the owner's playlist, init
/// and segment from the share. (The traversal half is
/// `resolve_transcode_file_rejects_traversal` in `ferrofin-hls`.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dt_05_any_pod_serves_playlist_init_and_segment() {
    if run_pod_if_child().await {
        return;
    }
    let Some(_) = std::env::var_os("FERROFIN_TEST_DATABASE_URL") else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the DT harness");
        return;
    };
    let (_output, results, cluster) =
        race_three_pods("dt_05_any_pod_serves_playlist_init_and_segment").await;
    let attached: Vec<&String> = results
        .iter()
        .filter(|(_, text)| text.contains("attached"))
        .map(|(_, text)| text)
        .collect();
    assert_eq!(attached.len(), 2, "both losers served: {results:?}");
    for text in attached {
        assert!(
            text.contains("init=\"init gen="),
            "the fMP4/TS init is served from the generation: {text}"
        );
        assert!(
            text.contains("segment2=\"gen="),
            "the published segment is served from the share: {text}"
        );
    }
    cluster.cleanup().await;
}

/// DT-09: a second identical request attaches - one row, one encoder, the
/// same playlist.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dt_09_second_identical_request_attaches() {
    if run_pod_if_child().await {
        return;
    }
    let Some(cluster) = Cluster::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the DT harness");
        return;
    };
    let output = output("attach");
    let name = test_name(module(), "dt_09_second_identical_request_attaches");
    let mut first = cluster.spawn_pod("A", "simultaneous", &output, &name);
    std::fs::create_dir_all(cluster.share.path().join("results")).expect("results");
    std::fs::write(cluster.share.path().join("results").join("start"), b"").expect("barrier");
    // The second request arrives once the first is already running.
    assert!(
        cluster
            .wait_for_served(&output, 1, Duration::from_secs(30))
            .await,
        "the first request started publishing"
    );
    let mut second = cluster.spawn_pod("B", "simultaneous", &output, &name);
    for (pod, child) in [("A", &mut first), ("B", &mut second)] {
        let status = wait_exit(child, Duration::from_mins(1))
            .await
            .unwrap_or_else(|| panic!("pod {pod} never finished"));
        assert!(status.success(), "pod {pod}: {status}");
    }
    let a = cluster
        .pod_result("A", Duration::from_secs(5))
        .await
        .expect("A");
    let b = cluster
        .pod_result("B", Duration::from_secs(5))
        .await
        .expect("B");
    assert!(a.contains("claim=true"), "A published: {a}");
    assert!(b.contains("claim=false"), "B attached: {b}");
    assert!(
        b.contains(&format!(
            "attached fence={}",
            cluster.row(&output).await.expect("row").fencing_token
        )),
        "B serves A's generation: {b}"
    );
    assert_eq!(
        cluster.row(&output).await.expect("row").attempt,
        0,
        "B never acquired"
    );
    cluster.cleanup().await;
}

/// DT-02/DT-06: A is stopped mid-generation, its lease expired, B takes over;
/// A resumes, is fenced, and never becomes visible. The served playlist stays
/// monotonic and no segment is torn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dt_02_lease_expiry_race_keeps_one_visible_playlist() {
    if run_pod_if_child().await {
        return;
    }
    let Some(cluster) = Cluster::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the DT harness");
        return;
    };
    let output = output("expiry");
    let name = test_name(
        module(),
        "dt_02_lease_expiry_race_keeps_one_visible_playlist",
    );
    let mut a = cluster.spawn_pod("A", "expiry", &output, &name);
    assert!(
        wait_for_file(
            &cluster.share.path().join("results").join("ready"),
            Duration::from_secs(30)
        )
        .await,
        "A started encoding"
    );

    // Freeze A, then read (never race) the cursor the takeover inherits.
    signal(a.id(), "STOP");
    let frozen = cluster.row(&output).await.expect("A's row");
    let completed = frozen.completed_segment;
    assert!(completed >= 2, "A committed first: {completed}");
    let a_fence = frozen.fencing_token;
    cluster.expire(&output).await;

    let mut b = cluster.spawn_pod("B", "successor", &output, &name);
    let status = wait_exit(&mut b, Duration::from_mins(1))
        .await
        .expect("B finishes");
    assert!(status.success(), "B: {status}");
    let b_result = cluster
        .pod_result("B", Duration::from_secs(5))
        .await
        .expect("B");
    let run_start = number(&b_result, "run_start=");
    assert_eq!(
        run_start,
        completed + 1,
        "B resumes at the committed segment + 1: {b_result}"
    );
    let last = number(&b_result, "encoded_until=Some(");

    // Let the old owner run again: its next commit must be fenced.
    signal(a.id(), "CONT");
    let status = wait_exit(&mut a, Duration::from_mins(1))
        .await
        .expect("A finishes");
    assert!(status.success(), "A: {status}");
    let a_result = cluster
        .pod_result("A", Duration::from_secs(5))
        .await
        .expect("A");
    assert!(
        a_result.contains("rest=None"),
        "A's post-takeover commit was rejected: {a_result}"
    );

    // One visible, monotonic playlist: every served segment is whole and
    // written by the generation that owned its number.
    let row = cluster.row(&output).await.expect("row");
    let segments = cluster.served_segments(&output);
    let indices: Vec<i64> = segments.iter().map(|(index, _)| *index).collect();
    assert_eq!(
        indices,
        (0..=last).collect::<Vec<i64>>(),
        "no gap and no duplicate: {indices:?}"
    );
    for (index, text) in &segments {
        let expected = if *index <= completed {
            format!("gen={a_fence} seg={index}\n")
        } else {
            format!("gen={} seg={index}\n", row.fencing_token)
        };
        assert_eq!(*text, expected, "segment {index} is whole and unrewritten");
    }
    let playlist = std::fs::read_to_string(&row.playlist_path).expect("B's playlist");
    let listed = playlist_indices(&playlist);
    assert!(
        !listed.is_empty(),
        "the playlist names segments: {playlist}"
    );
    assert!(
        listed.windows(2).all(|pair| pair[0] < pair[1]),
        "monotonic: {listed:?}"
    );
    assert!(
        listed.iter().all(|index| *index >= run_start),
        "B's playlist starts at its generation: {listed:?}"
    );
    cluster.cleanup().await;
}

/// DT-06: the owner is `SIGKILL`ed after segment N; the successor resumes at
/// N+1, the served run stays contiguous, and the measured gap is recorded
/// against the design's 2 x segment budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dt_06_failover_resumes_at_the_next_segment() {
    if run_pod_if_child().await {
        return;
    }
    let Some(cluster) = Cluster::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the DT harness");
        return;
    };
    let output = output("failover");
    let name = test_name(module(), "dt_06_failover_resumes_at_the_next_segment");
    let mut a = cluster.spawn_pod("A", "kill", &output, &name);
    assert!(
        cluster
            .wait_for_served(&output, 4, Duration::from_secs(30))
            .await,
        "A published four segments"
    );
    a.kill().expect("SIGKILL A");
    let _ = wait_exit(&mut a, Duration::from_secs(10)).await;
    let dead = cluster.row(&output).await.expect("A's row");
    let completed = dead.completed_segment;
    assert!(completed >= 4);
    let a_fence = dead.fencing_token;
    cluster.expire(&output).await;

    let killed_at = Instant::now();
    let mut b = cluster.spawn_pod("B", "successor", &output, &name);
    // The first segment the successor can publish is completed + 1.
    assert!(
        cluster
            .wait_for_served(&output, completed + 1, Duration::from_mins(1))
            .await,
        "B resumed after the kill"
    );
    let gap = killed_at.elapsed();
    let status = wait_exit(&mut b, Duration::from_mins(1))
        .await
        .expect("B finishes");
    assert!(status.success(), "B: {status}");
    let b_result = cluster
        .pod_result("B", Duration::from_secs(5))
        .await
        .expect("B");
    let run_start = number(&b_result, "run_start=");
    assert_eq!(
        run_start,
        completed + 1,
        "the successor resumes at N+1: {b_result}"
    );
    let last = number(&b_result, "encoded_until=Some(");

    let row = cluster.row(&output).await.expect("row");
    let segments = cluster.served_segments(&output);
    let indices: Vec<i64> = segments.iter().map(|(index, _)| *index).collect();
    assert_eq!(
        indices,
        (0..=last).collect::<Vec<i64>>(),
        "no gap and no duplicate after the kill: {indices:?}"
    );
    for (index, text) in &segments {
        let expected = if *index <= completed {
            format!("gen={a_fence} seg={index}\n")
        } else {
            format!("gen={} seg={index}\n", row.fencing_token)
        };
        assert_eq!(*text, expected, "segment {index} is not overwritten");
    }
    // The design's budget is 2 x segment duration (8.4); the fake segment is
    // FAKE_SEGMENT, and the harness's own process-start overhead is included.
    let budget = 2 * FAKE_SEGMENT + Duration::from_secs(5);
    eprintln!("DT-06 failover gap: {gap:?} (budget {budget:?})");
    assert!(
        gap <= budget,
        "the client-visible gap {gap:?} exceeds {budget:?}"
    );
    cluster.cleanup().await;
}

/// DT-07 at the row: `starting` + no process -> retry; `running` + process ->
/// takeover only, resuming at N+1; `handoff` -> immediate acquire at the
/// boundary + 1. (The pure table is `ferrofin-db`'s
/// `dt_07_retry_state_machine`.)
#[tokio::test]
async fn dt_07_retry_state_machine_at_the_row() {
    use ferrofin_core::ha_transcodes::TranscodeJobOwnership;
    use ferrofin_db::cluster_transcodes::{self, RetryDecision, retry_decision};
    use ferrofin_traits::media_encoding::{TranscodeJobDescriptor, TranscodeOwnership};

    if run_pod_if_child().await {
        return;
    }
    let Some(cluster) = Cluster::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the DT harness");
        return;
    };
    let output = output("retry");
    let root = cluster.root().to_string_lossy().into_owned();
    let playlist = cluster.served().join(format!("{output}.m3u8"));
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
    let a = TranscodeJobOwnership::with_owner(cluster.db.clone(), "pod-a");
    let b = TranscodeJobOwnership::with_owner(cluster.db.clone(), "pod-b");
    let after = |row: &ferrofin_db::cluster_transcodes::TranscodeJob| row.lease_expires_at_ms + 1;

    // `starting`, no process, expired: never started, so a retry starts it.
    let first = a
        .claim(&descriptor, TTL_MS)
        .await
        .expect("claim")
        .expect("fresh");
    assert_eq!(first.run_start_segment, 0);
    cluster.expire(&output).await;
    let row = cluster.row(&output).await.expect("row");
    assert_eq!(retry_decision(&row, after(&row)), RetryDecision::Retry);
    let retried = b
        .claim(&descriptor, TTL_MS)
        .await
        .expect("claim")
        .expect("retry");
    assert_eq!(
        retried.run_start_segment, 0,
        "a retry restarts the same work"
    );

    // `running` with a process, expired: no retry in place - a takeover, at
    // the committed segment + 1.
    assert!(
        b.started(&output, retried.fence, 4321)
            .await
            .expect("started")
    );
    assert!(
        b.heartbeat(&output, retried.fence, Some(6), TTL_MS)
            .await
            .expect("commit")
    );
    cluster.expire(&output).await;
    let row = cluster.row(&output).await.expect("row");
    assert_eq!(row.process_id, Some(4321));
    assert_eq!(retry_decision(&row, after(&row)), RetryDecision::Takeover);
    let taken = a
        .claim(&descriptor, TTL_MS)
        .await
        .expect("claim")
        .expect("takeover");
    assert_eq!(taken.completed_segment, 6);
    assert_eq!(taken.run_start_segment, 7, "resume at N+1");
    let row = cluster.row(&output).await.expect("row");
    assert_eq!(
        row.process_id, None,
        "the takeover clears the dead process id"
    );
    assert_eq!(row.attempt, 2, "two takeovers counted");

    // `handoff`: acquired at once, at the boundary + 1.
    let mut connection = cluster.db.acquire_writer().await.expect("writer");
    assert!(
        cluster_transcodes::handoff(&mut connection, &output, "pod-a", taken.fence, 9, TTL_MS)
            .await
            .expect("handoff")
    );
    assert!(
        cluster_transcodes::release(&mut connection, &output, "pod-a", taken.fence)
            .await
            .expect("release")
    );
    drop(connection);
    let row = cluster.row(&output).await.expect("row");
    assert_eq!(
        retry_decision(&row, after(&row)),
        RetryDecision::ResumeHandoff
    );
    let resumed = b
        .claim(&descriptor, TTL_MS)
        .await
        .expect("claim")
        .expect("handoff");
    assert_eq!(resumed.completed_segment, 9);
    assert_eq!(resumed.run_start_segment, 10, "at HandoffSegment + 1");
    cluster.cleanup().await;
}
