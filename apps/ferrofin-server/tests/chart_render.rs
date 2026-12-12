//! `HA-16`: the chart refuses several replicas on SQLite and renders the HA
//! objects for PostgreSQL.
//!
//! The checks live in `charts/ferrofin/tests/render.sh` (one source of truth,
//! runnable by hand); this test only runs it under nextest. It returns early
//! with a message when `helm` is not installed, so the default run is green
//! without it.

#[test]
fn ha_16_chart_requires_postgres_for_multiple_replicas() {
    if std::process::Command::new("helm")
        .arg("version")
        .output()
        .is_err()
    {
        eprintln!("helm is not installed; skipping the chart render checks");
        return;
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let script = root.join("charts/ferrofin/tests/render.sh");
    let output = std::process::Command::new("sh")
        .arg(&script)
        .output()
        .expect("run the chart render checks");
    assert!(
        output.status.success(),
        "chart render checks failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
