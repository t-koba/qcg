use camino::{Utf8Path, Utf8PathBuf};
use serde_json::Value;
use std::process::Command;

fn write_contract(dir: &Utf8PathBuf) {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(
        dir.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "replay-fixture"
name = "Replay Fixture"
version = "0.1.0"

[llm]
max_tokens = 1024
[llm.model]
provider = "provider"
model = "model"
input_cost_per_million_usd = 2.0
output_cost_per_million_usd = 10.0

[permissions]
fs_read = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false

[[flow]]
id = "emit"
type = "write"
params = { content = "x", output_file = "x.txt" }
"#,
    )
    .unwrap();
}

fn seed_run(runs: &Utf8PathBuf, id: &str, generator_path: &Utf8PathBuf, pinned: bool) {
    let run = runs.join(id);
    let meta = run.join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    let contract = contract::Contract::load(generator_path).unwrap();
    let package_sha256 = pinned.then(|| {
        let package = run.join("generator-package");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::copy(
            generator_path.join(contract::MANIFEST_FILE),
            package.join(contract::MANIFEST_FILE),
        )
        .unwrap();
        service::package::package_identity_sha256(
            generator_path,
            &service::package::PackageLimits::default(),
        )
        .unwrap()
    });
    let bounds = engine::RunReadBounds::from_manifest_with_operational_limits(
        &contract.manifest,
        &contract.operational_limits,
    )
    .unwrap();
    let journal = engine::JournalWriter::create_with_limits(
        &meta.join("journal.jsonl"),
        id,
        false,
        None,
        bounds,
    )
    .unwrap();
    journal
        .event(
            "run_started",
            serde_json::json!({
                "generator": "replay-fixture@0.1.0",
                "generator_path": generator_path.as_str(),
                "contract_sha256": contract.sha256,
                "package_sha256": package_sha256,
                "inputs": {},
                "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": "wall_clock"
            }),
        )
        .unwrap();
    journal
        .event("run_finished", serde_json::json!({"status": "success"}))
        .unwrap();
}

fn replay_output(runs: &Utf8PathBuf, id: &str) -> std::process::Output {
    replay_output_to(runs, id, None)
}

fn replay_output_to(
    runs: &Utf8PathBuf,
    id: &str,
    output_dir: Option<&Utf8Path>,
) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_qcg"));
    command
        .args(["runs", "replay", id, "--runs-dir"])
        .arg(runs)
        .arg("--json")
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .env("RUST_LOG", "off");
    if let Some(output_dir) = output_dir {
        command.arg("--output").arg(output_dir);
    }
    command.output().unwrap()
}

fn replay(runs: &Utf8PathBuf, id: &str) -> Value {
    let output = replay_output(runs, id);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn generate_direct_run(root: &Utf8Path, source: &Utf8Path) -> (Utf8PathBuf, String, Utf8PathBuf) {
    let output_dir = root.join("output");
    let generated = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .current_dir(root)
        .args(["run"])
        .arg(source)
        .arg("--output")
        .arg(&output_dir)
        .arg("--yes")
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .env("RUST_LOG", "off")
        .output()
        .unwrap();
    assert!(
        generated.status.success(),
        "{}",
        String::from_utf8_lossy(&generated.stderr)
    );

    let runs = root.join(".data/runs");
    let id = std::fs::read_dir(&runs)
        .unwrap()
        .filter_map(Result::ok)
        .filter_map(|entry| entry.file_name().into_string().ok())
        .find(|name| name.starts_with("direct-"))
        .expect("direct run id");
    (runs, id, output_dir)
}

#[test]
fn replay_defaults_to_the_pinned_package_when_the_source_is_gone() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("qcg-replay-pinned-{}", uuid::Uuid::now_v7()));
    let runs = root.join("runs");
    let source = root.join("source");
    write_contract(&source);
    seed_run(&runs, "pinned", &source, true);
    let package = runs.join("pinned").join("generator-package");
    std::fs::remove_dir_all(&source).unwrap();

    let report = replay(&runs, "pinned");
    assert_eq!(report["generator_path"], package.as_str());
    assert!(Utf8PathBuf::from(report["replay_dir"].as_str().unwrap()).exists());

    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn replay_keeps_the_recorded_path_for_legacy_runs() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("qcg-replay-legacy-{}", uuid::Uuid::now_v7()));
    let runs = root.join("runs");
    let source = root.join("source");
    write_contract(&source);
    seed_run(&runs, "legacy", &source, false);

    let report = replay(&runs, "legacy");
    assert_eq!(report["generator_path"], source.as_str());

    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn replay_bounds_the_original_manifest_by_the_pinned_contract() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("qcg-replay-limit-{}", uuid::Uuid::now_v7()));
    let runs = root.join("runs");
    let source = root.join("source");
    write_contract(&source);
    let path = source.join(contract::MANIFEST_FILE);
    let mut text = std::fs::read_to_string(&path).unwrap();
    text.push_str("\n[runtime]\noutput_file_limit_bytes = 1024\n");
    std::fs::write(path, text).unwrap();
    seed_run(&runs, "bounded", &source, true);
    std::fs::remove_dir_all(source).unwrap();

    let path = runs.join("bounded/meta/outputs.json");
    let mut manifest = br#"{"artifacts":[]}"#.to_vec();
    manifest.resize(1025, b' ');
    std::fs::write(&path, &manifest).unwrap();
    let output = replay_output(&runs, "bounded");
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(error.contains("outputs.json exceeds 1024 bytes"), "{error}");

    std::fs::write(path, &manifest[..1024]).unwrap();
    let report = replay(&runs, "bounded");
    assert_eq!(report["matched"], true);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn replay_refuses_direct_output_aliases_and_keeps_default_separate() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("qcg-replay-direct-output-{}", uuid::Uuid::now_v7()));
    let source = root.join("source");
    write_contract(&source);
    let (runs, id, output_dir) = generate_direct_run(&root, &source);
    let meta = runs.join(&id).join("meta");
    let journal = meta.join("journal.jsonl");
    let outputs = meta.join("outputs.json");
    let before_journal = std::fs::read(&journal).unwrap();
    let before_outputs = std::fs::read(&outputs).unwrap();
    let before_artifact = std::fs::read(output_dir.join("x.txt")).unwrap();

    let assert_rejected_unchanged = |path: &Utf8Path, expected: &str| {
        let replayed = replay_output_to(&runs, &id, Some(path));
        assert!(!replayed.status.success());
        let error = String::from_utf8_lossy(&replayed.stderr);
        assert!(error.contains(expected), "{error}");
        assert_eq!(std::fs::read(&journal).unwrap(), before_journal);
        assert_eq!(std::fs::read(&outputs).unwrap(), before_outputs);
        assert_eq!(
            std::fs::read(output_dir.join("x.txt")).unwrap(),
            before_artifact
        );
    };
    assert_rejected_unchanged(&output_dir, "reuses the source run journal");

    let dot_alias = root.join(".").join("output");
    assert_rejected_unchanged(&dot_alias, "aliases the direct source output");
    let nested_output = output_dir.join("nested-replay");
    assert_rejected_unchanged(&nested_output, "aliases the direct source output");
    #[cfg(unix)]
    {
        let symlink_alias = root.join("output-alias");
        std::os::unix::fs::symlink(&output_dir, &symlink_alias).unwrap();
        assert_rejected_unchanged(&symlink_alias, "aliases the direct source output");
    }

    let default_replay = replay_output(&runs, &id);
    assert!(
        default_replay.status.success(),
        "{}",
        String::from_utf8_lossy(&default_replay.stderr)
    );
    let report: Value = serde_json::from_slice(&default_replay.stdout).unwrap();
    assert_ne!(report["replay_dir"], output_dir.as_str());
    assert_eq!(std::fs::read(&journal).unwrap(), before_journal);
    assert_eq!(std::fs::read(&outputs).unwrap(), before_outputs);

    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn replay_refuses_direct_sources_without_recorded_output_identity() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!(
            "qcg-replay-direct-without-output-{}",
            uuid::Uuid::now_v7()
        ));
    let source = root.join("source");
    write_contract(&source);
    let (runs, id, output_dir) = generate_direct_run(&root, &source);
    let journal = runs.join(&id).join("meta/journal.jsonl");
    let mut events = std::fs::read_to_string(&journal)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    for event in &mut events {
        if matches!(event["t"].as_str(), Some("run_queued" | "run_started")) {
            event.as_object_mut().unwrap().remove("direct_output_dir");
        }
    }
    let journal_text = events
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join("\n")
        + "\n";
    std::fs::write(&journal, journal_text).unwrap();
    let before_journal = std::fs::read(&journal).unwrap();
    let before_artifact = std::fs::read(output_dir.join("x.txt")).unwrap();

    let replayed = replay_output(&runs, &id);
    assert!(!replayed.status.success());
    let error = String::from_utf8_lossy(&replayed.stderr);
    assert!(
        error.contains("does not record its output directory"),
        "{error}"
    );
    assert_eq!(std::fs::read(&journal).unwrap(), before_journal);
    assert_eq!(
        std::fs::read(output_dir.join("x.txt")).unwrap(),
        before_artifact
    );

    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn replay_refuses_an_output_inside_the_source_run_directory() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!(
            "qcg-replay-source-workspace-{}",
            uuid::Uuid::now_v7()
        ));
    let runs = root.join("runs");
    let source = root.join("source");
    write_contract(&source);
    seed_run(&runs, "legacy", &source, false);

    let run_dir = runs.join("legacy");
    let workspace = run_dir.join("workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    let artifact = workspace.join("x.txt");
    std::fs::write(&artifact, "keep source output").unwrap();
    let journal = run_dir.join("meta/journal.jsonl");
    let before_journal = std::fs::read(&journal).unwrap();
    let before_artifact = std::fs::read(&artifact).unwrap();

    let replayed = replay_output_to(&runs, "legacy", Some(&workspace));
    assert!(!replayed.status.success());
    let error = String::from_utf8_lossy(&replayed.stderr);
    assert!(error.contains("inside the source run directory"), "{error}");
    assert_eq!(std::fs::read(&journal).unwrap(), before_journal);
    assert_eq!(std::fs::read(&artifact).unwrap(), before_artifact);

    let _ = std::fs::remove_dir_all(root);
}
