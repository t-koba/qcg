use camino::Utf8PathBuf;
use serde_json::{Value, json};
use std::process::Command;

fn envelope(seq: u64, kind: &str, run_id: &str) -> Value {
    json!({
        "t": kind, "seq": seq, "ts": "2026-01-01T00:00:00Z", "run_id": run_id,
        "trace_id": "trace", "span_id": "span",
    })
}

fn fixture_path() -> String {
    Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/generators/llm-repair-fake")
        .as_str()
        .to_owned()
}

fn legacy_started(seq: u64, run_id: &str, contract_sha256: &str) -> Value {
    let mut event = envelope(seq, "run_started", run_id);
    event["generator"] = json!("fixture@0.1.0");
    event["generator_path"] = json!(fixture_path());
    event["contract_sha256"] = json!(contract_sha256);
    event["inputs"] = json!({});
    event["schema_version"] = json!(1);
    event
}

fn legacy_resumed(seq: u64, run_id: &str) -> Value {
    envelope(seq, "run_resumed", run_id)
}

fn step(seq: u64, run_id: &str, node: &str) -> Value {
    let mut event = envelope(seq, "step_started", run_id);
    event["node"] = json!(node);
    event["type"] = json!("write");
    event["attempt"] = json!(1);
    event
}

fn charge(seq: u64, run_id: &str, node: &str, amount: u64) -> Value {
    let mut event = envelope(seq, "budget_charged", run_id);
    event["node"] = json!(node);
    event["amount"] = json!(amount);
    event
}

fn finished(seq: u64, run_id: &str) -> Value {
    let mut event = envelope(seq, "run_finished", run_id);
    event["status"] = json!("success");
    event
}

fn write_legacy_run(runs: &Utf8PathBuf, id: &str, events: &[Value]) -> Utf8PathBuf {
    let meta = runs.join(id).join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    // The same identity sidecar the writer records beside the journal.
    let fixture = Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/generators/llm-repair-fake");
    let contract = contract::Contract::load(&fixture).unwrap();
    let identity = json!({
        "read_bounds": engine::RunReadBounds::from_manifest_with_operational_limits(&contract.manifest, &contract.operational_limits).unwrap(),
        "generator_path": fixture.as_str(),
        "package_sha256": null,
        "contract_sha256": contract.sha256,
    });
    std::fs::write(
        meta.join(engine::JOURNAL_IDENTITY_FILE),
        serde_json::to_vec(&identity).unwrap(),
    )
    .unwrap();
    let journal = meta.join("journal.jsonl");
    let mut bytes = Vec::new();
    for event in events {
        bytes.extend_from_slice(&serde_json::to_vec(event).unwrap());
        bytes.push(b'\n');
    }
    std::fs::write(&journal, &bytes).unwrap();
    journal
}

fn contract_sha256() -> String {
    let fixture = Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/generators/llm-repair-fake");
    contract::Contract::load(&fixture).unwrap().sha256
}

fn migrate(runs: &Utf8PathBuf, id: &str) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_qcg"))
        .args(["runs", "migrate-step-budget", "--runs-dir"])
        .arg(runs)
        .arg(id)
        .env("PROVIDERS", runs.join("missing-providers.toml"))
        .env("AUTO_GC", "false")
        .output()
        .unwrap()
}

fn migrate_idempotency_index(runs: &Utf8PathBuf) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_qcg"))
        .args(["runs", "migrate-idempotency-index", "--runs-dir"])
        .arg(runs)
        .arg("--json")
        .env("PROVIDERS", runs.join("missing-providers.toml"))
        .env("AUTO_GC", "false")
        .output()
        .unwrap()
}

fn read_journal(path: &Utf8PathBuf) -> Vec<Value> {
    engine::read_journal_values(path, engine::JournalLimits::default())
        .unwrap()
        .events
}

#[test]
fn converts_exact_legacy_history_with_resume_and_reports_noop() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-migrate-resume-{}", uuid::Uuid::now_v7()));
    let runs = root.join("runs");
    let id = "legacy-run";
    let sha = contract_sha256();
    let journal = write_legacy_run(
        &runs,
        id,
        &[
            legacy_started(1, id, &sha),
            step(2, id, "a"),
            charge(3, id, "a", 1),
            step(4, id, "b"),
            charge(5, id, "b", 1),
            legacy_resumed(6, id),
            step(7, id, "c"),
            charge(8, id, "c", 1),
            finished(9, id),
        ],
    );
    let before = std::fs::read(&journal).unwrap();

    let output = migrate(&runs, id);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let events = read_journal(&journal);
    assert_eq!(events[0]["step_budget_baseline"]["used"], 0);
    assert_eq!(events[0]["step_budget_baseline"]["charged"], 0);
    assert_eq!(events[5]["step_budget_baseline"]["used"], 2);
    assert_eq!(events[5]["step_budget_baseline"]["charged"], 2);
    engine::RunState::fold_values(&events).unwrap();
    assert_ne!(std::fs::read(&journal).unwrap(), before);

    let again = migrate(&runs, id);
    assert!(
        again.status.success(),
        "{}",
        String::from_utf8_lossy(&again.stderr)
    );
    assert!(
        String::from_utf8(again.stdout)
            .unwrap()
            .contains("unchanged")
    );

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn refuses_ambiguous_history_without_file_modification() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-migrate-refused-{}", uuid::Uuid::now_v7()));
    let runs = root.join("runs");
    let id = "ambiguous-run";
    let sha = contract_sha256();
    let journal = write_legacy_run(
        &runs,
        id,
        &[
            legacy_started(1, id, &sha),
            step(2, id, "a"),
            // No charge record: the ledger cannot be proved exactly.
            finished(3, id),
        ],
    );
    let before = std::fs::read(&journal).unwrap();

    let output = migrate(&runs, id);
    assert!(!output.status.success());
    assert_eq!(std::fs::read(&journal).unwrap(), before);

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn idempotency_index_command_reports_conversion_and_noop() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-migrate-idempotency-{}", uuid::Uuid::now_v7()));
    let runs = root.join("runs");
    std::fs::create_dir_all(&runs).unwrap();

    let first = migrate_idempotency_index(&runs);
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&first.stdout).unwrap(),
        json!({"converted": true})
    );
    assert_eq!(
        std::fs::read(runs.join("idempotency/.expiry-complete")).unwrap(),
        b"2"
    );

    let again = migrate_idempotency_index(&runs);
    assert!(
        again.status.success(),
        "{}",
        String::from_utf8_lossy(&again.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&again.stdout).unwrap(),
        json!({"converted": false})
    );
    std::fs::remove_dir_all(root).unwrap();
}
