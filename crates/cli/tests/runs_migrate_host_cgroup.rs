#![cfg(target_os = "linux")]

use camino::Utf8PathBuf;
use serde_json::{Value, json};
use std::process::Command;

fn fixture(id: &str, binding: &[u8]) -> (Utf8PathBuf, Utf8PathBuf, Utf8PathBuf) {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-migrate-host-cgroup-{}", uuid::Uuid::now_v7()));
    let runs = root.join("runs");
    let meta = runs.join(id).join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    std::fs::write(meta.join("journal.jsonl"), b"").unwrap();
    let path = meta.join(policy::HOST_CGROUP_BINDING_FILE);
    std::fs::write(&path, binding).unwrap();
    (root, runs, meta)
}

fn legacy_binding(id: &str) -> Value {
    let nonce = "a".repeat(32);
    let parent = "/sys/fs/cgroup/qcg-test-parent";
    let run_root = format!("{parent}/{}", policy::run_root_name(id, &nonce));
    json!({
        "version": 1,
        "run_id": id,
        "nonce": nonce,
        "delegated_parent": parent,
        "run_root": run_root,
        "boot_id": "test-boot",
        "cleaned": false,
        "empty_confirmed": false,
    })
}

fn migrate(runs: &Utf8PathBuf, id: &str) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_qcg"))
        .args(["runs", "migrate-host-cgroup", "--runs-dir"])
        .arg(runs)
        .arg(id)
        .arg("--json")
        .env("PROVIDERS", runs.join("missing-providers.toml"))
        .env("AUTO_GC", "false")
        .output()
        .unwrap()
}

#[test]
fn explicit_migration_converts_v1_and_is_idempotent() {
    let id = "legacy-run";
    let mut record = legacy_binding(id);
    record["cleaned"] = json!(true);
    record["empty_confirmed"] = json!(true);
    let legacy = serde_json::to_vec(&record).unwrap();
    let (root, runs, meta) = fixture(id, &legacy);
    let binding_path = meta.join(policy::HOST_CGROUP_BINDING_FILE);

    assert!(engine::host_cgroup::load_host_binding(&meta).is_err());
    assert_eq!(std::fs::read(&binding_path).unwrap(), legacy);

    let first = migrate(&runs, id);
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&first.stdout).unwrap(),
        json!({"id": id, "converted": true})
    );
    let binding = engine::host_cgroup::load_host_binding(&meta)
        .unwrap()
        .unwrap();
    assert_eq!(binding.version, policy::HOST_CGROUP_BINDING_VERSION);
    assert!(!binding.prepared);
    assert!(binding.scope().is_some());
    assert!(binding.cleaned && binding.empty_confirmed);
    let current = std::fs::read(&binding_path).unwrap();

    let again = migrate(&runs, id);
    assert!(
        again.status.success(),
        "{}",
        String::from_utf8_lossy(&again.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&again.stdout).unwrap(),
        json!({"id": id, "converted": false})
    );
    assert_eq!(std::fs::read(&binding_path).unwrap(), current);

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn explicit_false_prepared_v1_is_migrated_but_not_runtime_read() {
    let id = "legacy-prepared-false";
    let mut record = legacy_binding(id);
    record["prepared"] = json!(false);
    let legacy = serde_json::to_vec(&record).unwrap();
    let (root, runs, meta) = fixture(id, &legacy);
    let binding_path = meta.join(policy::HOST_CGROUP_BINDING_FILE);

    assert!(engine::host_cgroup::load_host_binding(&meta).is_err());
    assert_eq!(std::fs::read(&binding_path).unwrap(), legacy);
    let output = migrate(&runs, id);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        json!({"id": id, "converted": true})
    );
    let binding = engine::host_cgroup::load_host_binding(&meta)
        .unwrap()
        .unwrap();
    assert_eq!(binding.version, policy::HOST_CGROUP_BINDING_VERSION);
    assert!(!binding.prepared);

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn ambiguous_and_prepared_records_are_refused_without_rewrite() {
    let id = "legacy-run";
    let base = String::from_utf8(serde_json::to_vec(&legacy_binding(id)).unwrap()).unwrap();
    let duplicate = base.replacen(
        &format!("\"run_id\":\"{id}\""),
        &format!("\"run_id\":\"other\",\"run_id\":\"{id}\""),
        1,
    );
    assert_ne!(base, duplicate);
    let bytes = duplicate.into_bytes();
    let (root, runs, meta) = fixture(id, &bytes);
    let binding_path = meta.join(policy::HOST_CGROUP_BINDING_FILE);

    let output = migrate(&runs, id);
    assert!(!output.status.success());
    assert_eq!(std::fs::read(&binding_path).unwrap(), bytes);
    std::fs::remove_dir_all(root).unwrap();

    let id = "prepared-run";
    let mut prepared = legacy_binding(id);
    prepared["prepared"] = json!(true);
    let bytes = serde_json::to_vec(&prepared).unwrap();
    let (root, runs, meta) = fixture(id, &bytes);
    let binding_path = meta.join(policy::HOST_CGROUP_BINDING_FILE);
    let output = migrate(&runs, id);
    assert!(!output.status.success());
    assert_eq!(std::fs::read(&binding_path).unwrap(), bytes);
    std::fs::remove_dir_all(root).unwrap();
}
