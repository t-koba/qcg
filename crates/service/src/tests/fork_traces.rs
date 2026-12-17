use super::support::{TempGuard, temp_run_dir, test_service, wait_for_terminal_snapshot};
use crate::{read_journal_events, run_meta_dir};
use api::ForkStatePatch;
use camino::{Utf8Path, Utf8PathBuf};
use contract::ReadIdentity;
use engine::{JournalLimits, RunState};
use serde_json::{Value, json};

const TRACES: &str = ".dependency-traces.jsonl";

async fn source(root: &Utf8Path) -> Utf8PathBuf {
    let package = root.join("generators/trace-test");
    std::fs::create_dir_all(&package).unwrap();
    std::fs::write(
        package.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "trace-test"
name = "Trace fork test"
version = "0.1.0"
[[flow]]
id = "render"
type = "render"
[flow.params]
template = "data.j2"
output_file = "data.json"
[[flow]]
id = "node"
type = "check.format"
needs = ["render"]
[flow.params]
source = "data.json"
content = "json"
[[flow]]
id = "later"
type = "check.format"
needs = ["node"]
[flow.params]
source = "data.json"
content = "json"
[permissions]
fs_read = ["workspace"]
fs_write = ["workspace"]
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
[permissions.containers]
enabled = false
"#,
    )
    .unwrap();
    std::fs::write(package.join("data.j2"), "{}").unwrap();
    let service = test_service(vec![root.join("generators")], root.join("runs"));
    let id = service
        .start_run(api::StartRun {
            generator_id: "trace-test".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        wait_for_terminal_snapshot(&service, &id).await.state,
        api::RunStatus::Succeeded
    );
    service.shutdown_active_runs().await.unwrap();
    root.join("runs").join(id)
}

fn cutoff(source: &Utf8Path) -> u64 {
    read_journal_events(source)
        .unwrap()
        .iter()
        .find(|event| event["t"] == "step_finished" && event["node"] == "node")
        .unwrap()["seq"]
        .as_u64()
        .unwrap()
}

fn journal_events(run_dir: &Utf8Path) -> Vec<Value> {
    engine::read_journal_values(
        &run_meta_dir(run_dir).join("journal.jsonl"),
        JournalLimits::default(),
    )
    .unwrap()
    .events
}

fn fork(source: &Utf8Path, target: &Utf8Path) {
    crate::run_dirs::prepare_checkpoint_fork(
        source,
        "source",
        target,
        "child",
        cutoff(source),
        &ForkStatePatch::default(),
    )
    .unwrap();
    let events = journal_events(target);
    let state = RunState::fold_values(&events).unwrap();
    assert!(matches!(
        state.nodes.get(&model::NodePath::root("node")),
        Some(engine::NodeOutcome::Success { .. })
    ));
    assert!(!state.nodes.contains_key(&model::NodePath::root("later")));
    assert_eq!(events.last().unwrap()["t"], "run_forked");
}

fn records(dir: &Utf8Path) -> Vec<Value> {
    engine::read_journal_values(&run_meta_dir(dir).join(TRACES), JournalLimits::default())
        .unwrap()
        .events
}

#[tokio::test]
async fn fork_traces_follow_journal_and_exclude_later_records() {
    let root = temp_run_dir("fork-traces-later");
    let _guard = TempGuard(root.clone());
    let source = source(&root).await;
    // A later observation is outside this checkpoint and cannot change the
    // child's sequence allocation or the durable trace projection.
    let events = read_journal_events(&source).unwrap();
    let source_outcome = events
        .iter()
        .find(|event| event["t"] == "step_finished" && event["node"] == "node")
        .unwrap();
    let last_seq = events.last().unwrap()["seq"].as_u64().unwrap();
    let later_observation = json!({
        "t":"llm_chunk", "seq":last_seq + 1, "run_id":"source", "text":"later"
    });
    std::fs::write(
        run_meta_dir(&source).join("audit.jsonl"),
        format!("{later_observation}\n"),
    )
    .unwrap();
    let target = root.join("child");
    fork(&source, &target);
    let target_events = journal_events(&target);
    let outcome = target_events
        .iter()
        .find(|event| event["t"] == "step_finished" && event["node"] == "node")
        .unwrap();
    let target_seq = outcome["seq"].as_u64().unwrap();
    let source_position = events
        .iter()
        .position(|event| event == source_outcome)
        .unwrap();
    assert_eq!(target_seq, source_position as u64 + 1);
    assert_eq!(outcome["run_id"], "child");
    assert_eq!(outcome["trace_id"], api::trace_id_for_run("child"));
    assert_eq!(outcome["span_id"], api::span_id_for_seq(target_seq));
    assert!(source_outcome.get("parent_span_id").is_some());
    assert_eq!(
        outcome["parent_span_id"],
        api::span_id_for_scope("child", "step:node")
    );
    let traces = records(&target);
    assert!(traces.iter().all(|record| record["owner"] != "later"));
    let trace = traces
        .iter()
        .find(|record| record["owner"] == "node")
        .unwrap();
    assert_eq!(trace["seq"], target_seq);
    let ReadIdentity::Digest(digest) = ReadIdentity::of(Some(outcome)) else {
        panic!("digest")
    };
    assert_eq!(trace["event_digest"], json!(digest));
    assert_ne!(
        trace["record_digest"],
        records(&source)
            .iter()
            .find(|record| record["owner"] == "node")
            .unwrap()["record_digest"]
    );
    assert!(!run_meta_dir(&target).join("audit.jsonl").exists());
    let cache = std::fs::read_to_string(run_meta_dir(&target).join("state.json")).unwrap();
    assert!(!cache.contains("private-node"));
    assert!(!cache.contains("event_digest"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(
            std::fs::metadata(run_meta_dir(&target).join(TRACES))
                .unwrap()
                .permissions()
                .mode()
                & 0o7777,
            0o600
        );
    }
}

#[tokio::test]
async fn checkpoint_fork_rejects_malformed_source_sequences_without_leaving_a_child() {
    let root = temp_run_dir("fork-malformed-sequences");
    let _guard = TempGuard(root.clone());
    let source = source(&root).await;
    let source_meta = run_meta_dir(&source);
    let journal_path = source_meta.join("journal.jsonl");
    let audit_path = source_meta.join("audit.jsonl");
    let original_journal = std::fs::read_to_string(&journal_path).unwrap();
    let original_audit = std::fs::read(&audit_path).ok();
    let events = read_journal_events(&source).unwrap();
    let first_seq = events.first().unwrap()["seq"].as_u64().unwrap();
    let last_seq = events.last().unwrap()["seq"].as_u64().unwrap();
    let checkpoint_seq = cutoff(&source);
    let malformed = [
        (
            "cross-stream-duplicate",
            None,
            Some(format!("{}\n", json!({"t":"llm_chunk", "seq":first_seq}))),
        ),
        (
            "audit-out-of-order",
            None,
            Some(format!(
                "{}\n{}\n",
                json!({"t":"llm_chunk", "seq":last_seq + 2}),
                json!({"t":"llm_chunk", "seq":last_seq + 1})
            )),
        ),
        (
            "durable-duplicate",
            Some(format!(
                "{}{}{}\n{}\n",
                original_journal,
                if original_journal.ends_with('\n') {
                    ""
                } else {
                    "\n"
                },
                json!({"t":"run_event", "seq":last_seq + 1}),
                json!({"t":"run_event", "seq":last_seq + 1})
            )),
            None,
        ),
        (
            "durable-out-of-order",
            Some(format!(
                "{}{}{}\n{}\n",
                original_journal,
                if original_journal.ends_with('\n') {
                    ""
                } else {
                    "\n"
                },
                json!({"t":"run_event", "seq":last_seq + 2}),
                json!({"t":"run_event", "seq":last_seq + 1})
            )),
            None,
        ),
    ];

    for (name, journal, audit) in malformed {
        std::fs::write(&journal_path, &original_journal).unwrap();
        match &original_audit {
            Some(bytes) => std::fs::write(&audit_path, bytes).unwrap(),
            None => {
                let _ = std::fs::remove_file(&audit_path);
            }
        }
        if let Some(journal) = journal {
            std::fs::write(&journal_path, journal).unwrap();
        }
        if let Some(audit) = audit {
            std::fs::write(&audit_path, audit).unwrap();
        }
        let target_id = format!("child-{name}");
        let target = root.join(&target_id);
        assert!(
            crate::run_dirs::prepare_checkpoint_fork(
                &source,
                "source",
                &target,
                &target_id,
                checkpoint_seq,
                &ForkStatePatch::default(),
            )
            .is_err(),
            "{name}"
        );
        assert!(!target.exists(), "partial fork survived {name}");
    }
}

#[tokio::test]
async fn fork_traces_unavailable_evidence_never_changes_ordinary_fork() {
    for mode in [
        "missing",
        "corrupt",
        "duplicate",
        "incomplete",
        "audit_only",
        "write_failure",
        "permissive",
    ] {
        let root = temp_run_dir(&format!("fork-traces-{mode}"));
        let _guard = TempGuard(root.clone());
        let source = source(&root).await;
        let cutoff = cutoff(&source);
        let mut fork_cutoff = cutoff;
        let trace_path = run_meta_dir(&source).join(TRACES);
        match mode {
            "missing" => std::fs::remove_file(&trace_path).unwrap(),
            "corrupt" => std::fs::write(&trace_path, b"bad-json\n").unwrap(),
            "duplicate" => {
                let original = std::fs::read_to_string(&trace_path).unwrap();
                std::fs::write(&trace_path, format!("{original}{original}")).unwrap();
            }
            "incomplete" => {
                let mut traces = records(&source);
                traces[0]["complete"] = json!(false);
                std::fs::write(
                    &trace_path,
                    traces
                        .iter()
                        .map(|trace| format!("{trace}\n"))
                        .collect::<String>(),
                )
                .unwrap();
            }
            "audit_only" => {
                let mut events = read_journal_events(&source).unwrap();
                let index = events
                    .iter()
                    .position(|event| event["seq"] == cutoff)
                    .unwrap();
                let event = events.remove(index);
                fork_cutoff = events.last().unwrap()["seq"].as_u64().unwrap();
                std::fs::write(
                    run_meta_dir(&source).join("audit.jsonl"),
                    format!("{event}\n"),
                )
                .unwrap();
                let journal = events
                    .iter()
                    .map(|event| format!("{event}\n"))
                    .collect::<String>();
                std::fs::write(run_meta_dir(&source).join("journal.jsonl"), journal).unwrap();
            }
            "permissive" => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt as _;
                    std::fs::set_permissions(&trace_path, std::fs::Permissions::from_mode(0o644))
                        .unwrap();
                }
                #[cfg(not(unix))]
                continue;
            }
            "write_failure" => {}
            _ => unreachable!(),
        }
        let target = root.join("child");
        if mode == "write_failure" {
            // Existing private-path obstruction is an optional publication
            // failure, not an ordinary target journal/workspace failure.
            std::fs::create_dir_all(run_meta_dir(&target).join(TRACES)).unwrap();
        }
        crate::run_dirs::prepare_checkpoint_fork(
            &source,
            "source",
            &target,
            "child",
            fork_cutoff,
            &ForkStatePatch::default(),
        )
        .unwrap();
        assert!(!run_meta_dir(&target).join(TRACES).is_file(), "{mode}");
        let state = RunState::fold_journal(&run_meta_dir(&target).join("journal.jsonl")).unwrap();
        if mode != "audit_only" {
            assert!(
                matches!(
                    state.nodes.get(&model::NodePath::root("node")),
                    Some(engine::NodeOutcome::Success { .. })
                ),
                "{mode}"
            );
        }
        assert_eq!(journal_events(&target).last().unwrap()["t"], "run_forked");
        assert!(
            std::fs::read_dir(run_meta_dir(&target))
                .unwrap()
                .all(|entry| !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .contains(".part-"))
        );
    }
}
