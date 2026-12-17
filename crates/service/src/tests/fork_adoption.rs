use super::support::*;
use crate::*;
use api::{AnswerPayload, ApiError, ForkRun, ForkStatePatch, RunStatus, StartRun};
use camino::{Utf8Path, Utf8PathBuf};
use policy::DEFAULT_MAX_TRACKED_RUNS;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

fn write_history(meta: &Utf8Path, events: &[Value]) {
    let lines = events
        .iter()
        .map(|event| format!("{event}\n"))
        .collect::<String>();
    write_fixture_journal(meta, &lines);
}

#[tokio::test]
async fn failed_engine_terminal_is_reconciled_before_fork() {
    let root = temp_run_dir("failed-run-fork-without-restart");
    let _guard = TempGuard(root.clone());
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let runs = root.join("runs");
    let service = test_service(vec![generators], runs.clone());
    let source_id = service
        .start_run(StartRun {
            generator_id: "out-of-contract-reject".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("failing source should start");
    assert_eq!(
        wait_for_terminal_snapshot(&service, &source_id).await.state,
        RunStatus::Failed
    );
    // The source is already terminal, so temporarily take and join its task.
    // Restore the finished handle so fork adoption still exercises the
    // service's completed-handle liveness check instead of an empty slot.
    let task_slot = {
        let runs = service.inner.runs.read().await;
        Arc::clone(
            &runs
                .get(&source_id)
                .expect("failed source record should remain available")
                .task,
        )
    };
    let mut task = task_slot
        .lock()
        .expect("source task slot should not be poisoned")
        .take()
        .expect("failed source task handle should remain in its slot");
    (&mut task)
        .await
        .expect("failed source task should exit normally");
    assert!(
        task_slot
            .lock()
            .expect("source task slot should not be poisoned")
            .replace(task)
            .is_none(),
        "no task should replace the joined source task"
    );
    let events = crate::summaries::read_journal_events(&runs.join(&source_id))
        .expect("source journal should be readable");
    let terminal_events = events
        .iter()
        .filter(|event| {
            event
                .get("t")
                .and_then(Value::as_str)
                .is_some_and(api::is_terminal_event_kind)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        terminal_events.len(),
        1,
        "source should have one terminal event"
    );
    assert_eq!(terminal_events[0]["t"], "run_finished");
    let run_started_seq = events
        .iter()
        .find(|event| event.get("t").and_then(Value::as_str) == Some("run_started"))
        .and_then(|event| event.get("seq").and_then(Value::as_u64))
        .expect("source should have started the engine");
    let fork_id = service
        .fork_run(
            &source_id,
            ForkRun {
                at_seq: run_started_seq,
                state_patch: ForkStatePatch::default(),
                ..Default::default()
            },
        )
        .await
        .expect("failed run should be forkable without restarting the service");
    assert_eq!(
        wait_for_terminal_snapshot(&service, &fork_id).await.state,
        RunStatus::Failed
    );
}

#[tokio::test]
async fn fork_inherits_exact_step_charges_and_enforces_remaining_limit() {
    let root = temp_run_dir("fork-inherited-step-budget");
    let _guard = TempGuard(root.clone());
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator directory should be created");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "generator"
version = "0.1.0"

[budget]
max_steps = 5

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
id = "first"
type = "write"
[flow.params]
output_file = "first.txt"
content = "first"

[[flow]]
id = "second"
needs = ["first"]
type = "write"
[flow.params]
output_file = "second.txt"
content = "second"

[[flow]]
id = "ask"
needs = ["second"]
type = "ask_user"
[flow.params]
content = "Continue?"
options = ["yes"]

[[flow]]
id = "third"
needs = ["ask"]
type = "write"
[flow.params]
output_file = "third.txt"
content = "third"

[[flow]]
id = "fourth"
needs = ["third"]
type = "write"
[flow.params]
output_file = "fourth.txt"
content = "fourth"
"#,
    )
    .expect("generator manifest should be written");
    let service = test_service(vec![root], runs.clone());
    let source = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            ..Default::default()
        })
        .await
        .expect("source run should start");
    wait_for_snapshot(&service, &source, RunStatus::Waiting).await;

    let source_dir = runs.join(&source);
    let source_events = read_journal_events(&source_dir).expect("source journal should read");
    let source_state = engine::RunState::fold_values(&source_events).expect("source should fold");
    assert_eq!(source_state.budget.budget_charged, 3);
    assert_eq!(source_state.budget.step_budget_seed, Some(0));
    assert_eq!(source_state.budget.step_budget_charged_at_seed, Some(0));
    let waiting_seq = source_events
        .iter()
        .find(|event| event.get("t").and_then(Value::as_str) == Some("run_waiting"))
        .and_then(|event| event.get("seq").and_then(Value::as_u64))
        .expect("source waiting checkpoint should exist");

    let fork = service
        .fork_run(
            &source,
            ForkRun {
                at_seq: waiting_seq,
                ..Default::default()
            },
        )
        .await
        .expect("fork should inherit the checkpoint budget");
    let waiting = wait_for_snapshot(&service, &fork, RunStatus::Waiting).await;
    let fork_dir = runs.join(&fork);
    let inherited = engine::RunState::fold_values(
        &read_journal_events(&fork_dir).expect("fork journal should read"),
    )
    .expect("fork should fold");
    assert_eq!(inherited.budget.budget_charged, 3);
    assert_eq!(inherited.budget.step_budget_seed, Some(0));
    assert_eq!(inherited.budget.step_budget_charged_at_seed, Some(0));

    service
        .answer(
            fork.clone(),
            waiting.question.expect("fork question should exist").id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("yes"))]),
            },
        )
        .await
        .expect("fork answer should be accepted");
    assert_eq!(
        wait_for_terminal_snapshot(&service, &fork).await.state,
        RunStatus::Failed,
        "the fork should fail before executing beyond its inherited allowance"
    );
    let events = read_journal_events(&fork_dir).expect("settled fork journal should read");
    let state = engine::RunState::fold_values(&events).expect("settled fork should fold");
    assert_eq!(state.budget.budget_charged, 5);
    let exhausted = service
        .snapshot(fork)
        .await
        .expect("failed fork snapshot should exist");
    let reason = exhausted.step_summaries["fourth"]
        .reason
        .as_ref()
        .expect("over-budget step should retain its failure reason");
    assert_eq!(
        exhausted.step_summaries["third"].status,
        api::StepSummaryStatus::Success
    );
    assert_eq!(
        exhausted.step_summaries["fourth"].status,
        api::StepSummaryStatus::Failed
    );
    assert!(
        reason
            .message
            .contains("global step budget exceeded: 5 >= 5")
    );
}

#[tokio::test]
async fn terminal_fork_checks_current_source_operations_before_copy() {
    for mode in [RunStoreMode::Exclusive, RunStoreMode::SharedFilesystem] {
        let root = temp_run_dir("fork-terminal-inflight");
        let _guard = TempGuard(root.clone());
        let generators =
            Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
        let runs = root.join("runs");
        let service = LocalService::with_generator_roots_policy_and_store_mode(
            vec![generators],
            runs.clone(),
            None,
            policy::DEFAULT_MAX_ACTIVE_RUNS,
            DEFAULT_MAX_TRACKED_RUNS,
            mode,
            ServiceDeploymentPolicy::default(),
        )
        .unwrap();
        for policy in [None, Some("fail"), Some("repeat")] {
            let source = service
                .start_run(StartRun {
                    generator_id: "ask-user".into(),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_snapshot(&service, &source, RunStatus::Waiting).await;
            let source_dir = runs.join(&source);
            wait_for_free_execution_lease(&source_dir).await;
            let at_seq = latest_event_seq(&source_dir, "run_waiting");
            // Simulate a later external operation followed by failure, leaving
            // the service's preloaded source record stale at Waiting.
            let lease = crate::run_dirs::try_lock_run_execution(&source_dir)
                .unwrap()
                .unwrap();
            let writer = engine::JournalWriter::create(
                &run_meta_dir(&source_dir).join("journal.jsonl"),
                &source,
                false,
                None,
            )
            .unwrap();
            if let Some(policy) = policy {
                writer.event("operation_started", json!({
                    "operation_id": "unresolved-fork-operation", "operation_digest": "digest",
                    "invocation_id": "invocation", "node": "external", "kind": "command",
                    "target": "fixture", "on_indeterminate": policy,
                })).unwrap();
            }
            writer
                .event("run_error", json!({"error": "fixture failure"}))
                .unwrap();
            drop(writer);
            drop(lease);
            let before = read_journal_events(&source_dir).unwrap();
            let state = engine::RunState::fold_values(&before).unwrap();
            assert_eq!(state.terminal, Some(engine::TerminalState::Failed));
            assert!(before.last().unwrap()["seq"].as_u64().unwrap() > at_seq);
            let child = format!("fork-{}", policy.unwrap_or("no-started"));
            let result = service
                .fork_run_with_id(
                    &source,
                    ForkRun {
                        at_seq,
                        ..Default::default()
                    },
                    Some(child.clone()),
                )
                .await;
            if policy == Some("fail") {
                let error =
                    result.expect_err("unresolved source must refuse an earlier checkpoint");
                assert!(
                    error.to_string().contains("unresolved-fork-operation"),
                    "{error}"
                );
                assert!(error.to_string().contains("remains Started"), "{error}");
                assert!(
                    !runs.join(&child).exists(),
                    "refusal must precede child creation"
                );
                assert!(!service.inner.runs.read().await.contains_key(&child));
            } else {
                assert_eq!(result.unwrap(), child);
                wait_for_snapshot(&service, &child, RunStatus::Waiting).await;
                service.cancel(child).await.unwrap();
            }
            assert_eq!(read_journal_events(&source_dir).unwrap(), before);
        }
    }
}

#[tokio::test]
async fn journal_order_wins_restart_and_fork_continue_v2() {
    // E06 end to end: z_first writes v1, a_second overwrites v2 (same
    // path), then a question suspends. Answering, restarting, and
    // forking must all continue with v2: journal order decides, never
    // node-name order.
    let root = temp_run_dir("e06-v2-chain");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator directory should be created");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "e06-chain"
name = "E06 Chain"
version = "0.1.0"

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
id = "z_first"
type = "write"
[flow.params]
output_file = "out.txt"
content = "v1"
[[flow]]
id = "a_second"
type = "write"
needs = ["z_first"]
[flow.params]
output_file = "out.txt"
content = "v2"
[[flow]]
id = "ask"
type = "ask_user"
needs = ["a_second"]
[flow.params]
content = "Continue?"
options = ["yes"]"#,
    )
    .expect("generator manifest should be written");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let waiting = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
    let question = waiting.question.expect("run should expose its question");
    let run_dir = runs.join(&id);
    let workspace_file = run_dir.join("workspace").join("out.txt");
    assert_eq!(
        std::fs::read_to_string(&workspace_file).expect("workspace file"),
        "v2",
        "journal order must project v2 before the question"
    );
    // Fork from the waiting checkpoint before answering.
    let waiting_seq = crate::summaries::read_journal_events(&run_dir)
        .expect("journal should read")
        .iter()
        .filter_map(|event| {
            (event.get("t").and_then(Value::as_str) == Some("run_waiting"))
                .then(|| event.get("seq").and_then(Value::as_u64))
                .flatten()
        })
        .max()
        .expect("waiting checkpoint should exist");
    let fork_id = service
        .fork_run(
            &id,
            ForkRun {
                at_seq: waiting_seq,
                state_patch: ForkStatePatch::default(),
                ..Default::default()
            },
        )
        .await
        .expect("fork should succeed");
    let fork_waiting = wait_for_snapshot(&service, &fork_id, RunStatus::Waiting).await;
    service
        .answer(
            fork_id.clone(),
            fork_waiting
                .question
                .expect("fork should expose its question")
                .id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("yes"))]),
            },
        )
        .await
        .expect("fork answer should be accepted");
    // Answer the source run too.
    service
        .answer(
            id.clone(),
            question.id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("yes"))]),
            },
        )
        .await
        .expect("answer should be accepted");
    assert_eq!(
        wait_for_terminal_snapshot(&service, &id).await.state,
        RunStatus::Succeeded
    );
    assert_eq!(
        std::fs::read_to_string(&workspace_file).expect("workspace file"),
        "v2",
        "answering must not roll the workspace back to v1"
    );
    // Restart: rebuild the service on the same store and confirm the
    // settled run still projects v2.
    drop(service);
    wait_for_runs_store_release(&runs).await;
    let rebuilt = test_service(vec![root.clone()], runs.clone());
    assert_eq!(
        std::fs::read_to_string(&workspace_file).expect("workspace file"),
        "v2",
        "restart must keep projecting v2"
    );
    assert_eq!(
        wait_for_terminal_snapshot(&rebuilt, &fork_id).await.state,
        RunStatus::Succeeded,
        "the fork must converge without re-running finished steps"
    );
    let fork_workspace = runs.join(&fork_id).join("workspace").join("out.txt");
    assert_eq!(
        std::fs::read_to_string(&fork_workspace).expect("fork workspace file"),
        "v2",
        "the fork must continue with v2, not v1"
    );
    drop(rebuilt);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn a_late_spawn_for_a_nonqueued_run_releases_its_lease_and_store() {
    async fn join_driver(task: &Mutex<Option<tokio::task::JoinHandle<()>>>) {
        let mut handle = task
            .lock()
            .unwrap()
            .take()
            .expect("driver should be installed");
        (&mut handle).await.expect("driver should exit normally");
        assert!(task.lock().unwrap().replace(handle).is_none());
    }

    // Model a duplicate answer/adoption/requeue request delayed until the
    // winning driver has exited. Both suspension and terminal settlement
    // remove the run from queue_head; waiting for it again can never finish.
    for settled in [false, true] {
        let root = temp_run_dir("late-spawn-release");
        let _guard = TempGuard(root.clone());
        let runs = root.join("runs");
        let generators =
            Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
        let service = test_service(vec![generators], runs.clone());
        let id = service
            .start_run(StartRun {
                generator_id: "ask-user".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let waiting = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
        let record = service.inner.runs.read().await.get(&id).unwrap().clone();
        join_driver(&record.task).await;
        // Capture before the answer, as a real racing spawn does. Do not
        // manufacture newer answer maps or a fresh admission snapshot.
        let delayed = crate::lifecycle::SpawnRun {
            run_id: id.clone(),
            contract: record.contract,
            inputs: record.inputs,
            run_dir: record.run_dir.clone(),
            events: record.events,
            answers: record.answers,
            confirmations: record.confirmations,
            journal_snapshot: None,
            cancellation: record.cancellation,
            task: record.task.clone(),
        };
        if settled {
            service
                .answer(
                    id.clone(),
                    waiting.question.unwrap().id,
                    AnswerPayload {
                        values: BTreeMap::from([("answer".into(), json!("brief"))]),
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                wait_for_terminal_snapshot(&service, &id).await.state,
                RunStatus::Succeeded
            );
            join_driver(&record.task).await;
        }
        let expected = if settled {
            RunStatus::Succeeded
        } else {
            RunStatus::Waiting
        };
        let journal = crate::summaries::run_meta_dir(&record.run_dir).join("journal.jsonl");
        let before = std::fs::read(&journal).unwrap();
        service.clone().spawn_engine_run(delayed).await;
        // The spawn has already acquired its lease before returning. This
        // probe cannot succeed until the obsolete driver really drops it.
        wait_for_run_execution_lease(&record.run_dir).await;
        join_driver(&record.task).await;
        assert_eq!(service.inner.runs.read().await[&id].state, expected);
        assert_eq!(
            std::fs::read(&journal).unwrap(),
            before,
            "no replay or settlement"
        );
        let weak = Arc::downgrade(&service.inner);
        drop(service);
        wait_for_runs_store_release(&runs).await;
        assert!(
            weak.upgrade().is_none(),
            "no executor should retain the service"
        );
    }
}

#[tokio::test]
async fn adopting_an_orphaned_run_restores_its_pending_question() {
    // E03: a disk adopt must fold the journal so accepted answers and
    // the pending prompt survive instead of being reset to Queued.
    let root = temp_run_dir("adopt-pending-question");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator directory should be created");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "adopt-pending"
name = "Adopt Pending"
version = "0.1.0"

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
id = "ask"
type = "ask_user"
[flow.params]
content = "Continue?"
options = ["yes"]"#,
    )
    .expect("generator manifest should be written");
    let service = test_service(vec![root], runs.clone());
    let request = || StartRun {
        generator_id: "generator".into(),
        inputs: BTreeMap::new(),
        ..Default::default()
    };
    let reserved = "generator-adopt-1".to_string();
    let id = service
        .start_run_with_id(request(), Some(reserved.clone()))
        .await
        .expect("first start should win");
    let waiting = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
    let question = waiting.question.expect("run should expose its question");
    // Waiting is published before the original engine task releases its
    // execution lease. Wait for that release before evicting the record, so
    // adoption starts from a genuinely orphaned run instead of racing the
    // original driver.
    wait_for_run_execution_lease(&runs.join(&id)).await;
    service.inner.runs.write().await.remove(&id);
    let adopted = service
        .start_run_with_id(request(), Some(reserved))
        .await
        .expect("adoption should succeed");
    assert_eq!(adopted, id);
    let restored = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
    assert_eq!(
        restored
            .question
            .as_ref()
            .map(|question| question.id.as_str()),
        Some(question.id.as_str()),
        "the adopted record must keep the same pending question"
    );
    // The suspended engine task releases the execution lease just after
    // publishing Waiting; wait for that release instead of for a fixed span
    // of time, so the test does not depend on the machine's speed.
    wait_for_run_execution_lease(&runs.join(&id)).await;
    service
        .answer(
            id.clone(),
            question.id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("yes"))]),
            },
        )
        .await
        .expect("answer should resume the adopted run");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(terminal.state, RunStatus::Succeeded);
}

#[tokio::test]
async fn snapshot_displays_a_disk_only_waiting_run() {
    // E03: a run this process has not rehydrated (peer-owned, or removed
    // from memory before adoption) must still display its durable
    // pending question instead of an empty queued snapshot.
    let runs = temp_run_dir("disk-only-waiting");
    let _ = std::fs::remove_dir_all(&runs);
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let service = test_service(vec![generators], runs);
    let id = service
        .start_run(StartRun {
            generator_id: "ask-user".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("interactive run should start");
    let question = wait_for_snapshot(&service, &id, RunStatus::Waiting)
        .await
        .question
        .expect("run should have a pending question");
    service.inner.runs.write().await.remove(&id);
    let snapshot = service
        .snapshot(id.clone())
        .await
        .expect("disk-only snapshot should exist");
    assert_eq!(snapshot.state, RunStatus::Waiting);
    assert_eq!(
        snapshot.question.as_ref().map(|item| &item.id),
        Some(&question.id),
        "the durable pending question must survive without an in-memory record"
    );
    drop(service);
}

#[test]
fn adoption_snapshot_covers_seed_and_fork_inputs_without_second_read() {
    // E03: start/fork adoption performs exactly ONE journal read on the
    // normal path. `try_adopt_run_dir_with_snapshot` reads once and
    // folds once; its only second read is the conditional recheck taken
    // solely when the journal lacks this run's own admission (partial
    // fork/empty journal), never on the adopted path below. Every
    // downstream derivation (seed, fork inputs, HITL maps, queued
    // identity) is pure over `snapshot.events`. Proof by deletion: the
    // run directory is removed after adoption, so any second journal
    // I/O would fail and this test would turn red.
    let root = temp_run_dir("adopt-single-read");
    let _guard = TempGuard(root.clone());
    let contract = contract::Contract::load_with_operational_limits(
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators/ask-user"),
        &policy::OperationalLimits::default(),
    )
    .expect("fixture contract should load");
    let run_id = "adopt-single-read-1";
    let runs_dir = root.join("runs");
    std::fs::create_dir_all(&runs_dir).expect("runs directory should prepare");
    let run_dir = runs_dir.join(run_id);
    prepare_api_run_directory(&run_dir).expect("run directory should prepare");
    let (events, _) = broadcast::channel(8);
    let record = RunRecord {
        contract: contract.clone(),
        contract_sha256: contract.sha256.clone(),
        package_sha256: None,
        inputs: BTreeMap::new(),
        answers: BTreeMap::new(),
        confirmations: BTreeMap::new(),
        priority: 0,
        parent_run_id: None,
        preempted: false,
        state: RunStatus::Queued,
        run_dir: run_dir.clone(),
        artifacts: None,
        question: None,
        confirm: None,
        events,
        cancellation: CancellationToken::new(),
        scheduler_yield: CancellationToken::new(),
        task: Arc::new(Mutex::new(None)),
        queued_at: None,
        owner_id: String::new(),
        ephemeral: false,
        diagnostics: Vec::new(),
    };
    write_run_event(
        &record,
        "run_queued",
        json!({
            "run_id": run_id,
            "generator": "ask-user@0.1.0",
            "generator_path": contract.root,
            "contract_sha256": contract.sha256,
            "inputs": {},
            "answers": {},
            "confirmations": {},
            "schema_version": api::JOURNAL_SCHEMA_VERSION,
            "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
            "priority": 0,
            "parent_run_id": Value::Null,
        }),
    )
    .expect("queued event should append");
    // The single journal read on the normal path.
    let snapshot = crate::run_dirs::try_adopt_run_dir_with_snapshot(&run_dir, run_id)
        .expect("adopt check should succeed");
    assert!(snapshot.adopted, "the completed admission should adopt");
    assert!(
        !snapshot.events.is_empty(),
        "the snapshot should carry events"
    );
    assert!(
        snapshot.state.is_some(),
        "the snapshot should carry its fold"
    );
    let events_before = snapshot.events.clone();
    // Delete the journal: any re-read from disk now fails.
    std::fs::remove_dir_all(&run_dir).expect("run directory should be removable");
    assert!(
        !run_dir.exists(),
        "the journal must be gone for this proof to mean anything"
    );
    // Seed, fork inputs, HITL maps, and queued identity all derive from
    // the snapshot with zero journal I/O.
    let seed = crate::runs_api::seed_adopted_run_from_snapshot(
        &snapshot,
        &crate::runs_api::AdoptedRunIdentity {
            inputs: &BTreeMap::new(),
            contract_sha256: &contract.sha256,
            package_sha256: None,
            priority: 0,
            parent: None,
            answers: &BTreeMap::new(),
            confirmations: &BTreeMap::new(),
        },
    )
    .expect("snapshot seed should succeed without the journal")
    .expect("the adopted run should carry a seed");
    assert!(seed.answers.is_empty());
    assert!(seed.confirmations.is_empty());
    let fork_inputs = crate::runs_api::fork_checkpoint_inputs(&snapshot, &contract, run_id, 1)
        .expect("fork inputs should derive without the journal");
    assert!(
        fork_inputs.is_empty(),
        "empty inputs should resolve to empty"
    );
    let folded = engine::RunState::fold_values(&snapshot.events)
        .expect("the snapshot should fold without the journal");
    assert!(folded.answers.is_empty());
    assert!(folded.confirmations.is_empty());
    assert_eq!(folded.priority, 0);
    assert!(folded.parent_run_id.is_none());
    assert_eq!(
        snapshot.events, events_before,
        "derivations must not mutate the snapshot"
    );
}

#[tokio::test]
async fn adoption_refuses_mismatched_inputs() {
    // E03: adoption resumes the admitted identity only; different inputs
    // for the same reserved run id are refused.
    let root = temp_run_dir("adopt-inputs-mismatch");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator directory should be created");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Adopt Inputs"
version = "0.1.0"

[[inputs.stages]]
id = "basic"

[[inputs.stages.fields]]
id = "name"
required = true
type = "string"

[[flow]]
id = "ask"
type = "ask_user"

[flow.params]
content = "Continue?"
options = ["yes"]
"#,
    )
    .expect("generator manifest should be written");
    let service = test_service(vec![root], runs);
    let reserved = "generator-adopt-inputs-1".to_string();
    let request = |name: &str| StartRun {
        generator_id: "generator".into(),
        inputs: BTreeMap::from([("name".into(), json!(name))]),
        ..Default::default()
    };
    let id = service
        .start_run_with_id(request("first"), Some(reserved.clone()))
        .await
        .expect("first admission should succeed");
    wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
    service.inner.runs.write().await.remove(&id);
    let error = service
        .start_run_with_id(request("second"), Some(reserved.clone()))
        .await
        .expect_err("different inputs must not adopt the run");
    assert!(
        matches!(error, ApiError::Conflict { .. }),
        "mismatched adoption must be a conflict: {error}"
    );
    let adopted = service
        .start_run_with_id(request("first"), Some(reserved))
        .await
        .expect("identical inputs should adopt the run");
    assert_eq!(adopted, id);
    wait_for_snapshot(&service, &adopted, RunStatus::Waiting).await;
    // Answers are part of the admitted identity: a retry carrying
    // different answers for the same reserved run id is refused instead
    // of silently re-targeting the run (E03).
    let changed = StartRun {
        answers: BTreeMap::from([("name".into(), json!("changed"))]),
        ..request("first")
    };
    service.inner.runs.write().await.remove(&adopted);
    let error = service
        .start_run_with_id(changed, Some(adopted.clone()))
        .await
        .expect_err("changed answers must not adopt the run");
    assert!(
        matches!(error, ApiError::Conflict { .. }),
        "changed answers must be a conflict: {error}"
    );
    drop(service);
}

#[tokio::test]
async fn adoption_refuses_a_changed_contract_or_priority() {
    // E03: a different contract or priority for the same reserved run
    // id is a different admission and must not adopt the journal.
    let root = temp_run_dir("adopt-identity-mismatch");
    let _ = std::fs::remove_dir_all(&root);
    let write_manifest = |dir: &Utf8Path, id: &str, content: &str| {
        std::fs::create_dir_all(dir).expect("generator directory should be created");
        std::fs::write(
            dir.join(contract::MANIFEST_FILE),
            format!(
                r#"
[generator]
id = "{id}"
name = "Adopt {id}"
version = "0.1.0"

[[inputs.stages]]
id = "basic"

[[inputs.stages.fields]]
id = "name"
required = true
type = "string"

[[flow]]
id = "ask"
type = "ask_user"

[flow.params]
content = "{content}?"
options = ["yes"]
"#,
            ),
        )
        .expect("generator manifest should be written");
    };
    let primary = root.join("primary");
    let secondary = root.join("secondary");
    let runs = root.join("runs");
    write_manifest(&primary.join("generator"), "generator", "Continue");
    write_manifest(&secondary.join("generator2"), "generator2", "Proceed");
    let service = LocalService::with_generator_roots_policy_and_store_mode(
        vec![primary, secondary],
        runs,
        None,
        policy::DEFAULT_MAX_ACTIVE_RUNS,
        DEFAULT_MAX_TRACKED_RUNS,
        RunStoreMode::Exclusive,
        ServiceDeploymentPolicy::default(),
    )
    .expect("service should initialize");
    let reserved = "generator-adopt-identity-1".to_string();
    let request = |generator: &str| StartRun {
        generator_id: generator.into(),
        inputs: BTreeMap::from([("name".into(), json!("first"))]),
        ..Default::default()
    };
    let id = service
        .start_run_with_id(request("generator"), Some(reserved.clone()))
        .await
        .expect("first admission should succeed");
    wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
    service.inner.runs.write().await.remove(&id);
    let error = service
        .start_run_with_id(request("generator2"), Some(reserved.clone()))
        .await
        .expect_err("a different contract must not adopt the run");
    assert!(
        matches!(error, ApiError::Conflict { .. }),
        "contract mismatch must be a conflict: {error}"
    );
    let prioritized = StartRun {
        priority: Some(1),
        ..request("generator")
    };
    let error = service
        .start_run_with_id(prioritized, Some(reserved.clone()))
        .await
        .expect_err("a different priority must not adopt the run");
    assert!(
        error.to_string().contains("priority"),
        "priority mismatch must be named: {error}"
    );
    drop(service);
}

#[tokio::test]
async fn fork_adoption_requires_the_same_source() {
    // E03: re-admitting an adopted fork converges on the fork made from
    // the recorded source; a different source is refused.
    let runs = temp_run_dir("fork-adopt-source");
    let _ = std::fs::remove_dir_all(&runs);
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let service = test_service(vec![generators.clone()], runs.clone());
    let source = start_ask_user_and_answer(&service, "brief").await;
    let terminal = wait_for_terminal_snapshot(&service, &source).await;
    assert_eq!(terminal.state, RunStatus::Succeeded);
    let checkpoint = read_journal_string(&service, source.clone())
        .await
        .lines()
        .map(|line| {
            serde_json::from_str::<Value>(line).expect("test journal lines must parse strictly")
        })
        .filter(|event| event.get("t").and_then(Value::as_str) == Some("step_finished"))
        .filter_map(|event| event.get("seq").and_then(Value::as_u64))
        .max()
        .expect("source should have a finished step");
    let reserved = "ask-user-fork-adopt-1".to_string();
    let fork = service
        .fork_run_with_id(
            &source,
            ForkRun {
                at_seq: checkpoint,
                ..Default::default()
            },
            Some(reserved.clone()),
        )
        .await
        .expect("fork admission should succeed");
    service.inner.runs.write().await.remove(&fork);
    let adopted = service
        .fork_run_with_id(
            &source,
            ForkRun {
                at_seq: checkpoint,
                ..Default::default()
            },
            Some(reserved),
        )
        .await
        .expect("identical fork should adopt");
    assert_eq!(adopted, fork);
    // A fork id bound to another source must not be re-adopted.
    let other = start_ask_user_and_answer(&service, "brief").await;
    let terminal = wait_for_terminal_snapshot(&service, &other).await;
    assert_eq!(terminal.state, RunStatus::Succeeded);
    // The seed identity (contract, inputs, priority, parent) is
    // asserted directly against a fork journal so no engine timing can
    // hide a mismatch behind terminal convergence.
    let contract = contract::Contract::load_with_operational_limits(
        generators.join("ask-user"),
        &policy::OperationalLimits::default(),
    )
    .expect("contract loads");
    let fork_dir = runs.join("unit-fork");
    let fork_meta = crate::summaries::run_meta_dir(&fork_dir);
    std::fs::create_dir_all(&fork_meta).expect("fork meta");
    let event = json!({
        "t": "run_queued",
        "ts": "2026-01-01T00:00:00Z",
        "seq": 1,
        "run_id": "unit-fork",
        "trace_id": api::trace_id_for_run("unit-fork"),
        "span_id": api::span_id_for_seq(1),
        "generator": "ask-user@0.1.0",
        "generator_path": generators.join("ask-user").as_str(),
        "contract_sha256": contract.sha256,
        "inputs": {},
        "answers": {},
        "confirmations": {},

        "schema_version": api::JOURNAL_SCHEMA_VERSION,
        "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
        "retention_days": 0,
        "priority": 0,
        "parent_run_id": source,
        "effective_max_total_steps": 64,
        "effective_policy_origin": "unit-test",
    });
    write_fixture_journal(&fork_meta, &format!("{event}\n"));
    let empty = BTreeMap::new();
    // Single-read proof: materialize one snapshot, then seed purely
    // from it (no second journal read).
    let snapshot_events =
        crate::summaries::read_journal_events(&fork_dir).expect("fork journal should read");
    let snapshot_state =
        engine::RunState::fold_values(&snapshot_events).expect("fork journal should fold");
    let snapshot = crate::run_dirs::AdoptSnapshot {
        adopted: true,
        events: snapshot_events,
        state: Some(snapshot_state),
        cleanup: Vec::new(),
    };
    let seed =
        |inputs: &BTreeMap<String, Value>, sha: &str, priority: i32, parent: Option<&str>| {
            crate::runs_api::seed_adopted_run_from_snapshot(
                &snapshot,
                &crate::runs_api::AdoptedRunIdentity {
                    inputs,
                    contract_sha256: sha,
                    package_sha256: snapshot
                        .state
                        .as_ref()
                        .and_then(|s| s.package_sha256.as_deref()),
                    priority,
                    parent,
                    answers: &empty,
                    confirmations: &BTreeMap::new(),
                },
            )
        };
    assert!(
        seed(&empty, &contract.sha256, 0, Some(&source))
            .expect("matching identity should seed")
            .is_some(),
        "seed should exist"
    );
    for (label, inputs, sha, priority, parent) in [
        ("contract", &empty, "other-sha", 0, Some(source.as_str())),
        (
            "inputs",
            &BTreeMap::from([("extra".to_string(), json!(1))]),
            contract.sha256.as_str(),
            0,
            Some(source.as_str()),
        ),
        (
            "priority",
            &empty,
            contract.sha256.as_str(),
            1,
            Some(source.as_str()),
        ),
        (
            "parent",
            &empty,
            contract.sha256.as_str(),
            0,
            Some(other.as_str()),
        ),
    ] {
        let error = seed(inputs, sha, priority, parent)
            .expect_err(&format!("a {label} mismatch must conflict"));
        assert!(
            matches!(error, ApiError::Conflict { .. }),
            "a {label} mismatch must be a conflict: {error}"
        );
    }
    drop(service);
}

#[tokio::test]
async fn plain_start_cannot_adopt_a_fork_journal() {
    // E03: a reserved id admitted as a plain start must not adopt a
    // directory whose journal records a fork parent, even when every
    // other field agrees.
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let contract = contract::Contract::load_with_operational_limits(
        generators.join("ask-user"),
        &policy::OperationalLimits::default(),
    )
    .expect("contract loads");
    let runs = temp_run_dir("start-adopt-fork");
    let _ = std::fs::remove_dir_all(&runs);
    let fork_dir = runs.join("plain-adopt-1");
    let fork_meta = crate::summaries::run_meta_dir(&fork_dir);
    std::fs::create_dir_all(&fork_meta).expect("fork meta");
    let event = json!({
        "t": "run_queued",
        "ts": "2026-01-01T00:00:00Z",
        "seq": 1,
        "run_id": "plain-adopt-1",
        "trace_id": api::trace_id_for_run("plain-adopt-1"),
        "span_id": api::span_id_for_seq(1),
        "generator": "ask-user@0.1.0",
        "generator_path": generators.join("ask-user").as_str(),
        "contract_sha256": contract.sha256,
        "inputs": {},
        "answers": {},
        "confirmations": {},

        "schema_version": api::JOURNAL_SCHEMA_VERSION,
        "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
        "retention_days": 0,
        "priority": 0,
        "parent_run_id": "some-source",
        "effective_max_total_steps": 64,
        "effective_policy_origin": "unit-test",
    });
    write_fixture_journal(&fork_meta, &format!("{event}\n"));
    let empty = BTreeMap::new();
    let snapshot_events =
        crate::summaries::read_journal_events(&fork_dir).expect("fork journal should read");
    let snapshot_state =
        engine::RunState::fold_values(&snapshot_events).expect("fork journal should fold");
    let snapshot = crate::run_dirs::AdoptSnapshot {
        adopted: true,
        events: snapshot_events,
        state: Some(snapshot_state),
        cleanup: Vec::new(),
    };
    let error = crate::runs_api::seed_adopted_run_from_snapshot(
        &snapshot,
        &crate::runs_api::AdoptedRunIdentity {
            inputs: &empty,
            contract_sha256: &contract.sha256,
            package_sha256: None,
            priority: 0,
            parent: None,
            answers: &empty,
            confirmations: &BTreeMap::new(),
        },
    )
    .expect_err("a fork journal must not adopt as a plain start");
    assert!(
        matches!(error, ApiError::Conflict { .. }),
        "the fork hole must be a conflict: {error}"
    );
    let _ = std::fs::remove_dir_all(&runs);
}

#[tokio::test]
async fn adopted_seed_keeps_later_user_answers() {
    // E03: a retry replays the original request, so answers accepted
    // after admission must not turn the legitimate resume into a
    // conflict; the seed still carries them for the resumed engine.
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let contract = contract::Contract::load_with_operational_limits(
        generators.join("ask-user"),
        &policy::OperationalLimits::default(),
    )
    .expect("contract loads");
    let runs = temp_run_dir("adopt-later-answers");
    let _ = std::fs::remove_dir_all(&runs);
    let run_dir = runs.join("resume-1");
    let meta = crate::summaries::run_meta_dir(&run_dir);
    std::fs::create_dir_all(&meta).expect("meta");
    let queued = json!({
        "t": "run_queued",
        "ts": "2026-01-01T00:00:00Z",
        "seq": 1,
        "run_id": "resume-1",
        "trace_id": api::trace_id_for_run("resume-1"),
        "span_id": api::span_id_for_seq(1),
        "generator": "ask-user@0.1.0",
        "generator_path": generators.join("ask-user").as_str(),
        "contract_sha256": contract.sha256,
        "inputs": {},
        "answers": {},
        "confirmations": {},

        "schema_version": api::JOURNAL_SCHEMA_VERSION,
        "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
        "retention_days": 0,
        "priority": 0,
        "parent_run_id": null,
        "effective_max_total_steps": 64,
        "effective_policy_origin": "unit-test",
    });
    let answered = json!({
        "t": "user_answered",
        "ts": "2026-01-01T00:00:01Z",
        "seq": 2,
        "run_id": "resume-1",
        "trace_id": api::trace_id_for_run("resume-1"),
        "span_id": api::span_id_for_seq(2),
        "question_id": "q1",
        "values": {"answer": "yes"},
    });
    write_fixture_journal(&meta, &format!("{queued}\n{answered}\n"));
    let empty = BTreeMap::new();
    let snapshot_events =
        crate::summaries::read_journal_events(&run_dir).expect("journal should read");
    let snapshot_state =
        engine::RunState::fold_values(&snapshot_events).expect("journal should fold");
    let snapshot = crate::run_dirs::AdoptSnapshot {
        adopted: true,
        events: snapshot_events,
        state: Some(snapshot_state),
        cleanup: Vec::new(),
    };
    let seed = crate::runs_api::seed_adopted_run_from_snapshot(
        &snapshot,
        &crate::runs_api::AdoptedRunIdentity {
            inputs: &empty,
            contract_sha256: &contract.sha256,
            package_sha256: None,
            priority: 0,
            parent: None,
            answers: &empty,
            confirmations: &BTreeMap::new(),
        },
    )
    .expect("a legitimate resume must seed")
    .expect("the run is not terminal");
    assert_eq!(
        seed.answers.get("q1"),
        Some(&json!({"answer": "yes"})),
        "the seed must carry the accepted answer for resume"
    );
    let _ = std::fs::remove_dir_all(&runs);
}

#[tokio::test]
async fn adopting_a_settled_run_converges_without_reexecution() {
    // E03: adopting a terminal run must not erase its result or start a
    // second execution.
    let root = temp_run_dir("adopt-terminal-run");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator directory should be created");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "adopt-terminal"
name = "Adopt Terminal"
version = "0.1.0"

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
id = "write"
type = "write"
artifact = { label = "Result", required = true }
[flow.params]
output_file = "result.txt"
content = "done""#,
    )
    .expect("generator manifest should be written");
    let service = test_service(vec![root], runs);
    let request = || StartRun {
        generator_id: "generator".into(),
        inputs: BTreeMap::new(),
        ..Default::default()
    };
    let reserved = "generator-terminal-1".to_string();
    let id = service
        .start_run_with_id(request(), Some(reserved.clone()))
        .await
        .expect("first start should win");
    wait_for_terminal_snapshot(&service, &id).await;
    service.inner.runs.write().await.remove(&id);
    let adopted = service
        .start_run_with_id(request(), Some(reserved))
        .await
        .expect("terminal adoption should converge");
    assert_eq!(adopted, id);
    let snapshot = service.snapshot(id.clone()).await.expect("snapshot");
    assert_eq!(snapshot.state, RunStatus::Succeeded);
    let run_dir = service.run_dir_for(&id).await.expect("run dir");
    let journal = std::fs::read_to_string(run_meta_dir(&run_dir).join("journal.jsonl"))
        .expect("journal should be readable");
    assert_eq!(
        journal
            .lines()
            .filter(|line| line.contains("\"t\":\"run_queued\""))
            .count(),
        1,
        "adoption must not append a second admission"
    );
    assert!(run_workspace_dir(&run_dir).join("result.txt").exists());
}

#[tokio::test]
async fn fork_snapshot_carries_parent_link() {
    let runs = temp_run_dir("fork-parent");
    let _ = std::fs::remove_dir_all(&runs);
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let service = test_service(vec![generators], runs.clone());
    let source = start_ask_user_and_answer(&service, "brief").await;
    assert_eq!(
        wait_for_terminal_snapshot(&service, &source).await.state,
        RunStatus::Succeeded
    );
    let checkpoint = read_journal_events(&service.run_dir_for(&source).await.expect("source dir"))
        .expect("source journal")
        .into_iter()
        .filter_map(|event| {
            (event.get("t").and_then(Value::as_str) == Some("step_finished"))
                .then(|| event.get("seq").and_then(Value::as_u64))
                .flatten()
        })
        .max()
        .expect("source should have a finished step");
    let fork = service
        .fork_run(
            &source,
            ForkRun {
                at_seq: checkpoint,
                ..Default::default()
            },
        )
        .await
        .expect("fork should start");
    let snapshot = wait_for_terminal_snapshot(&service, &fork).await;
    assert_eq!(snapshot.state, RunStatus::Succeeded);
    assert_eq!(snapshot.parent_run_id.as_deref(), Some(source.as_str()));
    // Observation history is part of the merged record view, so a fork
    // must carry it too (ADR 0001).
    let fork_dir = service.run_dir_for(&fork).await.expect("fork dir");
    let fork_events =
        crate::summaries::read_events_with_audit(&fork_dir).expect("fork events should read");
    assert!(
        fork_events
            .iter()
            .any(|event| event.get("t").and_then(Value::as_str) == Some("graph_resolved")),
        "a fork must preserve the source observation history: {fork_events:#?}"
    );
    assert!(
        run_meta_dir(&fork_dir).join("audit.jsonl").exists(),
        "observation history lives in the fork audit stream"
    );
    let _ = std::fs::remove_dir_all(&runs);
}

#[tokio::test]
async fn fork_copies_every_referenced_checkpoint_revision() {
    // E06: a path overwritten by a later step keeps both revisions in
    // the fork's blob store, so resume can verify the historical pin.
    use sha2::{Digest as _, Sha256};
    let runs = temp_run_dir("fork-all-revisions");
    let _ = std::fs::remove_dir_all(&runs);
    let source_dir = runs.join("source");
    let source_meta = run_meta_dir(&source_dir);
    std::fs::create_dir_all(source_meta.join("checkpoint-blobs")).expect("source meta");
    std::fs::create_dir_all(run_workspace_dir(&source_dir)).expect("source workspace");
    let v1 = b"first revision";
    let v2 = b"second revision";
    let failed = b"failed revision";
    let sha = |bytes: &[u8]| hex::encode(Sha256::digest(bytes));
    std::fs::write(source_meta.join("checkpoint-blobs").join(sha(v1)), v1).expect("v1 blob");
    std::fs::write(source_meta.join("checkpoint-blobs").join(sha(v2)), v2).expect("v2 blob");
    std::fs::write(
        source_meta.join("checkpoint-blobs").join(sha(failed)),
        failed,
    )
    .expect("failed blob");
    std::fs::write(run_workspace_dir(&source_dir).join("out.txt"), v2).expect("workspace v2");
    let events = [
        json!({
            "t": "run_queued",
            "ts": "2026-01-01T00:00:00Z",
            "seq": 1,
            "run_id": "source",
            "generator": "g@1.0.0",
            "generator_path": crate::DIRECT_FIXTURE.root,
            "contract_sha256": crate::DIRECT_FIXTURE.sha256,
            "inputs": {},
            "answers": {},
            "confirmations": {},

            "schema_version": api::JOURNAL_SCHEMA_VERSION,
            "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
            "retention_days": 0,
            "priority": 0,
            "parent_run_id": null,
            "effective_max_total_steps": 64,
            "effective_policy_origin": "unit-test",
        }),
        json!({
            "t": "step_finished",
            "ts": "2026-01-01T00:00:01Z",
            "seq": 2,
            "run_id": "source",
            "node": "a",
            "status": "success",
            "files": [{"path": "out.txt", "sha256": sha(v1)}],
        }),
        json!({
            "t": "step_finished",
            "ts": "2026-01-01T00:00:02Z",
            "seq": 3,
            "run_id": "source",
            "node": "b",
            "status": "success",
            "files": [{"path": "out.txt", "sha256": sha(v2)}],
        }),
        json!({
            "t": "step_finished",
            "ts": "2026-01-01T00:00:03Z",
            "seq": 4,
            "run_id": "source",
            "node": "c",
            "status": "check_failed",
            "reason": {"code": "check_failed", "message": "late failure"},
            "files": [{"path": "out.txt", "sha256": sha(failed)}],
        }),
    ];
    write_history(&source_meta, &events);
    // Scope metadata is an ownership capability, not checkpoint data.
    std::fs::write(
        engine::host_cgroup::binding_path(&source_meta),
        b"source-binding",
    )
    .unwrap();
    let fork_id = "g-fork-1".to_string();
    let fork_dir = runs.join(&fork_id);
    crate::run_dirs::prepare_checkpoint_fork(
        &source_dir,
        "source",
        &fork_dir,
        &fork_id,
        4,
        &ForkStatePatch::default(),
    )
    .expect("checkpoint copy should succeed");
    assert!(!engine::host_cgroup::binding_path(&run_meta_dir(&fork_dir)).exists());
    assert!(engine::host_cgroup::binding_path(&source_meta).exists());
    let fork_blobs = run_meta_dir(&fork_dir).join("checkpoint-blobs");
    for digest in [sha(v1), sha(v2), sha(failed)] {
        assert!(
            fork_blobs.join(&digest).is_file(),
            "fork must carry blob {digest}"
        );
    }
    let fork_workspace = run_workspace_dir(&fork_dir);
    assert_eq!(
        std::fs::read(fork_workspace.join("out.txt")).expect("fork workspace"),
        v2,
        "only a successful step projects the fork workspace revision"
    );
    // A future fork optimization must not turn copied files into mutable
    // cross-run aliases: child writes and per-run removal leave the source intact.
    std::fs::write(fork_workspace.join("out.txt"), b"child workspace mutation")
        .expect("mutate child workspace copy");
    let v2_digest = sha(v2);
    std::fs::write(fork_blobs.join(&v2_digest), b"child blob mutation")
        .expect("mutate child checkpoint-blob copy");
    assert_eq!(
        std::fs::read(run_workspace_dir(&source_dir).join("out.txt"))
            .expect("source workspace should remain independent"),
        v2
    );
    assert_eq!(
        std::fs::read(source_meta.join("checkpoint-blobs").join(v2_digest))
            .expect("source checkpoint blob should remain independent"),
        v2
    );
    std::fs::remove_dir_all(&fork_dir).expect("child run directory should be removable");
    assert_eq!(
        std::fs::read(run_workspace_dir(&source_dir).join("out.txt"))
            .expect("source workspace should survive child removal"),
        v2
    );
    assert_eq!(
        std::fs::read(source_meta.join("checkpoint-blobs").join(sha(v2)))
            .expect("source checkpoint blob should survive child removal"),
        v2
    );
    let _ = std::fs::remove_dir_all(&runs);
}

#[tokio::test]
async fn fork_reverse_name_order_projects_journal_later_revision() {
    // E06: `z_first` writes v1 and `a_second` overwrites with v2.
    // Dictionary order would project v1; the fork must project the
    // journal-later v2 with identical workspace bytes.
    use sha2::{Digest as _, Sha256};
    let runs = temp_run_dir("fork-reverse-order");
    let _ = std::fs::remove_dir_all(&runs);
    let _temp_guard = TempGuard(runs.clone());
    let source_dir = runs.join("source");
    let source_meta = run_meta_dir(&source_dir);
    std::fs::create_dir_all(source_meta.join("checkpoint-blobs")).expect("source meta");
    std::fs::create_dir_all(run_workspace_dir(&source_dir)).expect("source workspace");
    let v1 = b"first revision";
    let v2 = b"second revision";
    let sha = |bytes: &[u8]| hex::encode(Sha256::digest(bytes));
    std::fs::write(source_meta.join("checkpoint-blobs").join(sha(v1)), v1).expect("v1 blob");
    std::fs::write(source_meta.join("checkpoint-blobs").join(sha(v2)), v2).expect("v2 blob");
    std::fs::write(run_workspace_dir(&source_dir).join("out.txt"), v2).expect("workspace v2");
    let events = [
        json!({
            "t": "run_queued",
            "ts": "2026-01-01T00:00:00Z",
            "seq": 1,
            "run_id": "source",
            "generator": "g@1.0.0",
            "generator_path": crate::DIRECT_FIXTURE.root,
            "contract_sha256": crate::DIRECT_FIXTURE.sha256,
            "inputs": {},
            "answers": {},
            "confirmations": {},

            "schema_version": api::JOURNAL_SCHEMA_VERSION,
            "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
            "retention_days": 0,
            "priority": 0,
            "parent_run_id": null,
            "effective_max_total_steps": 64,
            "effective_policy_origin": "unit-test",
        }),
        json!({
            "t": "step_finished",
            "ts": "2026-01-01T00:00:01Z",
            "seq": 2,
            "run_id": "source",
            "node": "z_first",
            "status": "success",
            "files": [{"path": "out.txt", "sha256": sha(v1)}],
        }),
        json!({
            "t": "step_finished",
            "ts": "2026-01-01T00:00:02Z",
            "seq": 3,
            "run_id": "source",
            "node": "a_second",
            "status": "success",
            "files": [{"path": "out.txt", "sha256": sha(v2)}],
        }),
    ];
    write_history(&source_meta, &events);
    let fork_id = "g-fork-rev-1".to_string();
    let fork_dir = runs.join(&fork_id);
    crate::run_dirs::prepare_checkpoint_fork(
        &source_dir,
        "source",
        &fork_dir,
        &fork_id,
        3,
        &ForkStatePatch::default(),
    )
    .expect("checkpoint copy should succeed");
    assert_eq!(
        std::fs::read(run_workspace_dir(&fork_dir).join("out.txt")).expect("fork workspace"),
        v2,
        "the fork must project the journal-later revision despite reverse name order"
    );
}

#[test]
fn checkpoint_fork_does_not_restore_a_file_removed_after_its_success_pin() {
    use sha2::{Digest as _, Sha256};

    let root = temp_run_dir("fork-remove-after-pin");
    let _guard = TempGuard(root.clone());
    let source_dir = root.join("source");
    let source_meta = run_meta_dir(&source_dir);
    std::fs::create_dir_all(source_meta.join("checkpoint-blobs")).expect("source metadata");
    let bytes = b"previously pinned bytes";
    let digest = hex::encode(Sha256::digest(bytes));
    std::fs::write(source_meta.join("checkpoint-blobs").join(&digest), bytes).expect("pinned blob");
    let events = [
        json!({
            "t":"run_queued", "ts":"2026-01-01T00:00:00Z", "seq":1,
            "run_id":"source", "generator":"g@1", "generator_path":crate::DIRECT_FIXTURE.root,
            "contract_sha256":crate::DIRECT_FIXTURE.sha256, "inputs":{}, "answers":{}, "confirmations":{},
            "schema_version":api::JOURNAL_SCHEMA_VERSION,
            "elapsed_budget_mode":policy::ElapsedBudgetMode::WallClock,
            "retention_days":0, "priority":0, "parent_run_id":null,
            "effective_max_total_steps":64, "effective_policy_origin":"unit-test"
        }),
        json!({
            "t":"step_finished", "ts":"2026-01-01T00:00:01Z", "seq":2,
            "run_id":"source", "trace_id":"trace-source", "span_id":"span-2",
            "node":"producer", "status":"success",
            "files":[{"path":"out.txt", "sha256":digest}], "failed_files":[]
        }),
        json!({
            "t":"agent_file_changes", "ts":"2026-01-01T00:00:02Z", "seq":3,
            "run_id":"source", "trace_id":"trace-source", "span_id":"span-3",
            "node":"agent", "removed_files":["out.txt"], "written_files":[]
        }),
    ];
    write_history(&source_meta, &events);

    let fork_dir = root.join("fork");
    crate::run_dirs::prepare_checkpoint_fork(
        &source_dir,
        "source",
        &fork_dir,
        "fork",
        3,
        &ForkStatePatch::default(),
    )
    .expect("checkpoint fork should succeed");

    assert!(
        !run_workspace_dir(&fork_dir).join("out.txt").exists(),
        "the later removal must supersede the earlier success pin"
    );
    let state = engine::RunState::fold_journal(&run_meta_dir(&fork_dir).join("journal.jsonl"))
        .expect("forked journal should fold");
    assert!(state.removed_files.contains("out.txt"));
    assert!(!state.latest_file_pins.contains_key("out.txt"));
}

#[test]
fn confirmation_file_revision_is_restored_in_fork_without_pending_prompt() {
    use sha2::{Digest as _, Sha256};

    let runs = temp_run_dir("fork-confirmation-file-pin");
    let _ = std::fs::remove_dir_all(&runs);
    let source_dir = runs.join("source");
    let source_meta = run_meta_dir(&source_dir);
    std::fs::create_dir_all(source_meta.join("checkpoint-blobs")).expect("source meta");
    let bytes = b"written before confirmation";
    let digest = hex::encode(Sha256::digest(bytes));
    std::fs::write(source_meta.join("checkpoint-blobs").join(&digest), bytes)
        .expect("confirmation blob");
    let asked = b"written before the question";
    let asked_digest = hex::encode(Sha256::digest(asked));
    std::fs::write(
        source_meta.join("checkpoint-blobs").join(&asked_digest),
        asked,
    )
    .expect("question blob");
    let events = [
        json!({
            "t": "run_queued",
            "ts": "2026-01-01T00:00:00Z",
            "seq": 1,
            "run_id": "source",
            "generator": "g@1.0.0",
            "generator_path": crate::DIRECT_FIXTURE.root,
            "contract_sha256": crate::DIRECT_FIXTURE.sha256,
            "inputs": {},
            "answers": {},
            "confirmations": {},
            "schema_version": api::JOURNAL_SCHEMA_VERSION,
            "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
            "retention_days": 0,
            "priority": 0,
            "parent_run_id": null,
            "effective_max_total_steps": 64,
            "effective_policy_origin": "unit-test",
        }),
        json!({
            "t": "step_finished",
            "ts": "2026-01-01T00:00:01Z",
            "seq": 2,
            "run_id": "source",
            "node": "ask",
            "status": "needs_user",
            "files": [{"path": "asked.txt", "sha256": asked_digest}],
        }),
        json!({
            "t": "confirm_request",
            "ts": "2026-01-01T00:00:02Z",
            "seq": 3,
            "run_id": "source",
            "node": "publish",
            "confirm": {
                "id": "confirm-1",
                "title": "publish",
                "kind": "publish",
                "target": "artifact",
                "dry_run": false,
                "operation_digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "scope": "invocation"
            },
            "files": [{"path": "artifact.txt", "sha256": digest}]
        }),
    ];
    write_history(&source_meta, &events);

    let fork_id = "fork-confirmation";
    let fork_dir = runs.join(fork_id);
    crate::run_dirs::prepare_checkpoint_fork(
        &source_dir,
        "source",
        &fork_dir,
        fork_id,
        3,
        &ForkStatePatch::default(),
    )
    .expect("fork should project the suspended file revision");
    assert_eq!(
        std::fs::read(run_workspace_dir(&fork_dir).join("artifact.txt"))
            .expect("fork workspace file"),
        bytes
    );
    assert_eq!(
        std::fs::read(run_workspace_dir(&fork_dir).join("asked.txt"))
            .expect("fork workspace file of the suspended question"),
        asked
    );
    let fork_journal = engine::read_journal_values(
        &run_meta_dir(&fork_dir).join("journal.jsonl"),
        engine::JournalLimits::default(),
    )
    .expect("fork journal should read")
    .events;
    assert!(
        !fork_journal
            .iter()
            .any(|event| { event.get("t").and_then(Value::as_str) == Some("confirm_request") })
    );
    assert!(fork_journal.iter().any(|event| {
        event.get("t").and_then(Value::as_str) == Some("step_finished")
            && event.get("status").and_then(Value::as_str) == Some("needs_confirm")
            && event
                .get("files")
                .and_then(Value::as_array)
                .is_some_and(|files| !files.is_empty())
    }));
    let state = engine::RunState::fold_journal(&run_meta_dir(&fork_dir).join("journal.jsonl"))
        .expect("fork state should fold");
    assert!(
        state.pending.is_none(),
        "source confirmation must not cross the fork"
    );
    assert_eq!(state.latest_file_pins.get("artifact.txt"), Some(&digest));
    assert_eq!(state.latest_file_pins.get("asked.txt"), Some(&asked_digest));
}

#[test]
fn ordinary_crash_recovery_does_not_require_a_queue_marker() {
    let root = temp_run_dir("ordinary-recovery-no-queue");
    let _guard = TempGuard(root.clone());
    let record = synthetic_hitl_record(&root, "ordinary");
    // Model an ordinary engine crash journal initialized with run_started,
    // not a service admission. The fork-only gate must not wipe or reject it.
    let mut started = read_journal_events(&record.run_dir).unwrap().remove(0);
    started["t"] = json!("run_started");
    // An engine-initialized start anchors a zero boundary even without steps.
    started["step_budget_baseline"] = json!(api::StepBudgetBaseline::INITIAL);
    std::fs::write(
        run_meta_dir(&record.run_dir).join("journal.jsonl"),
        format!("{started}\n"),
    )
    .unwrap();
    let recovered = crate::summaries::rehydrate_runs(
        &root.join("runs"),
        8,
        8,
        policy::LIVE_EVENT_CHANNEL_CAPACITY,
        &policy::OperationalLimits::default(),
    )
    .unwrap();
    assert_eq!(recovered["ordinary"].state, RunStatus::Queued);
    assert_eq!(read_journal_events(&record.run_dir).unwrap(), vec![started]);
}

fn prepare_recovery_fork(
    root: &Utf8Path,
) -> (RunRecord, RunRecord, crate::run_dirs::RunAdmissionLock) {
    let source = synthetic_hitl_record(root, "source");
    let mut child = source.clone();
    child.run_dir = root.join("runs/child");
    child.parent_run_id = Some("source".into());
    let admission = stage_recovery_fork(&source, &child);
    (source, child, admission)
}

fn stage_recovery_fork(source: &RunRecord, child: &RunRecord) -> crate::run_dirs::RunAdmissionLock {
    let admission = crate::run_dirs::try_lock_run_admission(&child.run_dir)
        .unwrap()
        .unwrap();
    crate::run_dirs::prepare_checkpoint_fork(
        &source.run_dir,
        "source",
        &child.run_dir,
        "child",
        1,
        &ForkStatePatch::default(),
    )
    .unwrap();
    crate::run_package::copy(
        &crate::run_package::package_dir(&source.run_dir),
        &child.run_dir,
        source.package_sha256.as_deref().unwrap(),
        &policy::OperationalLimits::default(),
    )
    .unwrap();
    admission
}

#[test]
fn fork_recovery_requires_own_queue_after_complete_package_copy() {
    let root = temp_run_dir("fork-recovery-admission");
    let _guard = TempGuard(root.clone());
    let runs = root.join("runs");
    let (source, child, admission) = prepare_recovery_fork(&root);
    let source_before = read_journal_events(&source.run_dir).unwrap();
    // Exact crash window: transformed source queue + run_forked, and a
    // complete, loadable package, but no queue committed by the child.
    assert!(crate::run_dirs::fork_admission_pending(&child.run_dir).unwrap());
    let prefix = read_journal_events(&child.run_dir).unwrap();
    let folded = engine::RunState::fold_values(&prefix).unwrap();
    crate::run_package::load(
        &child.run_dir,
        &folded,
        &policy::OperationalLimits::default(),
    )
    .unwrap();
    assert_eq!(prefix.last().unwrap()["t"], "run_forked");
    assert!(
        !crate::summaries::rehydrate_runs(
            &runs,
            8,
            8,
            policy::LIVE_EVENT_CHANNEL_CAPACITY,
            &policy::OperationalLimits::default()
        )
        .unwrap()
        .contains_key("child"),
        "recovery must skip a busy admission, even with a complete package"
    );
    assert_eq!(read_journal_events(&child.run_dir).unwrap(), prefix);
    drop(admission);

    // Unsafe cleanup refuses startup; periodic recovery isolates the entry,
    // never schedules it, and leaves all evidence for exclusive reconciliation.
    let binding = engine::host_cgroup::binding_path(&run_meta_dir(&child.run_dir));
    std::fs::write(&binding, b"unreconciled host evidence").unwrap();
    let error = crate::summaries::rehydrate_runs(
        &runs,
        8,
        8,
        policy::LIVE_EVENT_CHANNEL_CAPACITY,
        &policy::OperationalLimits::default(),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("host-cgroup evidence"),
        "{error}"
    );
    let (recovered, failures) = crate::summaries::refresh_runs(
        &runs,
        8,
        8,
        policy::LIVE_EVENT_CHANNEL_CAPACITY,
        &policy::OperationalLimits::default(),
    )
    .unwrap();
    assert_eq!(failures, 1);
    assert!(!recovered.contains_key("child"));
    assert_eq!(read_journal_events(&child.run_dir).unwrap(), prefix);
    std::fs::remove_file(binding).unwrap();

    let cancel = crate::run_dirs::request_remote_cancel(
        &child.run_dir,
        "child",
        "recovery-test",
        engine::JournalLimits::default(),
    )
    .unwrap();
    let recovered = crate::summaries::rehydrate_runs(
        &runs,
        8,
        8,
        policy::LIVE_EVENT_CHANNEL_CAPACITY,
        &policy::OperationalLimits::default(),
    )
    .unwrap();
    assert!(!recovered.contains_key("child"));
    assert_eq!(recovered["source"].state, RunStatus::Queued);
    assert!(!run_meta_dir(&child.run_dir).join("journal.jsonl").exists());
    assert!(!crate::run_dirs::fork_admission_pending(&child.run_dir).unwrap());
    assert!(!crate::run_package::package_dir(&child.run_dir).exists());
    assert_eq!(
        crate::run_dirs::list_pending_cancel_controls(&child.run_dir).unwrap()[0].0,
        cancel,
        "incomplete-fork cleanup must preserve the cancel mailbox"
    );
    assert!(crate::run_dirs::consume_cancel_control(
        &child.run_dir,
        &cancel
    ));

    // A redo with the child's own post-fork queue and valid commit recovers.
    let admission = stage_recovery_fork(&source, &child);
    let committed = queue_recovery_fork(&child);
    crate::fork_commit::publish(
        &child.run_dir,
        "child",
        committed.last().unwrap()["seq"].as_u64().unwrap(),
        false,
    )
    .unwrap();
    drop(admission);
    let recovered = crate::summaries::rehydrate_runs(
        &runs,
        8,
        8,
        policy::LIVE_EVENT_CHANNEL_CAPACITY,
        &policy::OperationalLimits::default(),
    )
    .unwrap();
    assert_eq!(recovered["child"].state, RunStatus::Queued);
    assert_eq!(recovered["child"].priority, 7);
    assert_eq!(recovered["child"].parent_run_id.as_deref(), Some("source"));
    assert!(
        !crate::run_dirs::fork_admission_pending(&child.run_dir).unwrap(),
        "validated own admission clears the preparation marker"
    );
    assert_eq!(read_journal_events(&child.run_dir).unwrap(), committed);
    assert_eq!(read_journal_events(&source.run_dir).unwrap(), source_before);
}

fn queue_recovery_fork(child: &RunRecord) -> Vec<Value> {
    write_run_event(
        child,
        "run_queued",
        json!({
            "run_id": "child",
            "generator": "ask-user@0.1.0",
            "generator_path": child.contract.root,
            "contract_sha256": child.contract_sha256,
            "package_sha256": child.package_sha256,
            "inputs": {},
            "answers": {},
            "confirmations": {},
            "schema_version": api::JOURNAL_SCHEMA_VERSION,
            "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
            "priority": 7,
            "parent_run_id": "source",
        }),
    )
    .unwrap();
    read_journal_events(&child.run_dir).unwrap()
}

#[test]
fn recovery_interrupts_queued_fork_without_usable_manifest() {
    for detail in [
        "manifest is missing",
        "manifest is malformed",
        "manifest identity mismatch",
    ] {
        let root = temp_run_dir("fork-recovery-uncommitted");
        let _guard = TempGuard(root.clone());
        let runs = root.join("runs");
        let (_, child, admission) = prepare_recovery_fork(&root);
        let queued = queue_recovery_fork(&child);
        let manifest = run_meta_dir(&child.run_dir).join("fork-tree.commit.json");
        if detail == "manifest is malformed" {
            std::fs::write(&manifest, b"{").unwrap();
        } else if detail == "manifest identity mismatch" {
            crate::fork_commit::publish(
                &child.run_dir,
                "child",
                queued.last().unwrap()["seq"].as_u64().unwrap() + 1,
                false,
            )
            .unwrap();
        }
        let manifest_before = std::fs::read(&manifest).ok();
        assert!(
            !crate::summaries::rehydrate_runs(
                &runs,
                1,
                8,
                policy::LIVE_EVENT_CHANNEL_CAPACITY,
                &policy::OperationalLimits::default()
            )
            .unwrap()
            .contains_key("child")
        );
        assert_eq!(read_journal_events(&child.run_dir).unwrap(), queued);
        drop(admission);

        let execution = crate::run_dirs::try_lock_run_execution(&child.run_dir)
            .unwrap()
            .unwrap();
        assert!(
            crate::summaries::rehydrate_runs(
                &runs,
                1,
                8,
                policy::LIVE_EVENT_CHANNEL_CAPACITY,
                &policy::OperationalLimits::default()
            )
            .is_err()
        );
        assert_eq!(read_journal_events(&child.run_dir).unwrap(), queued);
        drop(execution);
        let cancel = crate::run_dirs::request_remote_cancel(
            &child.run_dir,
            "child",
            "recovery-test",
            engine::JournalLimits::default(),
        )
        .unwrap();
        for _ in 0..2 {
            let recovered = crate::summaries::rehydrate_runs(
                &runs,
                1,
                8,
                policy::LIVE_EVENT_CHANNEL_CAPACITY,
                &policy::OperationalLimits::default(),
            )
            .unwrap();
            assert!(!recovered.contains_key("child"));
            assert_eq!(recovered["source"].state, RunStatus::Queued);
            let settled = read_journal_events(&child.run_dir).unwrap();
            let (last, prefix) = settled.split_last().unwrap();
            assert_eq!(prefix, queued);
            assert_eq!(last["t"], "run_interrupted");
            assert_eq!(last["reason"]["code"], "refused");
            assert_eq!(
                last["reason"]["message"],
                format!("fork tree commit: {detail}")
            );
            assert_eq!(
                engine::RunState::fold_values(&settled).unwrap().terminal,
                Some(engine::TerminalState::Interrupted)
            );
        }
        assert!(crate::run_dirs::try_adopt_run_dir_with_snapshot(&child.run_dir, "child").is_err());
        assert!(crate::run_dirs::fork_admission_pending(&child.run_dir).unwrap());
        assert_eq!(std::fs::read(&manifest).ok(), manifest_before);
        assert_eq!(
            crate::run_dirs::list_pending_cancel_controls(&child.run_dir).unwrap()[0].0,
            cancel
        );
    }
}

#[test]
fn fork_recovery_does_not_settle_corrupt_non_manifest_evidence() {
    let root = temp_run_dir("fork-recovery-corruption");
    let _guard = TempGuard(root.clone());
    let runs = root.join("runs");
    let (_, child, admission) = prepare_recovery_fork(&root);
    let queued = queue_recovery_fork(&child);
    drop(admission);

    // A torn, later write is not a clean queue-only crash window.
    let journal = run_meta_dir(&child.run_dir).join("journal.jsonl");
    let durable = std::fs::read(&journal).unwrap();
    let mut torn = durable.clone();
    torn.extend_from_slice(b"{\"t\":");
    std::fs::write(&journal, &torn).unwrap();
    let error = crate::summaries::rehydrate_runs(
        &runs,
        8,
        8,
        policy::LIVE_EVENT_CHANNEL_CAPACITY,
        &policy::OperationalLimits::default(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("unterminated tail"), "{error}");
    assert_eq!(std::fs::read(&journal).unwrap(), torn);
    std::fs::write(&journal, &durable).unwrap();

    // A correctly identified manifest whose tree does not verify still fails closed.
    crate::fork_commit::publish(
        &child.run_dir,
        "child",
        queued.last().unwrap()["seq"].as_u64().unwrap(),
        false,
    )
    .unwrap();
    std::fs::write(
        run_workspace_dir(&child.run_dir).join("unexpected"),
        b"changed",
    )
    .unwrap();
    let error = crate::summaries::rehydrate_runs(
        &runs,
        8,
        8,
        policy::LIVE_EVENT_CHANNEL_CAPACITY,
        &policy::OperationalLimits::default(),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("staged tree mismatch"),
        "{error}"
    );
    assert_eq!(std::fs::read(&journal).unwrap(), durable);
    assert!(crate::run_dirs::fork_admission_pending(&child.run_dir).unwrap());
}

#[test]
fn incomplete_fork_with_post_marker_effect_evidence_is_preserved() {
    let root = temp_run_dir("fork-recovery-preserves-post-marker-effects");
    let _guard = TempGuard(root.clone());
    let runs = root.join("runs");
    let source = synthetic_hitl_record(&root, "source");
    let child_dir = runs.join("child");
    let admission = crate::run_dirs::try_lock_run_admission(&child_dir)
        .unwrap()
        .unwrap();
    crate::run_dirs::prepare_checkpoint_fork(
        &source.run_dir,
        "source",
        &child_dir,
        "child",
        1,
        &ForkStatePatch::default(),
    )
    .unwrap();
    crate::run_package::copy(
        &crate::run_package::package_dir(&source.run_dir),
        &child_dir,
        source.package_sha256.as_deref().unwrap(),
        &policy::OperationalLimits::default(),
    )
    .unwrap();
    let journal_path = run_meta_dir(&child_dir).join("journal.jsonl");
    let writer = engine::JournalWriter::create(&journal_path, "child", false, None).unwrap();
    writer
        .event(
            "operation_started",
            json!({
                "operation_id": "unresolved-fork-operation",
                "operation_digest": "digest",
                "invocation_id": "invocation",
                "node": "external",
                "kind": "command",
                "target": "fixture",
                "on_indeterminate": "fail",
            }),
        )
        .unwrap();
    drop(writer);
    drop(admission);
    let before = read_journal_events(&child_dir).unwrap();
    let cancel = crate::run_dirs::request_remote_cancel(
        &child_dir,
        "child",
        "recovery-test",
        engine::JournalLimits::default(),
    )
    .unwrap();

    let error = crate::summaries::rehydrate_runs(
        &runs,
        8,
        8,
        policy::LIVE_EVENT_CHANNEL_CAPACITY,
        &policy::OperationalLimits::default(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("post-marker history"), "{error}");
    assert_eq!(read_journal_events(&child_dir).unwrap(), before);
    assert!(crate::run_package::package_dir(&child_dir).exists());
    assert!(
        engine::RunState::fold_values(&before)
            .unwrap()
            .ensure_no_fail_closed_inflight_operations()
            .is_err(),
        "the unresolved operation record must remain available"
    );
    assert_eq!(
        crate::run_dirs::list_pending_cancel_controls(&child_dir).unwrap()[0].0,
        cancel,
        "refusing cleanup must preserve the cancel mailbox"
    );
    let (recovered, failures) = crate::summaries::refresh_runs(
        &runs,
        8,
        8,
        policy::LIVE_EVENT_CHANNEL_CAPACITY,
        &policy::OperationalLimits::default(),
    )
    .unwrap();
    assert_eq!(failures, 1);
    assert!(!recovered.contains_key("child"));
    assert_eq!(read_journal_events(&child_dir).unwrap(), before);
}

#[tokio::test]
async fn partial_fork_is_not_mistaken_for_completed_admission() {
    // A03: a crash between checkpoint copy and the fork's own
    // `run_queued` leaves a journal whose (rewritten) source
    // `run_queued` predates `run_forked`. Adoption must wipe it for a
    // deterministic redo instead of resuming the partial fork.
    let runs = temp_run_dir("fork-partial-adopt");
    let _ = std::fs::remove_dir_all(&runs);
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let service = test_service(vec![generators], runs.clone());
    let source = start_ask_user_and_answer(&service, "brief").await;
    assert_eq!(
        wait_for_terminal_snapshot(&service, &source).await.state,
        RunStatus::Succeeded
    );
    let source_dir = service
        .run_dir_for(&source)
        .await
        .expect("source dir should resolve");
    let checkpoint = read_journal_events(&source_dir)
        .expect("source journal")
        .into_iter()
        .filter_map(|event| {
            (event.get("t").and_then(Value::as_str) == Some("step_finished"))
                .then(|| event.get("seq").and_then(Value::as_u64))
                .flatten()
        })
        .max()
        .expect("source should have a finished step");
    let fork_id = format!("ask-user-fork-{}", uuid::Uuid::now_v7());
    let fork_dir = runs.join(&fork_id);
    // Simulate the crash window: checkpoint copy done, own `run_queued`
    // never appended.
    crate::run_dirs::prepare_checkpoint_fork(
        &source_dir,
        &source,
        &fork_dir,
        &fork_id,
        checkpoint,
        &ForkStatePatch::default(),
    )
    .expect("checkpoint copy should succeed");
    assert!(
        !crate::run_dirs::try_adopt_run_dir_with_snapshot(&fork_dir, &fork_id)
            .expect("adoption check should succeed")
            .adopted,
        "partial fork must not adopt"
    );
    assert!(
        !fork_dir.exists(),
        "partial fork must be wiped for a deterministic redo"
    );
    // The same reserved id now converges through a fresh fork.
    let fork = service
        .fork_run_with_id(
            &source,
            ForkRun {
                at_seq: checkpoint,
                ..Default::default()
            },
            Some(fork_id.clone()),
        )
        .await
        .expect("fork redo should start");
    assert_eq!(fork, fork_id);
    let snapshot = wait_for_terminal_snapshot(&service, &fork).await;
    assert_eq!(snapshot.state, RunStatus::Succeeded);
    assert_eq!(snapshot.parent_run_id.as_deref(), Some(source.as_str()));
    let _ = std::fs::remove_dir_all(&runs);
}

#[tokio::test]
async fn checkpoint_fork_restores_files_and_resumes_with_an_explicit_state_patch() {
    let root = temp_run_dir("checkpoint-fork-generators");
    let runs = temp_run_dir("checkpoint-fork-runs");
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&runs);
    let generator = root.join("generator");
    std::fs::create_dir_all(&generator).expect("generator directory should be created");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "generator"
version = "0.1.0"

[runtime]
output_file_limit_bytes = 2048
output_total_limit_bytes = 4096
output_artifact_limit = 8

[permissions]
fs_read = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]


[permissions.containers]
enabled = false
[resources.docs]
type = "dir"
path = "docs"
llm_visible = true

[[inputs.stages]]
id = "basic"

[[inputs.stages.fields]]
id = "marker"
required = true
type = "string"

[[flow]]
id = "before"
type = "write"
artifact = { label = "Before", required = true }
[flow.params]
output_file = "before.txt"
content = "{{ inputs.marker }}"

[[flow]]
id = "after"
type = "write"
needs = ["before"]
artifact = { label = "After", required = true }
[flow.params]
output_file = "after.txt"
content = "{{ inputs.marker }}""#,
    )
    .expect("generator manifest should be written");
    std::fs::create_dir_all(generator.join("docs/nested"))
        .expect("directory resource should be created");
    std::fs::write(generator.join("docs/guide.md"), "guide")
        .expect("directory resource file should be written");
    std::fs::write(generator.join("docs/nested/reference.md"), "reference")
        .expect("nested directory resource file should be written");
    let service = test_service(vec![root.clone()], runs.clone());
    let source_id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::from([("marker".into(), json!("source"))]),
            ..Default::default()
        })
        .await
        .expect("source run should start");
    assert_eq!(
        wait_for_terminal_snapshot(&service, &source_id).await.state,
        RunStatus::Succeeded
    );
    let source_dir = service
        .run_dir_for(&source_id)
        .await
        .expect("source run directory");
    let checkpoint_seq = read_journal_events(&source_dir)
        .expect("source journal")
        .into_iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("node").and_then(Value::as_str) == Some("before")
        })
        .and_then(|event| event.get("seq").and_then(Value::as_u64))
        .expect("before checkpoint sequence");
    drop(service);
    wait_for_store_lock_release(runs.clone()).await;
    let runtime = Arc::new(
        llm::LlmRouter::parse_text(
            "[operational_limits]\noutput_file_limit_bytes = 3\noutput_total_limit_bytes = 5\noutput_artifact_limit = 1\n",
        )
        .expect("providers registry with tightened output ceilings")
        .into_runtime(),
    );
    let service = LocalService::with_generator_roots_policy_and_store_mode_and_runtime(
        vec![root],
        runs,
        runtime,
        policy::DEFAULT_MAX_ACTIVE_RUNS,
        policy::DEFAULT_MAX_TRACKED_RUNS,
        RunStoreMode::Exclusive,
        ServiceDeploymentPolicy::default(),
    )
    .expect("tightened service should initialize");
    let error = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::from([("marker".into(), json!("source"))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            ApiError::Generator {
                failure: api::GeneratorFailure::Manifest(contract::LoadRule::GeneratorMetadata),
                ..
            }
        ),
        "{error:?}"
    );
    let fork_id = service
        .fork_run(
            &source_id,
            ForkRun {
                at_seq: checkpoint_seq,
                state_patch: ForkStatePatch {
                    inputs: BTreeMap::from([("marker".into(), json!("fork"))]),
                    ..ForkStatePatch::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("checkpoint fork should start");
    assert_eq!(
        wait_for_terminal_snapshot(&service, &fork_id).await.state,
        RunStatus::Succeeded
    );
    let fork_dir = service
        .run_dir_for(&fork_id)
        .await
        .expect("fork run directory");
    assert_eq!(
        std::fs::read_to_string(run_workspace_dir(&fork_dir).join("before.txt"))
            .expect("restored checkpoint file"),
        "source"
    );
    assert_eq!(
        std::fs::read_to_string(run_workspace_dir(&fork_dir).join("after.txt"))
            .expect("resumed output file"),
        "fork"
    );
    let journal = read_journal_events(&fork_dir).expect("fork journal");
    assert!(journal.iter().any(|event| {
        event.get("t").and_then(Value::as_str) == Some("resource")
            && event.get("name").and_then(Value::as_str) == Some("docs")
            && event
                .get("files")
                .and_then(Value::as_array)
                .is_some_and(|files| files.len() == 2)
    }));
    assert!(journal.iter().any(|event| {
        event.get("t").and_then(Value::as_str) == Some("run_forked")
            && event.get("source_run_id").and_then(Value::as_str) == Some(source_id.as_str())
            && event.get("source_seq").and_then(Value::as_u64) == Some(checkpoint_seq)
    }));
    assert!(run_meta_dir(&source_dir).join("checkpoint-blobs").is_dir());
}

#[test]
fn fork_adoption_ignores_source_admission_without_a_marker() {
    // E03: without a `run_forked` marker only the fork's own
    // `run_queued` counts. The source's admission answers must not
    // judge the fork: seeding with the fork's own values succeeds even
    // though the source was admitted differently.
    let root = temp_run_dir("fork-no-marker");
    let _ = std::fs::remove_dir_all(&root);
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("g-fork-1");
    let meta = run_meta_dir(&run_dir);
    std::fs::create_dir_all(&meta).expect("meta should be created");
    let event = |seq: u64, run_id: &str, answers: serde_json::Value| {
        serde_json::json!({
            "t": "run_queued",
            "ts": "2026-01-01T00:00:00Z",
            "seq": seq,
            "run_id": run_id,
            "trace_id": format!("trace-{run_id}"),
            "span_id": format!("span-{seq}"),
            "generator": "g@1.0.0",
            "generator_path": crate::DIRECT_FIXTURE.root,
            "contract_sha256": crate::DIRECT_FIXTURE.sha256,
            "inputs": {},
            "answers": answers,
            "confirmations": {},

            "schema_version": api::JOURNAL_SCHEMA_VERSION,
            "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
            "retention_days": 0,
            "priority": 0,
            "parent_run_id": null,
            "effective_max_total_steps": 64,
            "effective_policy_origin": "unit-test",
        })
    };
    let mut fork_event = event(2, "g-fork-1", serde_json::json!({}));
    fork_event["parent_run_id"] = serde_json::json!("source");
    let journal = [
        event(1, "source", serde_json::json!({"stale": "answer"})),
        fork_event,
    ];
    write_history(&meta, &journal);
    // Single-read: one snapshot serves both seed derivations below.
    let snapshot_events =
        crate::summaries::read_journal_events(&run_dir).expect("journal should read");
    let snapshot_state =
        engine::RunState::fold_values(&snapshot_events).expect("journal should fold");
    let snapshot = crate::run_dirs::AdoptSnapshot {
        adopted: true,
        events: snapshot_events,
        state: Some(snapshot_state),
        cleanup: Vec::new(),
    };
    let seed_with = |answers: &BTreeMap<String, Value>| {
        let inputs = BTreeMap::new();
        let confirmations = BTreeMap::new();
        crate::runs_api::seed_adopted_run_from_snapshot(
            &snapshot,
            &crate::runs_api::AdoptedRunIdentity {
                inputs: &inputs,
                contract_sha256: &crate::DIRECT_FIXTURE.sha256,
                package_sha256: None,
                priority: 0,
                parent: Some("source"),
                answers,
                confirmations: &confirmations,
            },
        )
    };
    let empty = BTreeMap::new();
    seed_with(&empty)
        .expect("seeding with the fork's own values should succeed")
        .expect("the run is not terminal");
    // The source's admission answers must not satisfy the fork.
    let foreign = BTreeMap::from([("foreign".to_string(), serde_json::json!("answer"))]);
    let error = seed_with(&foreign).expect_err("foreign answers must not seed the fork");
    assert!(
        error.to_string().contains("different answers"),
        "the refusal must name the mismatch: {error}"
    );
}

#[test]
fn fork_policy_prefers_own_admission_over_source() {
    // E03/E04: a fork journal carries the source `run_queued` ahead of
    // `run_forked`, then the fork's own `run_queued`. Policy resolution
    // must use the fork's own ceiling, never the source's.
    let policy = crate::types::ResolvedExecutionPolicy::for_execution(
        &[
            json!({
                "t": "run_queued",
                "run_id": "fork-1",
                "effective_max_total_steps": 10,
            }),
            json!({"t": "run_forked", "run_id": "fork-1"}),
            json!({
                "t": "run_queued",
                "run_id": "fork-1",
                "effective_max_total_steps": 25,
            }),
        ],
        None,
    )
    .expect("fork policy should resolve");
    assert_eq!(
        policy.max_total_steps, 25,
        "the fork's own admission must win over the source copy"
    );
    let start = crate::types::ResolvedExecutionPolicy::for_execution(
        &[json!({
            "t": "run_queued",
            "run_id": "run-1",
            "effective_max_total_steps": 11,
        })],
        None,
    )
    .expect("start policy should resolve");
    assert_eq!(start.max_total_steps, 11);
}

#[tokio::test]
async fn fork_snapshot_derivations_work_after_journal_removal() {
    // Exercise real start, answer resume, and fork execution. The scoped
    // probe counts execution's snapshot and disk paths, including spawned
    // tasks. Then remove the journal and prove snapshot derivations need
    // no further I/O.
    let root = temp_run_dir("fork-single-read");
    let _guard = TempGuard(root.clone());
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let runs = root.join("runs");
    let probe = super::support::SpawnJournalProbe::new(runs.clone());
    let service = LocalService::with_generator_roots_policy_and_store_mode(
        vec![generators],
        runs.clone(),
        None,
        policy::DEFAULT_MAX_ACTIVE_RUNS,
        DEFAULT_MAX_TRACKED_RUNS,
        RunStoreMode::Exclusive,
        ServiceDeploymentPolicy::default(),
    )
    .expect("service should initialize");
    let source = start_ask_user_and_answer(&service, "brief").await;
    assert_eq!(
        wait_for_terminal_snapshot(&service, &source).await.state,
        RunStatus::Succeeded
    );
    assert_eq!(
        probe.counts(&runs.join(&source)),
        (0, 2),
        "each start/resume should read once and reuse that read for policy"
    );
    let checkpoint = read_journal_events(&service.run_dir_for(&source).await.expect("source dir"))
        .expect("source journal")
        .into_iter()
        .filter_map(|event| {
            (event.get("t").and_then(Value::as_str) == Some("step_finished"))
                .then(|| event.get("seq").and_then(Value::as_u64))
                .flatten()
        })
        .max()
        .expect("source should have a finished step");
    let fork = service
        .fork_run(
            &source,
            ForkRun {
                at_seq: checkpoint,
                ..Default::default()
            },
        )
        .await
        .expect("fork should admit");
    let fork_dir = service
        .run_dir_for(&fork)
        .await
        .expect("fork directory should resolve");
    assert_eq!(
        wait_for_terminal_snapshot(&service, &fork).await.state,
        RunStatus::Succeeded
    );
    assert_eq!(
        probe.counts(&fork_dir),
        (1, 0),
        "fork execution must load its admission snapshot without a disk fallback"
    );
    // The single admission read: fork inputs, the seed, and the spawn
    // snapshot all derive from this one snapshot with no second scan.
    let snapshot = crate::run_dirs::try_adopt_run_dir_with_snapshot(&fork_dir, &fork)
        .expect("fork adoption should succeed");
    assert!(snapshot.adopted, "the fork admission should adopt");
    assert!(
        !snapshot.events.is_empty(),
        "the snapshot should carry events"
    );
    let events_before = snapshot.events.clone();
    std::fs::remove_dir_all(&fork_dir).expect("fork directory should be removable");
    assert!(
        !fork_dir.exists(),
        "the journal must be gone for this proof"
    );
    let contract = service
        .inner
        .runs
        .read()
        .await
        .get(&fork)
        .map(|record| record.contract.clone())
        .expect("fork record should exist");
    let inputs = crate::runs_api::fork_checkpoint_inputs(&snapshot, &contract, &source, checkpoint)
        .expect("fork inputs should derive without the journal");
    assert_eq!(
        inputs,
        snapshot
            .state
            .as_ref()
            .unwrap()
            .inputs
            .clone()
            .unwrap_or_default()
    );
    let policy = crate::types::ResolvedExecutionPolicy::for_execution(&snapshot.events, None)
        .expect("policy should resolve without the journal");
    assert!(
        policy.max_total_steps > 0,
        "policy must resolve from the snapshot"
    );
    assert_eq!(
        snapshot.events, events_before,
        "derivations must not mutate the snapshot"
    );
}

#[tokio::test]
async fn waiting_run_survives_gc_and_rehydrates_after_restart() {
    let runs = temp_run_dir("waiting-rehydrate");
    let _ = std::fs::remove_dir_all(&runs);
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let service = test_service(vec![generators.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "ask-user".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("interactive run should start");
    let snapshot = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
    let question = snapshot
        .question
        .expect("run should have a pending question");
    assert!(
        gc_run_directories(
            &runs,
            0,
            0,
            true,
            policy::DEFAULT_MAX_DIRECTORY_SCAN_ENTRIES
        )
        .expect("GC should inspect runs")
        .is_empty(),
        "GC must not delete a waiting run"
    );
    assert!(runs.join(&id).is_dir());
    service.mark_shutting_down();
    drop(service);

    let restored = test_service(vec![generators], runs);
    let snapshot = restored
        .snapshot(id.clone())
        .await
        .expect("rehydrated snapshot should exist");
    assert_eq!(snapshot.state, RunStatus::Waiting);
    assert_eq!(
        snapshot.question.as_ref().map(|item| &item.id),
        Some(&question.id)
    );
    restored
        .answer(
            id.clone(),
            question.id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("brief"))]),
            },
        )
        .await
        .expect("rehydrated run should accept its answer");
    let snapshot = wait_for_terminal_snapshot(&restored, &id).await;
    assert_eq!(snapshot.state, RunStatus::Succeeded);
}

#[tokio::test]
async fn a_rebuilt_service_rehydrates_a_waiting_run_after_shutdown() {
    // E05: shutdown must leave durable state that a fresh process on the
    // same runs directory can rebuild and continue.
    let root = temp_run_dir("shutdown-rebuild");
    let _ = std::fs::remove_dir_all(&root);
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let runs = root.join("runs");
    let service = test_service(vec![generators.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "ask-user".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("interactive run should start");
    let question = wait_for_snapshot(&service, &id, RunStatus::Waiting)
        .await
        .question
        .expect("run should have a pending question");
    service.mark_shutting_down();
    assert_eq!(
        service
            .snapshot(id.clone())
            .await
            .expect("settled snapshot")
            .state,
        RunStatus::Waiting,
        "shutdown must not rewrite a still-durable waiting run"
    );
    drop(service);

    let rebuilt = test_service(vec![generators], runs);
    let snapshot = rebuilt
        .snapshot(id.clone())
        .await
        .expect("rebuilt snapshot should exist");
    assert_eq!(snapshot.state, RunStatus::Waiting);
    assert_eq!(
        snapshot.question.as_ref().map(|item| &item.id),
        Some(&question.id)
    );
    rebuilt
        .answer(
            id.clone(),
            question.id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("brief"))]),
            },
        )
        .await
        .expect("rebuilt run should accept its answer");
    let snapshot = wait_for_terminal_snapshot(&rebuilt, &id).await;
    assert_eq!(snapshot.state, RunStatus::Succeeded);
    drop(rebuilt);
    let _ = std::fs::remove_dir_all(&root);
}

fn shared_fork_service(generators: Utf8PathBuf, runs: Utf8PathBuf) -> LocalService {
    LocalService::with_generator_roots_policy_and_store_mode(
        vec![generators],
        runs,
        None,
        policy::DEFAULT_MAX_ACTIVE_RUNS,
        DEFAULT_MAX_TRACKED_RUNS,
        RunStoreMode::SharedFilesystem,
        ServiceDeploymentPolicy::default(),
    )
    .expect("shared service should initialize")
}

async fn wait_for_free_execution_lease(run_dir: &Utf8Path) {
    for _ in 0..2000 {
        match crate::run_dirs::try_lock_run_execution(run_dir)
            .expect("execution lease probe should succeed")
        {
            Some(lease) => {
                drop(lease);
                return;
            }
            None => tokio::time::sleep(std::time::Duration::from_millis(5)).await,
        }
    }
    panic!("execution lease for `{run_dir}` did not become free");
}

fn latest_event_seq(run_dir: &Utf8Path, kind: &str) -> u64 {
    read_journal_events(run_dir)
        .expect("journal should read")
        .iter()
        .filter(|event| event.get("t").and_then(Value::as_str) == Some(kind))
        .filter_map(|event| event.get("seq").and_then(Value::as_u64))
        .max()
        .expect("requested journal event should exist")
}

#[tokio::test]
async fn shared_fork_uses_terminal_source_journal_under_lease_despite_stale_cache() {
    let root = temp_run_dir("fork-shared-terminal-authority");
    let _guard = TempGuard(root.clone());
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let runs = root.join("runs");
    let owner = shared_fork_service(generators.clone(), runs.clone());
    let source = owner
        .start_run(StartRun {
            generator_id: "ask-user".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("source should start");
    let waiting = wait_for_snapshot(&owner, &source, RunStatus::Waiting).await;
    let source_dir = owner.run_dir_for(&source).await.expect("source directory");
    wait_for_free_execution_lease(&source_dir).await;

    // This peer sees the source while it is waiting, then its cache remains
    // stale at Running as the owner durably settles the source.
    let peer = shared_fork_service(generators, runs.clone());
    peer.inner
        .runs
        .write()
        .await
        .get_mut(&source)
        .expect("peer should rehydrate source")
        .state = RunStatus::Running;
    owner
        .answer(
            source.clone(),
            waiting.question.expect("source question").id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("brief"))]),
            },
        )
        .await
        .expect("owner should accept answer");
    assert_eq!(
        wait_for_terminal_snapshot(&owner, &source).await.state,
        RunStatus::Succeeded
    );
    assert_eq!(
        peer.inner.runs.read().await.get(&source).unwrap().state,
        RunStatus::Running,
        "peer cache must remain stale after owner settlement"
    );

    let checkpoint = latest_event_seq(&source_dir, "step_finished");
    let held_source_lease = crate::run_dirs::try_lock_run_execution(&source_dir)
        .expect("source lease should be readable")
        .expect("terminal source lease should be free for the test to hold");
    // A fresh fork must inspect only its selected source, not scan/re-hydrate
    // the whole shared store to discover this unrelated corrupt directory.
    let unrelated = runs.join("unrelated-corrupt-run");
    let unrelated_meta = run_meta_dir(&unrelated);
    std::fs::create_dir_all(&unrelated_meta).expect("unrelated meta directory");
    std::fs::write(unrelated_meta.join("journal.jsonl"), b"not-json\n")
        .expect("unrelated corrupt journal");

    let child = "ask-user-fork-shared-terminal";
    let request = ForkRun {
        at_seq: checkpoint,
        ..Default::default()
    };
    let error = peer
        .fork_run_with_id(&source, request.clone(), Some(child.into()))
        .await
        .expect_err("even a terminal source must be owned before checking and copying");
    assert!(matches!(error, ApiError::Conflict { .. }), "{error}");
    assert!(!runs.join(child).exists());
    assert!(
        crate::run_dirs::try_lock_run_execution(&source_dir)
            .expect("source lease probe should work")
            .is_none(),
        "refusal must leave the externally held source lease alone"
    );
    drop(held_source_lease);
    let fork_id = peer
        .fork_run_with_id(&source, request, Some(child.into()))
        .await
        .expect("durably terminal source should fork despite stale cache once owned");
    assert_eq!(fork_id, child);
    assert_eq!(
        wait_for_terminal_snapshot(&peer, &fork_id).await.state,
        RunStatus::Succeeded,
        "the historical checkpoint copy should execute successfully"
    );
}

#[tokio::test]
async fn shared_fork_rejects_busy_nonterminal_source_and_unknown_or_corrupt_identity() {
    let root = temp_run_dir("fork-shared-busy-source");
    let _guard = TempGuard(root.clone());
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let runs = root.join("runs");
    let owner = shared_fork_service(generators.clone(), runs.clone());
    let source = owner
        .start_run(StartRun {
            generator_id: "ask-user".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("source should start");
    wait_for_snapshot(&owner, &source, RunStatus::Waiting).await;
    let source_dir = owner.run_dir_for(&source).await.expect("source directory");
    wait_for_free_execution_lease(&source_dir).await;
    let peer = shared_fork_service(generators, runs.clone());
    // Deliberately stale terminal cache: durable nonterminal state plus a
    // busy lease must still reject rather than trusting peer memory.
    peer.inner
        .runs
        .write()
        .await
        .get_mut(&source)
        .expect("peer should rehydrate source")
        .state = RunStatus::Succeeded;
    let held_source_lease = crate::run_dirs::try_lock_run_execution(&source_dir)
        .expect("source lease should be readable")
        .expect("test should acquire source execution lease");
    let busy_child = "ask-user-fork-shared-busy";
    let error = peer
        .fork_run_with_id(
            &source,
            ForkRun {
                at_seq: latest_event_seq(&source_dir, "run_waiting"),
                ..Default::default()
            },
            Some(busy_child.into()),
        )
        .await
        .expect_err("a busy waiting source must not fork");
    assert!(
        matches!(error, ApiError::Conflict { .. }),
        "busy nonterminal source must return the eligibility conflict: {error}"
    );
    assert!(
        !runs.join(busy_child).exists(),
        "rejection must not create a child run"
    );
    drop(held_source_lease);

    // Empty durable state is not permission, and must not be converted into
    // the ordinary executing-source conflict.
    let journal = run_meta_dir(&source_dir).join("journal.jsonl");
    std::fs::write(&journal, "").expect("source journal should be emptied");
    let unknown_child = "ask-user-fork-shared-unknown";
    let error = peer
        .fork_run_with_id(
            &source,
            ForkRun {
                at_seq: 1,
                ..Default::default()
            },
            Some(unknown_child.into()),
        )
        .await
        .expect_err("empty source identity must fail explicitly");
    assert!(
        matches!(error, ApiError::Internal { .. }),
        "unknown source identity must be an explicit API error, not conflict: {error}"
    );
    assert!(!runs.join(unknown_child).exists());

    std::fs::write(&journal, b"{corrupt-json\n").expect("corrupt source journal");
    let corrupt_child = "ask-user-fork-shared-corrupt";
    let error = peer
        .fork_run_with_id(
            &source,
            ForkRun {
                at_seq: 1,
                ..Default::default()
            },
            Some(corrupt_child.into()),
        )
        .await
        .expect_err("corrupt source journal must fail explicitly");
    assert!(
        matches!(error, ApiError::Internal { .. }),
        "corrupt source journal must propagate as an API error: {error}"
    );
    assert!(!runs.join(corrupt_child).exists());
}

#[tokio::test]
async fn shared_fork_allows_settled_waiting_source_when_execution_lease_is_free() {
    let root = temp_run_dir("fork-shared-waiting-source");
    let _guard = TempGuard(root.clone());
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let runs = root.join("runs");
    let owner = shared_fork_service(generators.clone(), runs.clone());
    let source = owner
        .start_run(StartRun {
            generator_id: "ask-user".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("source should start");
    wait_for_snapshot(&owner, &source, RunStatus::Waiting).await;
    let source_dir = owner.run_dir_for(&source).await.expect("source directory");
    wait_for_free_execution_lease(&source_dir).await;
    let peer = shared_fork_service(generators, runs);
    let fork = peer
        .fork_run(
            &source,
            ForkRun {
                at_seq: latest_event_seq(&source_dir, "run_waiting"),
                ..Default::default()
            },
        )
        .await
        .expect("a genuinely pending source should fork once its lease is free");
    assert_eq!(
        wait_for_snapshot(&peer, &fork, RunStatus::Waiting)
            .await
            .state,
        RunStatus::Waiting
    );
}

#[tokio::test]
async fn shared_fork_adoption_converges_after_source_settles() {
    let root = temp_run_dir("fork-shared-adopt-after-source-settles");
    let _guard = TempGuard(root.clone());
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let runs = root.join("runs");
    let owner = shared_fork_service(generators.clone(), runs.clone());
    let source = owner
        .start_run(StartRun {
            generator_id: "ask-user".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("source should start");
    let source_waiting = wait_for_snapshot(&owner, &source, RunStatus::Waiting).await;
    let source_dir = owner.run_dir_for(&source).await.expect("source directory");
    wait_for_free_execution_lease(&source_dir).await;
    let peer = shared_fork_service(generators, runs.clone());
    let fork_id = "ask-user-fork-adopt-after-source-settles";
    let request = ForkRun {
        at_seq: latest_event_seq(&source_dir, "run_waiting"),
        ..Default::default()
    };
    assert_eq!(
        peer.fork_run_with_id(&source, request.clone(), Some(fork_id.into()))
            .await
            .expect("initial fork should prepare"),
        fork_id
    );
    wait_for_snapshot(&peer, fork_id, RunStatus::Waiting).await;
    let child_dir = peer.run_dir_for(fork_id).await.expect("fork directory");
    wait_for_free_execution_lease(&child_dir).await;

    // Make the peer's source cache stale and settle the source in its owner.
    peer.inner
        .runs
        .write()
        .await
        .get_mut(&source)
        .expect("peer should track source")
        .state = RunStatus::Running;
    owner
        .answer(
            source.clone(),
            source_waiting.question.expect("source question").id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("brief"))]),
            },
        )
        .await
        .expect("source answer should be accepted");
    assert_eq!(
        wait_for_terminal_snapshot(&owner, &source).await.state,
        RunStatus::Succeeded
    );
    // Remove the peer's child record to force durable child adoption. The
    // source lease is deliberately busy: this retry must not revalidate the
    // source after the checkpoint was already copied and journaled.
    peer.inner.runs.write().await.remove(fork_id);
    let held_source_lease = crate::run_dirs::try_lock_run_execution(&source_dir)
        .expect("source lease should be readable")
        .expect("terminal source lease should be held by the test");
    assert_eq!(
        peer.fork_run_with_id(&source, request, Some(fork_id.into()))
            .await
            .expect("prepared child adoption must converge independently of source state"),
        fork_id
    );
    assert!(
        crate::run_dirs::try_lock_run_execution(&source_dir)
            .expect("source lease probe should work")
            .is_none()
    );
    drop(held_source_lease);
}

#[tokio::test]
async fn fork_does_not_inherit_source_audit_raise_after_recovery() {
    let root = temp_run_dir("fork-audit-raise-recovery");
    let _guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let generator = generators.join("ask-user");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator directory");
    // Keep a real HITL checkpoint so both source and fork remain recoverable.
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        concat!(
            include_str!("../../../../fixtures/generators/ask-user/qcg.toml"),
            "\n[audit]\nlevel = \"minimal\"\n"
        ),
    )
    .expect("Minimal generator manifest");
    let build_service = || {
        LocalService::with_generator_roots_policy_and_store_mode(
            vec![generators.clone()],
            runs.clone(),
            None,
            policy::DEFAULT_MAX_ACTIVE_RUNS,
            DEFAULT_MAX_TRACKED_RUNS,
            RunStoreMode::Exclusive,
            ServiceDeploymentPolicy {
                audit_floor: policy::AuditFloor::Minimal,
                ..Default::default()
            },
        )
        .expect("service should initialize")
    };
    let service = build_service();
    let source = service
        .start_run(StartRun {
            generator_id: "ask-user".into(),
            audit_level: Some(policy::AuditLevel::Standard),
            ..Default::default()
        })
        .await
        .expect("raised source should start");
    wait_for_snapshot(&service, &source, RunStatus::Waiting).await;
    let source_events = crate::summaries::read_journal_events(&runs.join(&source))
        .expect("source journal should read");
    assert_eq!(
        crate::summaries::audit_raise_from_values(&source_events),
        Some(policy::AuditLevel::Standard)
    );
    let at_seq = source_events
        .iter()
        .find(|event| event["t"] == "run_waiting")
        .expect("source waiting checkpoint")["seq"]
        .as_u64()
        .expect("checkpoint sequence");
    let fork = service
        .fork_run(
            &source,
            ForkRun {
                at_seq,
                ..Default::default()
            },
        )
        .await
        .expect("fork should start");
    wait_for_snapshot(&service, &fork, RunStatus::Waiting).await;
    let fork_dir = runs.join(&fork);
    let events = crate::summaries::read_journal_events(&fork_dir).expect("fork journal");
    let boundary = events
        .iter()
        .rposition(|event| event["t"] == "run_forked")
        .expect("fork boundary");
    assert!(
        events[..boundary]
            .iter()
            .any(|event| { event["t"] == "run_queued" && event["audit_raise"] == "standard" })
    );
    assert!(
        events[boundary + 1..]
            .iter()
            .any(|event| { event["t"] == "run_queued" && event["audit_raise"].is_null() })
    );
    assert_eq!(crate::summaries::audit_raise_from_values(&events), None);
    let fork_seq = events[boundary]["seq"].as_u64().unwrap();
    let assert_minimal_observations =
        || {
            let events = crate::summaries::read_events_with_audit(&fork_dir).expect("fork events");
            assert!(
                events.iter().any(|event| event["t"] == "graph_resolved"
                    && event["seq"].as_u64().unwrap() < fork_seq),
                "Standard source observations must still be copied"
            );
            assert!(
                events.iter().all(|event| {
                    event["seq"].as_u64().unwrap() <= fork_seq
                        || policy::event_class(event["t"].as_str().unwrap())
                            != policy::EventClass::Observation
                }),
                "Minimal fork must not persist its own observations: {events:#?}"
            );
        };
    assert_minimal_observations();
    drop(service);
    wait_for_runs_store_release(&runs).await;

    let recovered = build_service();
    {
        let records = recovered.inner.runs.read().await;
        assert_eq!(
            records
                .get(&source)
                .expect("recovered source")
                .contract
                .manifest
                .audit
                .level,
            policy::AuditLevel::Standard,
            "source must retain its legitimate per-run raise"
        );
        assert_eq!(
            records
                .get(&fork)
                .expect("recovered fork")
                .contract
                .manifest
                .audit
                .level,
            policy::AuditLevel::Minimal,
            "recovery must not apply the copied source raise to the fork"
        );
    }
    let waiting = wait_for_snapshot(&recovered, &fork, RunStatus::Waiting).await;
    recovered
        .answer(
            fork.clone(),
            waiting.question.expect("fork question").id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("brief"))]),
            },
        )
        .await
        .expect("fork answer should be accepted");
    wait_for_snapshot(&recovered, &fork, RunStatus::Succeeded).await;
    assert_minimal_observations();
    drop(recovered);
    wait_for_runs_store_release(&runs).await;
}

#[tokio::test]
async fn reuse_fork_restarts_from_the_initial_state_and_records_the_continuation() {
    let runs = temp_run_dir("fork-reuse");
    let _ = std::fs::remove_dir_all(&runs);
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let service = test_service(vec![generators], runs.clone());
    let source = start_ask_user_and_answer(&service, "brief").await;
    assert_eq!(
        wait_for_terminal_snapshot(&service, &source).await.state,
        RunStatus::Succeeded
    );
    // Without a checkpoint or reuse the request is still refused.
    assert!(
        service
            .fork_run_with_id(&source, ForkRun::default(), Some("fork-reuse-none".into()))
            .await
            .is_err()
    );
    let child = service
        .fork_run_with_id(
            &source,
            ForkRun {
                reuse: Some(api::ForkReuse::Matching),
                ..Default::default()
            },
            Some("fork-reuse-child".into()),
        )
        .await
        .expect("reuse fork needs no checkpoint sequence");
    let events = crate::summaries::read_journal_events(&runs.join(&child)).unwrap();
    let queued = events
        .iter()
        .find(|e| e["t"] == "run_queued" && e["reuse"] == "matching");
    assert_eq!(
        queued.expect("continuation is journaled")["parent_run_id"],
        source.as_str()
    );
    // Work done by the source is not carried over: the child starts at its initial state.
    assert!(!events.iter().any(|e| e["t"] == "step_finished"));
    assert!(crate::run_refs::reuse_source(&runs, &events).is_some());
    assert!(crate::run_refs::reuse_source(&runs, &[]).is_none());
}
