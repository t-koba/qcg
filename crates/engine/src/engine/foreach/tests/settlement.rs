use super::*;
use crate::engine::tests::{
    TestForeachStep, foreach_items_input, foreach_node, manifest, node, run_options, temp_run_dir,
    test_contract,
};
use crate::{StepContext, StepExecutor, StepRegistry};
use async_trait::async_trait;
use std::collections::BTreeMap;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::Semaphore;

struct TempCleanup(Utf8PathBuf);
impl Drop for TempCleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct MixedChild {
    checks: Arc<AtomicUsize>,
    interactions: Arc<AtomicUsize>,
    confirmation: bool,
    repeat_interaction: bool,
    pending_task: bool,
    pending_entered: Arc<Semaphore>,
    stops: Arc<Mutex<Vec<bool>>>,
}
struct ObservePendingStop<'a>(&'a RunContext, &'a Mutex<Vec<bool>>);
impl Drop for ObservePendingStop<'_> {
    fn drop(&mut self) {
        self.1.lock().unwrap().push(self.0.is_terminal_stop());
    }
}
#[async_trait]
impl StepExecutor for MixedChild {
    fn type_id(&self) -> &'static str {
        "test.mixed_child"
    }
    crate::parallel_step_traits!();
    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        if ctx.vars.item().and_then(Value::as_str) == Some("pending") {
            let _guard = ObservePendingStop(ctx.run, &self.stops);
            self.pending_entered.add_permits(1);
            std::future::pending().await
        }
        if ctx.vars.item() == Some(&json!("check")) {
            self.checks.fetch_add(1, Ordering::SeqCst);
            // A visible effect must not happen again after answering the sibling.
            std::fs::write(ctx.run.workspace.join("checked.txt"), b"checked once")?;
            return Ok(StepOutcome::CheckFailed {
                findings: vec![],
                output: Some(json!({"failed": true})),
                files: vec![ctx.run.workspace.join("checked.txt")],
            });
        }
        self.interactions.fetch_add(1, Ordering::SeqCst);
        if ctx.run.answers.contains_key("shared-id")
            || ctx.run.confirmations.contains_key("shared-id")
        {
            if self.repeat_interaction && !ctx.run.answers.contains_key("shared-id-2") {
                if self.pending_task {
                    self.pending_entered.acquire().await.unwrap().forget();
                }
                return Ok(StepOutcome::NeedsUser {
                    question: api::FormSpec {
                        id: "shared-id-2".into(),
                        title: "follow-up prompt".into(),
                        mcp_urls: None,
                        title_i18n: Default::default(),
                        fields: vec![],
                    },
                    files: vec![],
                });
            }
            return Ok(StepOutcome::success(None));
        }
        if self.confirmation {
            Ok(StepOutcome::NeedsConfirm {
                confirm: api::ConfirmSpec {
                    id: "shared-id".into(),
                    title: "private prompt".into(),
                    kind: "test".into(),
                    target: "private target".into(),
                    dry_run: false,
                    details: None,
                    operation_digest: "a".repeat(64),
                    scope: contract::SideEffectScope::Invocation,
                },
                files: vec![],
            })
        } else {
            Ok(StepOutcome::NeedsUser {
                question: api::FormSpec {
                    id: "shared-id".into(),
                    title: "private prompt".into(),
                    mcp_urls: None,
                    title_i18n: Default::default(),
                    fields: vec![],
                },
                files: vec![],
            })
        }
    }
}

// Drive the real iteration futures to completion before either join is consumed.
// This fixes the completed set while permuting its JoinSet report order; no sleeps.
#[tokio::test]
async fn mixed_completed_foreach_reports_are_order_independent_and_replay_once() {
    for confirmation in [false, true] {
        for check_index in [0, 1] {
            let first = mixed_case(confirmation, check_index, 0, false, false, false).await;
            let reversed = mixed_case(confirmation, check_index, 1, false, false, false).await;
            assert_eq!(
                first, reversed,
                "canonical outcome facts changed with report order"
            );
        }
    }
}

async fn mixed_case(
    confirmation: bool,
    check_index: usize,
    first_index: usize,
    nested: bool,
    repeat_interaction: bool,
    pending_task: bool,
) -> BTreeMap<String, Value> {
    let dir = temp_run_dir(&format!(
        "settlement-{confirmation}-{check_index}-{first_index}-{nested}-{repeat_interaction}-{pending_task}"
    ));
    let _cleanup = TempCleanup(dir.clone());
    let workspace = dir.join("workspace");
    let metadata = dir.join("meta");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&metadata).unwrap();
    let mut parent = foreach_node("each", "body", "inputs.items", 2, 10);
    let child = node("child", "test.mixed_child");
    let mut manifest = manifest(vec![parent.clone()]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert("body".into(), vec![child.clone()]);
    if nested {
        manifest
            .blocks
            .insert("outer_body".into(), vec![parent.clone()]);
        manifest.flow = vec![foreach_node("outer", "outer_body", "['outer']", 1, 10)];
        parent.id = "outer[0]/each".into();
    }
    let owner = parent.id.clone();
    let contract = test_contract(&dir, manifest);
    let checks = Arc::new(AtomicUsize::new(0));
    let interactions = Arc::new(AtomicUsize::new(0));
    let pending_entered = Arc::new(Semaphore::new(0));
    let stops: Arc<Mutex<Vec<bool>>> = Arc::default();
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(MixedChild {
        checks: checks.clone(),
        interactions: interactions.clone(),
        confirmation,
        repeat_interaction,
        pending_task,
        pending_entered,
        stops: stops.clone(),
    });
    let engine = Engine::new(registry);
    let context = RunContext::for_tests(
        "mixed".into(),
        workspace.clone(),
        metadata.clone(),
        contract.clone(),
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .unwrap();
    let journal =
        JournalWriter::create(&metadata.join("journal.jsonl"), "mixed", false, None).unwrap();
    let mut items = if check_index == 0 {
        vec!["check", "ask"]
    } else {
        vec!["ask", "check"]
    };
    if pending_task {
        items.push("pending");
    }
    let inputs = BTreeMap::from([("items".into(), json!(items))]);
    journal.event("run_started", json!({ "generator": "scheduler-test@0.1.0", "generator_path": contract.root, "contract_sha256": contract.sha256, "inputs": inputs, "resource_hashes": [], "step_budget_baseline": api::StepBudgetBaseline::INITIAL, "schema_version": api::JOURNAL_SCHEMA_VERSION, "elapsed_budget_mode": "wall_clock", "retention_days": contract.manifest.retention.days })).unwrap();
    journal
        .event(
            "step_started",
            json!({"node": owner, "type": "test.foreach", "attempt": 1}),
        )
        .unwrap();
    let mut vars = ValueBag::with_inputs(inputs.clone());
    let mut tasks = JoinSet::new();
    let mut indices = HashMap::new();
    for index in [first_index, 1 - first_index] {
        let engine = engine.clone();
        let context = context.clone();
        let journal = journal.clone_for_parallel().unwrap();
        let parent = parent.clone();
        let block = vec![child.clone()];
        let mut vars = vars.clone();
        let item = json!(items[index]);
        let task = tasks.spawn(async move {
            let mut owner = String::new();
            let result = engine
                .execute_foreach_iteration(
                    &context,
                    &journal,
                    &mut vars,
                    &mut BudgetTracker::new(100, 0),
                    &mut owner,
                    ForeachIteration {
                        node: &parent,
                        block: &block,
                        index,
                        item,
                    },
                )
                .await;
            (index, owner, vars, result)
        });
        indices.insert(task.id(), index);
        completed(&task).await;
    }
    let (id, report) = tasks.join_next_with_id().await.unwrap().unwrap();
    assert_eq!(report.0, first_index);
    indices.remove(&id);
    let mut files = vec![];
    let mut reporter = ForeachReporter {
        vars: &mut vars,
        files: &mut files,
        journal: &journal,
        node: &owner,
        workspace: &workspace,
        traces: HashMap::new(),
    };
    let first = reporter
        .record(Ok(report), first_index, false, false)
        .unwrap()
        .unwrap();
    let mut terminal = reporter
        .drain(&mut tasks, &mut indices, false)
        .await
        .unwrap();
    terminal.insert(first_index, first);
    let selected = select_foreach_terminal(terminal, files).unwrap();
    assert_eq!(
        matches!(selected, StepOutcome::CheckFailed { .. }),
        check_index == 0
    );
    if nested {
        let mut root_reporter = ForeachReporter {
            vars: &mut vars,
            files: &mut vec![],
            journal: &journal,
            node: "outer",
            workspace: &workspace,
            traces: HashMap::new(),
        };
        root_reporter
            .record(
                Ok((
                    0,
                    owner.clone(),
                    ValueBag::default(),
                    Ok((vec![], Some(selected.clone()))),
                )),
                0,
                false,
                false,
            )
            .unwrap();
        journal.event("step_finished", json!({"node": "outer", "status": "check_failed", "reason": {"code":"check_failed", "message":"nested check"}})).unwrap();
    }
    // Reproduce the enclosing scheduler's durable classification before resuming.
    match selected {
        StepOutcome::CheckFailed {
            findings, output, ..
        } => {
            journal.event("step_finished", json!({"node": owner, "status": "check_failed", "findings": findings, "failed_output": output, "failed_files": []})).unwrap();
        }
        StepOutcome::NeedsUser { question, .. } => {
            journal.event("step_finished", json!({"node": owner, "status": "needs_user", "question": question, "files": []})).unwrap();
        }
        StepOutcome::NeedsConfirm { confirm, .. } => {
            journal
                .event(
                    "confirm_request",
                    json!({"node": owner, "confirm": confirm, "files": []}),
                )
                .unwrap();
        }
        _ => panic!("unexpected classification"),
    }
    let state = journal.state();
    assert!(state.unresolved_tasks.is_empty());
    assert_eq!(state.foreach_reports.len(), if nested { 3 } else { 2 });
    for index in 0..2 {
        let fact = &state.foreach_reports[&format!("{owner}[{index}]")];
        assert_eq!(fact["owner"], format!("{owner}[{index}]/child"));
        assert_eq!(fact["index"], index);
        assert!(!fact.to_string().contains(workspace.as_str()));
        if index != check_index {
            assert_eq!(
                fact[if confirmation {
                    "confirm_id"
                } else {
                    "question_id"
                }],
                "shared-id"
            );
            assert!(!fact.to_string().contains("private prompt"));
        }
    }
    let restored: RunState = serde_json::from_value(serde_json::to_value(&state).unwrap()).unwrap();
    assert_eq!(restored.foreach_reports, state.foreach_reports);
    assert!(state.historical_file_pins.contains_key("checked.txt"));
    drop(journal);
    let mut options = run_options(workspace.clone());
    if confirmation {
        options.confirmations.insert("shared-id".into(), true);
    } else {
        options.answers.insert("shared-id".into(), json!({}));
    }
    let result = engine
        .run_with_id("mixed".into(), metadata.clone(), contract, inputs, options)
        .await;
    assert!(
        result.is_err(),
        "the settled check must still fail the parent"
    );
    if repeat_interaction {
        assert!(
            !matches!(result, Err(EngineError::NeedsUser { .. })),
            "the new higher-index interaction must not replace the restored lower-index check: {result:?}"
        );
    }
    if pending_task {
        assert_eq!(
            *stops.lock().unwrap(),
            [true],
            "a restored lower-index check failure must terminally stop the pending sibling"
        );
    }
    assert_eq!(
        checks.load(Ordering::SeqCst),
        1,
        "completed failure re-executed"
    );
    assert_eq!(
        interactions.load(Ordering::SeqCst),
        2,
        "answered owner was not re-entered"
    );
    assert_eq!(
        std::fs::read(workspace.join("checked.txt")).unwrap(),
        b"checked once"
    );
    let after = RunState::fold_journal(&metadata.join("journal.jsonl")).unwrap();
    assert_eq!(
        after.budget.steps_failed,
        state.budget.steps_failed + if nested { 2 } else { 1 }
    );
    if repeat_interaction {
        assert!(after.pending_interactions.values().any(|interaction| {
            matches!(interaction, crate::Interaction::Question { question } if question.id == "shared-id-2")
        }));
    } else {
        assert!(after.pending_interactions.is_empty());
    }
    let events = read_journal_values(&metadata.join("journal.jsonl"), JournalLimits::default())
        .unwrap()
        .events;
    assert_eq!(
        events
            .iter()
            .filter(|e| e["t"] == "step_started"
                && e["node"] == format!("{owner}[{check_index}]/child"))
            .count(),
        1
    );
    let mut canonical = state.foreach_reports;
    for fact in canonical.values_mut() {
        fact.as_object_mut().unwrap().remove("seq");
    }
    canonical
}

#[tokio::test]
async fn answered_nested_owner_reenters_without_repeating_the_completed_check() {
    mixed_case(false, 0, 1, true, false, false).await;
}

#[tokio::test]
async fn resumed_foreach_keeps_lower_index_failure_over_new_interaction() {
    mixed_case(false, 0, 1, false, true, false).await;
}

#[tokio::test]
async fn queued_join_error_does_not_stop_task_when_interaction_is_returned() {
    let dir = temp_run_dir("queued-join-error-selection");
    let _cleanup = TempCleanup(dir.clone());
    let workspace = dir.join("workspace");
    let metadata = dir.join("meta");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&metadata).unwrap();
    let parent = foreach_node("each", "body", "inputs.items", 2, 10);
    let mut manifest = manifest(vec![parent]);
    manifest.inputs = foreach_items_input();
    manifest
        .blocks
        .insert("body".into(), vec![node("child", "test.unused")]);
    let contract = test_contract(&dir, manifest);
    let context = RunContext::for_tests(
        "queued-join-error".into(),
        workspace.clone(),
        metadata.clone(),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .unwrap();
    let journal = JournalWriter::create(
        &metadata.join("journal.jsonl"),
        "queued-join-error",
        false,
        None,
    )
    .unwrap();

    // Model an already-joined interaction and a lower-index JoinError queued
    // behind it. Drained JoinErrors are journaled but do not enter the selector.
    let interaction = StepOutcome::NeedsUser {
        question: api::FormSpec {
            id: "queued-question".into(),
            title: "question".into(),
            mcp_urls: None,
            title_i18n: Default::default(),
            fields: vec![],
        },
        files: vec![],
    };
    let mut current_tasks: JoinSet<ForeachTaskOutcome> = JoinSet::new();
    current_tasks.spawn(async move {
        (
            1,
            "each[1]/child".into(),
            ValueBag::default(),
            Ok((vec![], Some(interaction))),
        )
    });
    let current = current_tasks.join_next_with_id().await.unwrap();
    let mut panicking_tasks: JoinSet<ForeachTaskOutcome> = JoinSet::new();
    panicking_tasks.spawn(async { panic!("queued iteration panic") });
    let queued = panicking_tasks.join_next_with_id().await.unwrap();
    assert!(queued.is_err());
    assert_eq!(joined_terminal_candidate(0, &queued, true), None);
    assert_eq!(
        joined_terminal_candidate(0, &queued, false),
        Some((0, false))
    );

    let queued_indices = [0];
    let preserving = selected_foreach_terminal_preserves_continuation(
        &BTreeMap::new(),
        1,
        &current,
        false,
        std::slice::from_ref(&queued),
        &queued_indices,
    );

    let stops: Arc<Mutex<Vec<bool>>> = Arc::default();
    let entered = Arc::new(Semaphore::new(0));
    let (pending_context, stop) = child_terminal_context(&context);
    let observed = Arc::clone(&stops);
    let ready = Arc::clone(&entered);
    let mut siblings: JoinSet<ForeachTaskOutcome> = JoinSet::new();
    siblings.spawn(async move {
        let _guard = ObservePendingStop(&pending_context, &observed);
        ready.add_permits(1);
        std::future::pending().await
    });
    entered.acquire().await.unwrap().forget();
    abort_siblings(&context, &mut siblings, std::iter::once(&stop), preserving);
    while siblings.join_next().await.is_some() {}
    assert_eq!(
        *stops.lock().unwrap(),
        [false],
        "returned interaction must keep the sibling task resumable"
    );

    let mut vars = ValueBag::default();
    let mut files = vec![];
    let mut reporter = ForeachReporter {
        vars: &mut vars,
        files: &mut files,
        journal: &journal,
        node: "each",
        workspace: &workspace,
        traces: HashMap::new(),
    };
    let selected = reporter
        .record(current.map(|(_, report)| report), 1, false, false)
        .unwrap()
        .unwrap();
    assert!(
        reporter
            .record(queued.map(|(_, report)| report), 0, false, true)
            .unwrap()
            .is_none()
    );
    let outcome = select_foreach_terminal(BTreeMap::from([(1, selected)]), files).unwrap();
    assert!(matches!(outcome, StepOutcome::NeedsUser { .. }));
}

#[tokio::test]
async fn resumed_check_failure_terminally_stops_pending_sibling() {
    mixed_case(false, 0, 1, false, true, true).await;
}

struct LegacyCountingChild {
    calls: std::sync::Arc<AtomicUsize>,
}

#[async_trait]
impl StepExecutor for LegacyCountingChild {
    fn type_id(&self) -> &'static str {
        "test.legacy_child"
    }
    crate::parallel_step_traits!();
    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(StepOutcome::success(None))
    }
}

// Legacy rows predate `result`: check/error facts without a reusable result
// must refuse guarded replay instead of re-executing the child, while a
// resumable interaction reference stays replayable.
#[tokio::test]
async fn legacy_terminal_facts_without_result_refuse_replay() {
    let dir = temp_run_dir("legacy-foreach-replay");
    let _cleanup = TempCleanup(dir.clone());
    let workspace = dir.join("workspace");
    let metadata = dir.join("meta");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&metadata).unwrap();
    let parent = foreach_node("each", "body", "inputs.items", 2, 10);
    let child = node("child", "test.legacy_child");
    let mut manifest = manifest(vec![parent.clone()]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert("body".into(), vec![child]);
    let contract = test_contract(&dir, manifest);
    let calls = std::sync::Arc::new(AtomicUsize::new(0));
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(LegacyCountingChild {
        calls: calls.clone(),
    });
    let engine = Engine::new(registry);
    let journal =
        JournalWriter::create(&metadata.join("journal.jsonl"), "legacy", false, None).unwrap();
    let inputs = BTreeMap::from([("items".into(), json!(["a", "b", "c"]))]);
    journal
        .event(
            "run_started",
            json!({ "generator": "scheduler-test@0.1.0", "generator_path": contract.root, "contract_sha256": contract.sha256, "inputs": inputs, "resource_hashes": [], "step_budget_baseline": api::StepBudgetBaseline::INITIAL, "schema_version": api::JOURNAL_SCHEMA_VERSION, "elapsed_budget_mode": "wall_clock", "retention_days": contract.manifest.retention.days }),
        )
        .unwrap();
    journal
        .event(
            "step_started",
            json!({"node": "each", "type": "test.foreach", "attempt": 1}),
        )
        .unwrap();
    // Legacy drained check fact: no `result`, only the old outcome marker.
    journal
        .event(
            "foreach_sibling_drained",
            json!({"node": "each", "index": 0, "iteration": "each[0]", "drain_cause": "fail_fast", "classification": "completed_terminal", "outcome": "check_failed"}),
        )
        .unwrap();
    // Malformed settled error fact: new kind, still no reusable `result`.
    journal
        .event(
            "foreach_iteration_settled",
            json!({"node": "each", "index": 1, "iteration": "each[1]", "drain_cause": "fail_fast", "classification": "task_error", "code": "execution_failed", "detail": "boom"}),
        )
        .unwrap();
    // Legacy resumable interaction: no `result` by design, must stay usable.
    journal
        .event(
            "foreach_sibling_drained",
            json!({"node": "each", "index": 2, "iteration": "each[2]", "drain_cause": "fail_fast", "classification": "completed_terminal", "outcome": "needs_user", "question_id": "q-1"}),
        )
        .unwrap();
    let state = RunState::fold_journal(&metadata.join("journal.jsonl")).unwrap();
    assert_eq!(state.foreach_reports.len(), 3);
    assert_eq!(state.unresolved_tasks.len(), 2);
    assert!(state.unresolved_tasks.contains_key("each[0]"));
    assert!(state.unresolved_tasks.contains_key("each[1]"));
    assert!(!state.unresolved_tasks.contains_key("each[2]"));
    let error = engine
        .run_with_id(
            "legacy".into(),
            metadata,
            contract,
            inputs,
            run_options(workspace),
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("unreported task `each["),
        "legacy terminal must refuse replay, got: {error}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "refused legacy terminal must not re-execute the child"
    );
}
