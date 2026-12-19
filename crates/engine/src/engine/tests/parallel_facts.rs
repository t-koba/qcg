use super::*;
use std::sync::Mutex;
use tokio::sync::Semaphore;

// A pending sibling announces entry before the terminal/panicking task settles.
// No sleep or scheduler-speed assumption determines which task is aborted.
#[derive(Clone)]
struct WaveFactStep {
    ready: Arc<Semaphore>,
    stops: Arc<Mutex<Vec<bool>>>,
}

// Observe the run context at future drop, as the MCP polling guard does.
struct ObserveStop<'a>(&'a RunContext, &'a Mutex<Vec<bool>>);

impl Drop for ObserveStop<'_> {
    fn drop(&mut self) {
        self.1.lock().unwrap().push(self.0.is_terminal_stop());
    }
}

#[async_trait]
impl StepExecutor for WaveFactStep {
    fn type_id(&self) -> &'static str {
        "test.wave_fact"
    }
    crate::parallel_step_traits!();
    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        match ctx.vars.item().and_then(Value::as_str).unwrap_or(&node.id) {
            "failure" => {
                self.ready.acquire().await.unwrap().forget();
                Err(StepError::failed(&node.id, "fail-fast trigger"))
            }
            "terminal" | "panic" => {
                self.ready.acquire().await.unwrap().forget();
                if node.id == "panic" {
                    panic!("private panic detail");
                }
                Ok(StepOutcome::NeedsUser {
                    question: api::FormSpec {
                        id: "wave-question".into(),
                        title: "private prompt".into(),
                        mcp_urls: None,
                        title_i18n: Default::default(),
                        fields: vec![],
                    },
                    files: vec![],
                })
            }
            "success" | "other_success" => Ok(StepOutcome::Success {
                output: Some(json!({"private": "output"})),
                files: vec![],
            }),
            _ => {
                let _guard = ObserveStop(ctx.run, &self.stops);
                self.ready.add_permits(1);
                std::future::pending().await
            }
        }
    }
}

fn probe_registry() -> (StepRegistry, WaveFactStep) {
    let probe = WaveFactStep {
        ready: Arc::new(Semaphore::new(0)),
        stops: Arc::default(),
    };
    let mut registry = StepRegistry::new();
    registry.register(probe.clone());
    (registry, probe)
}

fn parallel_manifest(ids: &[&str], kind: &str) -> Manifest {
    let mut manifest = manifest(ids.iter().map(|id| node(id, kind)).collect());
    manifest.parallel = ids.iter().map(|id| (*id).into()).collect();
    manifest
}

fn foreach_manifest(each: NodeDef, child_kind: &str) -> Manifest {
    let mut manifest = manifest(vec![each]);
    manifest.inputs = foreach_items_input();
    manifest
        .blocks
        .insert("body".into(), vec![node("child", child_kind)]);
    manifest
}

fn setup(ids: &[&str]) -> (Manifest, StepRegistry, WaveFactStep) {
    let (registry, probe) = probe_registry();
    (parallel_manifest(ids, "test.wave_fact"), registry, probe)
}

async fn within_liveness<F: std::future::Future>(what: &str, future: F) -> F::Output {
    tokio::time::timeout(crate::test_support::TEST_LIVENESS_GUARD, future)
        .await
        .unwrap_or_else(|_| panic!("{what}"))
}

fn facts(events: &[Value]) -> Vec<&Value> {
    events
        .iter()
        .filter(|event| event["t"] == "parallel_task_joined")
        .collect()
}

fn fact<'a>(events: &'a [Value], node: &str) -> &'a Value {
    let found: Vec<_> = facts(events)
        .into_iter()
        .filter(|event| event["node"] == node)
        .collect();
    assert_eq!(found.len(), 1, "one join fact for {node}");
    found[0]
}

fn foreach_reports(events: &[Value]) -> Vec<&Value> {
    events
        .iter()
        .filter(|event| {
            matches!(
                event["t"].as_str(),
                Some("foreach_iteration_settled" | "foreach_sibling_drained")
            )
        })
        .collect()
}

fn assert_join_before_settlement(events: &[Value]) {
    let last_join = events
        .iter()
        .rposition(|event| event["t"] == "parallel_task_joined")
        .unwrap();
    let first_settlement = events
        .iter()
        .position(|event| {
            matches!(
                event["t"].as_str(),
                Some("step_finished" | "step_interrupted")
            )
        })
        .unwrap();
    assert!(
        last_join < first_settlement,
        "facts are recorded at joins, not synthesized during node-order settlement"
    );
    for event in facts(events) {
        let text = event.to_string();
        assert!(text.len() < 1024);
        assert!(!text.contains("private"));
        assert!(event.get("task_id").is_none());
        assert!(event.get("continuation_owner").is_none());
    }
}

#[tokio::test]
async fn parallel_facts_attribute_fail_fast_abort_beside_interaction() {
    let (manifest, registry, probe) = setup(&["terminal", "pending"]);
    let dir = temp_run_dir("wave-facts-terminal");
    let _guard = TempGuard(dir.clone());
    let result = within_liveness(
        "the interaction wave must settle",
        run_wave(manifest, registry, dir.clone()),
    )
    .await;
    assert!(matches!(result, Err(EngineError::NeedsUser { .. })));
    assert_eq!(*probe.stops.lock().unwrap(), [false]);
    let events = journal_events(&dir);
    assert_eq!(facts(&events).len(), 2);
    let terminal = fact(&events, "terminal");
    assert_eq!(terminal["classification"], "completed_terminal");
    assert_eq!(terminal["outcome"], "needs_user");
    assert_eq!(terminal["question_id"], "wave-question");
    let pending = fact(&events, "pending");
    assert_eq!(pending["classification"], "scheduler_abort");
    assert_eq!(pending["cancellation_cause"], "fail_fast");
    assert_join_before_settlement(&events);
}

#[tokio::test]
async fn parallel_fail_fast_abort_marks_sibling_terminal() {
    let (manifest, registry, probe) = setup(&["failure", "pending"]);
    let dir = temp_run_dir("wave-terminal-stop");
    let _guard = TempGuard(dir.clone());
    let error = within_liveness(
        "the fail-fast wave must settle",
        run_wave(manifest, registry, dir),
    )
    .await
    .expect_err("the trigger must fail the wave");
    assert!(error.to_string().contains("fail-fast trigger"));
    assert_eq!(*probe.stops.lock().unwrap(), [true]);
}

#[tokio::test]
async fn foreach_fail_fast_abort_preserves_sibling_until_retry_exhaustion() {
    let mut each = foreach_node("each", "body", "inputs.items", 2, 10);
    each.retry = Some(RetryPolicy {
        max_attempts: 2,
        backoff_ms: 0,
        timeout_secs: None,
        on_indeterminate: contract::RetryOnIndeterminate::Fail,
    });
    let manifest = foreach_manifest(each, "test.wave_fact");
    let (mut registry, probe) = probe_registry();
    registry.register(TestForeachStep);
    let dir = temp_run_dir("foreach-sibling-stop");
    let _guard = TempGuard(dir.clone());
    let error = within_liveness(
        "the foreach retry must exhaust",
        run_engine_with(
            manifest,
            registry,
            BTreeMap::from([("items".into(), json!(["failure", "pending"]))]),
            dir,
            100,
        ),
    )
    .await
    .expect_err("the trigger must exhaust the foreach retry");
    assert!(error.to_string().contains("fail-fast trigger"));
    assert_eq!(*probe.stops.lock().unwrap(), [false, true]);
}

#[tokio::test]
async fn parallel_facts_attribute_panic_without_payload() {
    let (manifest, registry, _) = setup(&["panic", "pending"]);
    let dir = temp_run_dir("wave-facts-panic");
    let _guard = TempGuard(dir.clone());
    let result = within_liveness(
        "the panicking wave must settle",
        run_wave(manifest, registry, dir.clone()),
    )
    .await;
    assert!(result.is_err());
    let events = journal_events(&dir);
    assert_eq!(facts(&events).len(), 2);
    assert_eq!(fact(&events, "panic")["classification"], "task_panic");
    assert_eq!(
        fact(&events, "pending")["classification"],
        "scheduler_abort"
    );
    assert_join_before_settlement(&events);
}

#[tokio::test]
async fn parallel_facts_attribute_parent_cancellation() {
    let (manifest, registry, probe) = setup(&["pending", "other_pending"]);
    let dir = temp_run_dir("wave-facts-parent");
    let _guard = TempGuard(dir.clone());
    let contract = test_contract(&dir, manifest);
    let cancellation = CancellationToken::new();
    let engine = Engine::new(registry);
    let mut options = run_options(dir.join("workspace"));
    options.cancellation = cancellation.clone();
    options.max_parallel_steps = 2;
    let run = engine.run_with_id(
        "wave-parent".into(),
        dir.join("meta"),
        contract,
        BTreeMap::new(),
        options,
    );
    let cancel = async {
        probe.ready.acquire_many(2).await.unwrap().forget();
        cancellation.cancel();
    };
    let (result, ()) = within_liveness("the wave must observe parent cancellation", async {
        tokio::join!(run, cancel)
    })
    .await;
    assert!(matches!(result, Err(EngineError::Canceled)));
    assert_eq!(*probe.stops.lock().unwrap(), [true, true]);
    let events = journal_events(&dir);
    assert_eq!(facts(&events).len(), 2);
    for id in ["pending", "other_pending"] {
        let joined = fact(&events, id);
        assert_eq!(joined["classification"], "parent_canceled");
        assert_eq!(joined["drain_cause"], "parent_cancellation");
        assert_eq!(joined["cancellation_cause"], "parent_cancellation");
    }
}

#[tokio::test]
async fn parallel_facts_success_replays_and_streams_without_state_changes() {
    let (manifest, registry, _) = setup(&["success", "other_success"]);
    let dir = temp_run_dir("wave-facts-replay");
    let _guard = TempGuard(dir.clone());
    for _ in 0..2 {
        within_liveness(
            "the replayed wave must settle",
            run_wave(manifest.clone(), registry.clone(), dir.clone()),
        )
        .await
        .unwrap();
    }
    let events = journal_events(&dir);
    assert_eq!(
        facts(&events).len(),
        2,
        "replay does not execute the wave again"
    );
    assert_join_before_settlement(&events);
    let mut state = RunState::default();
    for event in &events {
        let mut expected = state.clone();
        state.apply(event).unwrap();
        if event["t"] == "parallel_task_joined" {
            expected.last_seq = state.last_seq;
            assert_eq!(
                serde_json::to_value(&state).unwrap(),
                serde_json::to_value(expected).unwrap()
            );
            assert_eq!(event["classification"], "completed_success");
            let streamed = api::RunEvent::from_flat(event).unwrap();
            assert_eq!(streamed.kind, "parallel_task_joined");
            assert_eq!(
                streamed.path.unwrap().to_string(),
                event["node"].as_str().unwrap()
            );
        }
    }
}

// Failure-first with an already-ready durable continuation: the pending sibling's
// persisted MCP task must stay resumable. Deterministic via semaphores, no sleeps:
// pending announces entry (2 permits), failure settles first and wakes the queued
// interaction, so the failure join is queued ahead of the already-ready interaction.
#[derive(Clone)]
struct QueuedWaveStep {
    entered: Arc<Semaphore>,
    failure_signal: Arc<Semaphore>,
    stops: Arc<Mutex<Vec<bool>>>,
    question_id: &'static str,
}

#[async_trait]
impl StepExecutor for QueuedWaveStep {
    fn type_id(&self) -> &'static str {
        "test.queued_wave"
    }

    crate::parallel_step_traits!();

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        match ctx
            .vars
            .item()
            .and_then(Value::as_str)
            .unwrap_or(node.id.as_str())
        {
            "failure" => {
                self.entered.acquire().await.unwrap().forget();
                self.failure_signal.add_permits(1);
                Err(StepError::failed(&node.id, "fail-fast trigger"))
            }
            "interaction" => {
                self.entered.acquire().await.unwrap().forget();
                self.failure_signal.acquire().await.unwrap().forget();
                Ok(StepOutcome::NeedsUser {
                    question: api::FormSpec {
                        id: self.question_id.into(),
                        title: "private prompt".into(),
                        mcp_urls: None,
                        title_i18n: Default::default(),
                        fields: vec![],
                    },
                    files: vec![],
                })
            }
            _ => {
                let _guard = ObserveStop(ctx.run, &self.stops);
                self.entered.add_permits(2);
                std::future::pending().await
            }
        }
    }
}

fn queued_probe(question_id: &'static str) -> (QueuedWaveStep, Arc<Mutex<Vec<bool>>>) {
    let probe = QueuedWaveStep {
        entered: Arc::new(Semaphore::new(0)),
        failure_signal: Arc::new(Semaphore::new(0)),
        stops: Arc::default(),
        question_id,
    };
    let stops = Arc::clone(&probe.stops);
    (probe, stops)
}

#[tokio::test]
async fn parallel_queued_interaction_preserves_pending_task() {
    let (probe, stops) = queued_probe("wave-question");
    let mut registry = StepRegistry::new();
    registry.register(probe);
    let manifest = parallel_manifest(&["failure", "interaction", "pending"], "test.queued_wave");
    let dir = temp_run_dir("wave-queued-interaction");
    let _guard = TempGuard(dir.clone());
    let result = within_liveness(
        "the queued-interaction wave must settle",
        run_parallel(manifest, registry, dir.clone(), 3, "wave-queued"),
    )
    .await;
    assert!(
        matches!(result, Err(EngineError::NeedsUser { .. })),
        "queued interaction must win over the earlier failure: {result:?}"
    );
    assert_eq!(
        *stops.lock().unwrap(),
        [false],
        "pending sibling must stay resumable when a durable continuation was already ready"
    );
    let events = journal_events(&dir);
    assert_eq!(facts(&events).len(), 3);
    assert_eq!(fact(&events, "failure")["classification"], "task_error");
    let interaction = fact(&events, "interaction");
    assert_eq!(interaction["classification"], "completed_terminal");
    assert_eq!(interaction["outcome"], "needs_user");
    let pending = fact(&events, "pending");
    assert_eq!(pending["classification"], "scheduler_abort");
    let joins = facts(&events);
    assert_eq!(joins[0]["node"], "failure");
    assert_eq!(joins[1]["node"], "interaction");
    assert_join_before_settlement(&events);
}

#[tokio::test]
async fn parallel_wave_start_failure_stops_siblings_despite_queued_interaction() {
    let (probe, stops) = queued_probe("wave-question");
    let mut registry = StepRegistry::new();
    registry.register(probe);
    let manifest = parallel_manifest(
        &["failure", "interaction", "pending", "zz_not_started"],
        "test.queued_wave",
    );

    let hook = Arc::new(crate::engine::FailFastTestHook::default());
    hook.pause_wave_start
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let dir = temp_run_dir("wave-start-error-queued-interaction");
    let _guard = TempGuard(dir.clone());
    let run = spawn_hooked_run(
        &dir,
        "wave-start-error-queued-interaction",
        manifest,
        registry,
        BTreeMap::new(),
        4,
        &hook,
    );

    within_liveness(
        "the scheduler must pause after spawning the first three wave tasks",
        hook.wave_start.notified(),
    )
    .await;
    let handles = {
        let handles = hook.handles.lock().unwrap();
        assert_eq!(handles.len(), 3, "three siblings start before the failure");
        handles.clone()
    };
    wait_handle_finished(&handles[0]).await;
    wait_handle_finished(&handles[1]).await;
    assert!(
        !handles[2].is_finished(),
        "the stop observer remains in flight"
    );

    hook.fail_next_wave_start
        .store(true, std::sync::atomic::Ordering::Relaxed);
    hook.wave_start_resume.notify_one();
    let result = within_liveness("the run must settle after the wave-start failure", run)
        .await
        .expect("run task stays alive");
    let error = result.expect_err("start failure must win over the queued interaction");
    assert!(
        matches!(error, EngineError::Failed(ref message) if message == "test-injected step_started journal failure"),
        "the expected cause is the injected start-event failure, got {error:?}"
    );
    assert_eq!(
        *stops.lock().unwrap(),
        [true],
        "a sibling aborted by the returned start error must receive terminal stop"
    );

    let events = journal_events(&dir);
    assert_eq!(
        facts(&events).len(),
        3,
        "all started siblings retain join facts"
    );
    assert_eq!(fact(&events, "failure")["classification"], "task_error");
    assert_eq!(fact(&events, "interaction")["outcome"], "needs_user");
    assert_eq!(
        fact(&events, "pending")["classification"],
        "scheduler_abort"
    );
    assert!(
        !events
            .iter()
            .any(|event| { event["t"] == "step_started" && event["node"] == "zz_not_started" }),
        "the start failure prevents the fourth node from starting"
    );
    assert_join_before_settlement(&events);
}

#[tokio::test]
async fn foreach_queued_terminal_selection_decides_pending_task_preservation() {
    // A ready continuation preserves the pending task only when index
    // order actually returns that continuation.
    for (items, expect_interaction, expect_terminal_stop, case) in [
        (
            ["interaction", "failure", "pending"],
            true,
            false,
            "interaction-wins",
        ),
        (
            ["failure", "interaction", "pending"],
            false,
            true,
            "failure-wins",
        ),
    ] {
        foreach_queued_terminal_case(items, expect_interaction, expect_terminal_stop, case).await;
    }
}

async fn foreach_queued_terminal_case(
    items: [&str; 3],
    expect_interaction: bool,
    expect_terminal_stop: bool,
    case: &str,
) {
    // A ready continuation preserves the pending task only if index order will
    // actually return that continuation. Semaphores fix report order; no sleeps.
    let (child, stops) = queued_probe("foreach-question");
    let manifest = foreach_manifest(
        foreach_node("each", "body", "inputs.items", 3, 10),
        "test.queued_wave",
    );
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(child);
    let dir = temp_run_dir(&format!("foreach-queued-{case}"));
    let _guard = TempGuard(dir.clone());
    let result = within_liveness(
        "the queued foreach wave must settle",
        run_engine_with(
            manifest,
            registry,
            BTreeMap::from([("items".into(), json!(items))]),
            dir.clone(),
            100,
        ),
    )
    .await;
    assert_eq!(
        matches!(result, Err(EngineError::NeedsUser { .. })),
        expect_interaction,
        "index-ordered result was unexpected: {result:?}"
    );
    assert_eq!(
        *stops.lock().unwrap(),
        [expect_terminal_stop],
        "pending task stop did not match the selected terminal result"
    );
    let events = journal_events(&dir);
    let reports = foreach_reports(&events);
    let failure_index = items.iter().position(|item| *item == "failure").unwrap();
    let interaction_index = items
        .iter()
        .position(|item| *item == "interaction")
        .unwrap();
    assert_eq!(reports[0]["t"], "foreach_iteration_settled");
    assert_eq!(
        reports[0]["index"], failure_index,
        "failure must be joined first"
    );
    assert_eq!(reports[1]["t"], "foreach_sibling_drained");
    assert_eq!(reports[1]["index"], interaction_index);
}

async fn run_wave(
    manifest: Manifest,
    registry: StepRegistry,
    dir: Utf8PathBuf,
) -> Result<OutputManifest, EngineError> {
    run_parallel(manifest, registry, dir, 2, "wave-facts").await
}

async fn run_parallel(
    manifest: Manifest,
    registry: StepRegistry,
    dir: Utf8PathBuf,
    max_parallel_steps: usize,
    run_id: &str,
) -> Result<OutputManifest, EngineError> {
    let contract = test_contract(&dir, manifest);
    let mut options = run_options(dir.join("workspace"));
    options.max_parallel_steps = max_parallel_steps;
    Engine::new(registry)
        .run_with_id(
            run_id.into(),
            dir.join("meta"),
            contract,
            BTreeMap::new(),
            options,
        )
        .await
}

fn spawn_hooked_run(
    dir: &Utf8PathBuf,
    run_id: &'static str,
    manifest: Manifest,
    registry: StepRegistry,
    inputs: BTreeMap<String, Value>,
    max_parallel_steps: usize,
    hook: &Arc<crate::engine::FailFastTestHook>,
) -> tokio::task::JoinHandle<Result<OutputManifest, EngineError>> {
    let contract = test_contract(dir, manifest);
    let mut options = run_options(dir.join("workspace"));
    options.max_parallel_steps = max_parallel_steps;
    let engine = Engine::new(registry).with_test_hook(Arc::clone(hook));
    let run_dir = dir.clone();
    tokio::spawn(async move {
        engine
            .run_with_id(
                run_id.into(),
                run_dir.join("meta"),
                contract,
                inputs,
                options,
            )
            .await
    })
}

// Late-terminal cutoff regressions: the fail-fast cutoff is the candidate set
// collected before sibling stop/abort. Late joins keep facts and quiescence
// but never change the selected terminal outcome.
async fn wait_handle_finished(handle: &tokio::task::AbortHandle) {
    within_liveness(
        "the late sibling JoinSet task must finish while the scheduler is paused",
        async {
            while !handle.is_finished() {
                tokio::task::yield_now().await;
            }
        },
    )
    .await;
}

// No sleeps: the scheduler pauses after the cutoff is collected, the test completes
// one late sibling in that pause, waits for its JoinSet task to finish, then resumes.
async fn resume_after_cutoff(
    run: tokio::task::JoinHandle<Result<OutputManifest, EngineError>>,
    hook: &Arc<crate::engine::FailFastTestHook>,
    release: &Semaphore,
    late_handle: usize,
    siblings: &str,
) -> Result<OutputManifest, EngineError> {
    within_liveness(
        "the scheduler must reach the fail-fast cutoff",
        hook.cutoff.notified(),
    )
    .await;
    release.add_permits(1);
    let handle = {
        let handles = hook.handles.lock().unwrap();
        assert_eq!(
            handles.len(),
            3,
            "all {siblings} must be spawned before the cutoff"
        );
        handles[late_handle].clone()
    };
    wait_handle_finished(&handle).await;
    hook.resume.notify_one();
    within_liveness("the run must settle", run)
        .await
        .expect("run task stays alive")
}

#[derive(Clone)]
struct LateWaveStep {
    entered: Arc<Semaphore>,
    release_late: Arc<Semaphore>,
    stops: Arc<Mutex<Vec<bool>>>,
}

#[async_trait]
impl StepExecutor for LateWaveStep {
    fn type_id(&self) -> &'static str {
        "test.late_wave"
    }
    crate::parallel_step_traits!();
    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        match node.id.as_str() {
            "failure" => {
                // Wait until the pending sibling is in flight, then fail. The
                // late interaction is still blocked, so the cutoff is {failure}.
                self.entered.acquire().await.unwrap().forget();
                Err(StepError::failed(&node.id, "fail-fast trigger"))
            }
            "late" => {
                // Completes only in the scheduler pause, after the cutoff.
                self.release_late.acquire().await.unwrap().forget();
                Ok(StepOutcome::NeedsUser {
                    question: api::FormSpec {
                        id: "wave-late-question".into(),
                        title: "late prompt".into(),
                        mcp_urls: None,
                        title_i18n: Default::default(),
                        fields: vec![],
                    },
                    files: vec![],
                })
            }
            _ => {
                let _guard = ObserveStop(ctx.run, &self.stops);
                self.entered.add_permits(1);
                std::future::pending().await
            }
        }
    }
}

#[tokio::test]
async fn parallel_late_interaction_does_not_override_cutoff_failure() {
    let release_late = Arc::new(Semaphore::new(0));
    let probe = LateWaveStep {
        entered: Arc::new(Semaphore::new(0)),
        release_late: Arc::clone(&release_late),
        stops: Arc::default(),
    };
    let stops = Arc::clone(&probe.stops);
    let mut registry = StepRegistry::new();
    registry.register(probe);
    let manifest = parallel_manifest(&["failure", "late", "pending"], "test.late_wave");
    let hook = Arc::new(crate::engine::FailFastTestHook::default());
    let dir = temp_run_dir("wave-late-cutoff");
    let _guard = TempGuard(dir.clone());
    let run = spawn_hooked_run(
        &dir,
        "wave-late-cutoff",
        manifest,
        registry,
        BTreeMap::new(),
        3,
        &hook,
    );
    let result = resume_after_cutoff(run, &hook, &release_late, 1, "wave siblings").await;
    let error = result.expect_err("cutoff failure must win over the late interaction");
    assert!(
        error.to_string().contains("fail-fast trigger"),
        "late interaction must not override the cutoff: {error:?}"
    );
    assert!(
        !matches!(
            error,
            EngineError::NeedsUser { .. } | EngineError::NeedsConfirm { .. }
        ),
        "run must not return the late interaction: {error:?}"
    );
    // The in-flight pending sibling saw the cutoff terminal stop.
    assert_eq!(
        *stops.lock().unwrap(),
        [true],
        "pending terminal stop must follow the cutoff, not the late interaction"
    );
    let events = journal_events(&dir);
    assert_eq!(facts(&events).len(), 3, "late joins still require facts");
    assert_eq!(fact(&events, "failure")["classification"], "task_error");
    let late = fact(&events, "late");
    assert_eq!(late["classification"], "completed_terminal");
    assert_eq!(late["outcome"], "needs_user");
    assert_eq!(late["question_id"], "wave-late-question");
    assert_eq!(
        fact(&events, "pending")["classification"],
        "scheduler_abort"
    );
    assert_join_before_settlement(&events);
}

#[derive(Clone)]
struct LateForeachChild {
    entered: Arc<Semaphore>,
    release_failure: Arc<Semaphore>,
    stops: Arc<Mutex<Vec<bool>>>,
}

#[async_trait]
impl StepExecutor for LateForeachChild {
    fn type_id(&self) -> &'static str {
        "test.late_foreach_child"
    }
    crate::parallel_step_traits!();
    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        match ctx.vars.item().and_then(Value::as_str).unwrap_or("") {
            "pending" => {
                let _guard = ObserveStop(ctx.run, &self.stops);
                self.entered.add_permits(2);
                std::future::pending().await
            }
            "failure" => {
                // Finishes only in the scheduler pause, after the cutoff.
                self.release_failure.acquire().await.unwrap().forget();
                Err(StepError::failed(&node.id, "fail-fast trigger"))
            }
            _ => {
                // Higher-index interaction settles first, so the cutoff holds it.
                self.entered.acquire().await.unwrap().forget();
                Ok(StepOutcome::NeedsUser {
                    question: api::FormSpec {
                        id: "foreach-late-question".into(),
                        title: "late prompt".into(),
                        mcp_urls: None,
                        title_i18n: Default::default(),
                        fields: vec![],
                    },
                    files: vec![],
                })
            }
        }
    }
}

#[tokio::test]
async fn foreach_late_failure_does_not_override_cutoff_interaction() {
    // Items: failure at 0 finishes late, pending at 1 stays in flight,
    // interaction at 2 settles first and owns the cutoff.
    let release_failure = Arc::new(Semaphore::new(0));
    let child = LateForeachChild {
        entered: Arc::new(Semaphore::new(0)),
        release_failure: Arc::clone(&release_failure),
        stops: Arc::default(),
    };
    let stops = Arc::clone(&child.stops);
    let manifest = foreach_manifest(
        foreach_node("each", "body", "inputs.items", 3, 10),
        "test.late_foreach_child",
    );
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(child);
    let hook = Arc::new(crate::engine::FailFastTestHook::default());
    let dir = temp_run_dir("foreach-late-cutoff");
    let _guard = TempGuard(dir.clone());
    let run = spawn_hooked_run(
        &dir,
        "foreach-late-cutoff",
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["failure", "pending", "interaction"]))]),
        3,
        &hook,
    );
    let result = resume_after_cutoff(run, &hook, &release_failure, 0, "foreach iterations").await;
    assert!(
        matches!(result, Err(EngineError::NeedsUser { .. })),
        "cutoff interaction must win over the late lower-index failure: {result:?}"
    );
    assert_eq!(
        *stops.lock().unwrap(),
        [false],
        "pending task must stay resumable under the cutoff interaction"
    );
    let events = journal_events(&dir);
    let reports = foreach_reports(&events);
    assert_eq!(
        reports.len(),
        3,
        "late joins still require facts and quiescence"
    );
    assert_eq!(reports[0]["t"], "foreach_iteration_settled");
    assert_eq!(
        reports[0]["index"], 2,
        "interaction must be the cutoff terminal"
    );
    // The late lower-index failure is recorded but never selected.
    let late = reports
        .iter()
        .find(|event| event["index"] == 0)
        .expect("late failure fact");
    assert_eq!(late["t"], "foreach_sibling_drained");
}
