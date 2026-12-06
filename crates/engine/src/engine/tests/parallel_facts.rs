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
    fn traits(&self) -> StepTraits {
        StepTraits {
            parallel_safe: true,
            ..StepTraits::default()
        }
    }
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

fn setup(ids: &[&str]) -> (Manifest, StepRegistry, WaveFactStep) {
    let mut manifest = manifest(ids.iter().map(|id| node(id, "test.wave_fact")).collect());
    manifest.parallel = ids.iter().map(|id| (*id).into()).collect();
    let (registry, probe) = probe_registry();
    (manifest, registry, probe)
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
    let result = tokio::time::timeout(
        crate::test_support::TEST_LIVENESS_GUARD,
        run_wave(manifest, registry, dir.clone()),
    )
    .await
    .unwrap();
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
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn parallel_fail_fast_abort_marks_sibling_terminal() {
    let (manifest, registry, probe) = setup(&["failure", "pending"]);
    let dir = temp_run_dir("wave-terminal-stop");
    let _guard = TempGuard(dir.clone());
    let error = tokio::time::timeout(
        crate::test_support::TEST_LIVENESS_GUARD,
        run_wave(manifest, registry, dir),
    )
    .await
    .unwrap()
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
    let mut manifest = manifest(vec![each]);
    manifest.inputs = foreach_items_input();
    manifest
        .blocks
        .insert("body".into(), vec![node("child", "test.wave_fact")]);
    let (mut registry, probe) = probe_registry();
    registry.register(TestForeachStep);
    let dir = temp_run_dir("foreach-sibling-stop");
    let _guard = TempGuard(dir.clone());
    let error = tokio::time::timeout(
        crate::test_support::TEST_LIVENESS_GUARD,
        run_engine_with(
            manifest,
            registry,
            BTreeMap::from([("items".into(), json!(["failure", "pending"]))]),
            dir,
            100,
        ),
    )
    .await
    .unwrap()
    .expect_err("the trigger must exhaust the foreach retry");
    assert!(error.to_string().contains("fail-fast trigger"));
    assert_eq!(*probe.stops.lock().unwrap(), [false, true]);
}

#[tokio::test]
async fn parallel_facts_attribute_panic_without_payload() {
    let (manifest, registry, _) = setup(&["panic", "pending"]);
    let dir = temp_run_dir("wave-facts-panic");
    let result = tokio::time::timeout(
        crate::test_support::TEST_LIVENESS_GUARD,
        run_wave(manifest, registry, dir.clone()),
    )
    .await
    .unwrap();
    assert!(result.is_err());
    let events = journal_events(&dir);
    assert_eq!(facts(&events).len(), 2);
    assert_eq!(fact(&events, "panic")["classification"], "task_panic");
    assert_eq!(
        fact(&events, "pending")["classification"],
        "scheduler_abort"
    );
    assert_join_before_settlement(&events);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn parallel_facts_attribute_parent_cancellation() {
    let (manifest, registry, probe) = setup(&["pending", "other_pending"]);
    let dir = temp_run_dir("wave-facts-parent");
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
    let (result, ()) = tokio::time::timeout(crate::test_support::TEST_LIVENESS_GUARD, async {
        tokio::join!(run, cancel)
    })
    .await
    .unwrap();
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
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn parallel_facts_success_replays_and_streams_without_state_changes() {
    let (manifest, registry, _) = setup(&["success", "other_success"]);
    let dir = temp_run_dir("wave-facts-replay");
    for _ in 0..2 {
        tokio::time::timeout(
            crate::test_support::TEST_LIVENESS_GUARD,
            run_wave(manifest.clone(), registry.clone(), dir.clone()),
        )
        .await
        .unwrap()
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
    let _ = std::fs::remove_dir_all(&dir);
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
}

#[async_trait]
impl StepExecutor for QueuedWaveStep {
    fn type_id(&self) -> &'static str {
        "test.queued_wave"
    }

    fn traits(&self) -> StepTraits {
        StepTraits {
            parallel_safe: true,
            ..StepTraits::default()
        }
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        match node.id.as_str() {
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
                        id: "wave-question".into(),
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

#[tokio::test]
async fn parallel_queued_interaction_preserves_pending_task() {
    let entered = Arc::new(Semaphore::new(0));
    let failure_signal = Arc::new(Semaphore::new(0));
    let stops: Arc<Mutex<Vec<bool>>> = Arc::default();
    let probe = QueuedWaveStep {
        entered: Arc::clone(&entered),
        failure_signal: Arc::clone(&failure_signal),
        stops: Arc::clone(&stops),
    };
    let mut registry = StepRegistry::new();
    registry.register(probe);
    let mut manifest = manifest(
        ["failure", "interaction", "pending"]
            .into_iter()
            .map(|id| node(id, "test.queued_wave"))
            .collect(),
    );
    manifest.parallel = ["failure", "interaction", "pending"]
        .into_iter()
        .map(String::from)
        .collect();
    let dir = temp_run_dir("wave-queued-interaction");
    let _guard = TempGuard(dir.clone());
    let contract = test_contract(&dir, manifest);
    let mut options = run_options(dir.join("workspace"));
    options.max_parallel_steps = 3;
    let result = tokio::time::timeout(
        crate::test_support::TEST_LIVENESS_GUARD,
        Engine::new(registry).run_with_id(
            "wave-queued".into(),
            dir.join("meta"),
            contract,
            BTreeMap::new(),
            options,
        ),
    )
    .await
    .unwrap();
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
    let joins: Vec<_> = events
        .iter()
        .filter(|event| event["t"] == "parallel_task_joined")
        .collect();
    assert_eq!(joins[0]["node"], "failure");
    assert_eq!(joins[1]["node"], "interaction");
    assert_join_before_settlement(&events);
}

#[tokio::test]
async fn foreach_queued_interaction_preserves_pending_task_when_it_wins() {
    foreach_queued_terminal_case(
        ["interaction", "failure", "pending"],
        true,
        false,
        "interaction-wins",
    )
    .await;
}

#[tokio::test]
async fn foreach_queued_higher_index_interaction_does_not_preserve_task_when_failure_wins() {
    foreach_queued_terminal_case(
        ["failure", "interaction", "pending"],
        false,
        true,
        "failure-wins",
    )
    .await;
}

async fn foreach_queued_terminal_case(
    items: [&str; 3],
    expect_interaction: bool,
    expect_terminal_stop: bool,
    case: &str,
) {
    // A ready continuation preserves the pending task only if index order will
    // actually return that continuation. Semaphores fix report order; no sleeps.
    let entered = Arc::new(Semaphore::new(0));
    let failure_signal = Arc::new(Semaphore::new(0));
    let stops: Arc<Mutex<Vec<bool>>> = Arc::default();
    #[derive(Clone)]
    struct QueuedForeachChild {
        entered: Arc<Semaphore>,
        failure_signal: Arc<Semaphore>,
        stops: Arc<Mutex<Vec<bool>>>,
    }
    struct ObserveForeachStop<'a>(&'a RunContext, &'a Mutex<Vec<bool>>);
    impl Drop for ObserveForeachStop<'_> {
        fn drop(&mut self) {
            self.1.lock().unwrap().push(self.0.is_terminal_stop());
        }
    }
    #[async_trait]
    impl StepExecutor for QueuedForeachChild {
        fn type_id(&self) -> &'static str {
            "test.queued_foreach_child"
        }
        crate::parallel_step_traits!();
        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            match ctx.vars.item().and_then(Value::as_str).unwrap_or("") {
                "pending" => {
                    let _guard = ObserveForeachStop(ctx.run, &self.stops);
                    self.entered.add_permits(2);
                    std::future::pending().await
                }
                "failure" => {
                    self.entered.acquire().await.unwrap().forget();
                    self.failure_signal.add_permits(1);
                    Err(StepError::failed(&node.id, "fail-fast trigger"))
                }
                _ => {
                    self.entered.acquire().await.unwrap().forget();
                    self.failure_signal.acquire().await.unwrap().forget();
                    Ok(StepOutcome::NeedsUser {
                        question: api::FormSpec {
                            id: "foreach-question".into(),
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
    }

    let child = QueuedForeachChild {
        entered: Arc::clone(&entered),
        failure_signal: Arc::clone(&failure_signal),
        stops: Arc::clone(&stops),
    };
    let each = foreach_node("each", "body", "inputs.items", 3, 10);
    let mut manifest = manifest(vec![each]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "body".into(),
        vec![node("child", "test.queued_foreach_child")],
    );
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(child);
    let dir = temp_run_dir(&format!("foreach-queued-{case}"));
    let _guard = TempGuard(dir.clone());
    let result = tokio::time::timeout(
        crate::test_support::TEST_LIVENESS_GUARD,
        run_engine_with(
            manifest,
            registry,
            BTreeMap::from([("items".into(), json!(items))]),
            dir.clone(),
            100,
        ),
    )
    .await
    .unwrap();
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
    let reports: Vec<_> = events
        .iter()
        .filter(|event| {
            event["t"] == "foreach_iteration_settled" || event["t"] == "foreach_sibling_drained"
        })
        .collect();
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
    let contract = test_contract(&dir, manifest);
    let mut options = run_options(dir.join("workspace"));
    options.max_parallel_steps = 2;
    Engine::new(registry)
        .run_with_id(
            "wave-facts".into(),
            dir.join("meta"),
            contract,
            BTreeMap::new(),
            options,
        )
        .await
}
