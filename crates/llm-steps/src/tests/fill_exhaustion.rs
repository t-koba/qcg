use super::*;
use async_trait::async_trait;
use engine::{Engine, NodeOutcome, Progress, ReuseSource, RunOptions, RunState, write_model_state};
use llm::{
    Capabilities, ChatContent, ChatRequest, ChatResponse, LlmError, LlmErrorKind, LlmProvider,
    TokenUsage,
};
use model::{BudgetExhaustion, FailureCode, NodePath};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

struct FillProvider(AtomicUsize);

#[async_trait]
impl LlmProvider for FillProvider {
    fn id(&self) -> &str {
        "fake"
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    async fn complete(&self, _: ChatRequest) -> Result<ChatResponse, LlmError> {
        let attempt = self.0.fetch_add(1, Ordering::SeqCst);
        Ok(ChatResponse {
            content: vec![ChatContent::Text(
                if attempt.is_multiple_of(2) {
                    "not json"
                } else {
                    "{\"ok\":true}"
                }
                .into(),
            )],
            usage: TokenUsage {
                input: 3,
                output: 2,
                ..Default::default()
            },
            stop: StopReason::EndTurn,
            provider_state: None,
            web_search: None,
        })
    }
}

struct SchemaRetryProvider {
    calls: AtomicUsize,
    requests: Mutex<Vec<ChatRequest>>,
}

#[async_trait]
impl LlmProvider for SchemaRetryProvider {
    fn id(&self) -> &str {
        "fake"
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    async fn complete(&self, request: ChatRequest) -> Result<ChatResponse, LlmError> {
        let attempt = self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        Ok(ChatResponse {
            content: vec![ChatContent::Text(
                if attempt == 0 {
                    r#"{"ok":"SENTINEL_FILL_RESPONSE"}"#
                } else {
                    r#"{"ok":true}"#
                }
                .into(),
            )],
            usage: TokenUsage {
                input: 3,
                output: 2,
                ..Default::default()
            },
            stop: StopReason::EndTurn,
            provider_state: None,
            web_search: None,
        })
    }
}

struct Fixture(Utf8PathBuf);
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn fill_local_resource_exhaustion_retains_exact_terminal_facts() {
    for (cap, retries, expected_calls, max_iterations) in
        [(5, 1, 2, 3), (5, 2, 4, 3), (10, 1, 2, 3), (100, 1, 1, 1)]
    {
        let fixture = Fixture(
            Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
                "qcg-fill-exhaustion-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            )))
            .unwrap(),
        );
        let root = &fixture.0;
        std::fs::create_dir_all(root).unwrap();
        std::fs::create_dir_all(root.join("workspace")).unwrap();
        std::fs::write(root.join("prompt.txt"), "Return JSON").unwrap();
        std::fs::write(
            root.join(contract::MANIFEST_FILE),
            format!(
                r#"
[generator]
id = "fill-test"
name = "Fill test"
version = "0.1.0"
[llm]
model = {{ provider = "fake", model = "test" }}
max_tokens = 8
[audit]
level = "standard"
[budget]
max_tokens = 1000000
[permissions]
fs_write = ["workspace"]
fs_read = ["workspace"]
network = []
commands = []
containers = {{ enabled = false, images = [], on_missing = "error" }}
side_effects = "none"
[[flow]]
id = "fill"
type = "llm.fill"
[flow.retry]
max_attempts = {retries}
backoff_ms = 0
on_indeterminate = "fail"
[flow.params]
prompt = "prompt.txt"
max_iterations = {max_iterations}
max_tokens_total = {cap}
output_file = "out.json"
"#
            ),
        )
        .unwrap();
        let contract = Contract::load(root.clone()).unwrap();
        let runtime = Arc::new(LlmRuntime::builtins());
        let mut registry = StepRegistry::new();
        registry.register(crate::generate::LlmFillStep { runtime });
        let provider = Arc::new(FillProvider(AtomicUsize::new(0)));
        let options = RunOptions {
            elapsed_budget_mode: Default::default(),
            output_dir: root.join("workspace"),
            json_events: false,
            event_sender: None,
            interactive: false,
            answers: BTreeMap::new(),
            confirmations: BTreeMap::new(),
            max_total_steps: 100,
            max_parallel_steps: 1,
            parallel_compatibility: Default::default(),
            llm_provider: Some(provider.clone()),
            llm_seed_override: None,
            run_refs: BTreeMap::new(),
            reuse: None,
            cancellation: Default::default(),
            shutdown: None,
            operation_completion_record_failed: std::sync::Arc::new(
                std::sync::atomic::AtomicBool::new(false),
            ),
            scheduler_yield: Default::default(),
        };
        let progress = Engine::new(registry)
            .advance_with_id(
                "fill-test".into(),
                root.join("meta"),
                contract,
                BTreeMap::new(),
                options,
            )
            .await;
        assert_eq!(provider.0.load(Ordering::SeqCst), expected_calls);
        let state = RunState::fold_journal(&root.join("meta/journal.jsonl")).unwrap();
        assert_eq!(state.budget.llm_calls, expected_calls as u64);
        assert_eq!(state.budget.tokens_input, 3 * expected_calls as u64);
        assert_eq!(state.budget.tokens_output, 2 * expected_calls as u64);
        if cap == 10 {
            assert!(matches!(progress, Progress::Done(_)), "{progress:?}");
            assert_eq!(
                std::fs::read_to_string(root.join("workspace/out.json")).unwrap(),
                "{\"ok\":true}"
            );
            continue;
        }
        let Progress::Failed(failure) = progress else {
            panic!("{progress:?}")
        };
        let (resource, used, allowed, expected_message) = if cap == 100 {
            (
                "iterations",
                1,
                1,
                "step `fill` failed: LLM response did not satisfy schema after 1 attempt(s): LLM response was not JSON: expected value at line 1 column 1".to_string(),
            )
        } else {
            (
                "tokens_total",
                10,
                cap,
                format!("step `fill` failed: llm.fill token budget exceeded: 10 > {cap}"),
            )
        };
        assert_eq!(failure.code, FailureCode::ExecutionFailed);
        assert_eq!(
            failure.exhaustion,
            Some(BudgetExhaustion {
                resource: resource.into(),
                used,
                allowed,
                used_subsec_nanoseconds: None,
            })
        );
        if cap == 100 {
            assert!(failure.message.starts_with(
                "step `fill` failed: LLM response did not satisfy schema after 1 attempt(s): LLM response was not JSON:"
            ));
        } else {
            assert_eq!(failure.message, expected_message);
        }
        assert!(!root.join("workspace/out.json").exists());
        let NodeOutcome::Failed { reason } = &state.nodes[&NodePath::root("fill")] else {
            panic!("expected failed fill")
        };
        assert_eq!(reason, &failure.detail);
        let events: Vec<Value> = std::fs::read_to_string(root.join("meta/journal.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let finished = events
            .iter()
            .rev()
            .find(|e| e["t"] == "step_finished")
            .unwrap();
        assert_eq!(
            finished["reason"],
            serde_json::to_value(&failure.detail).unwrap()
        );
        if cap == 100 {
            assert_eq!(
                finished["reason"]["exhaustion"],
                serde_json::json!({"resource": "iterations", "used": 1, "allowed": 1})
            );
        }
        let terminal = events.iter().find(|e| e["t"] == "run_finished").unwrap();
        assert!(
            terminal["failures"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| {
                    entry["failure"] == serde_json::to_value(&failure.detail).unwrap()
                })
        );
        if cap == 100 {
            assert_eq!(
                terminal["failures"][0]["failure"]["exhaustion"],
                serde_json::json!({"resource": "iterations", "used": 1, "allowed": 1})
            );
        }
        let audit: Vec<Value> = std::fs::read_to_string(root.join("meta/audit.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            audit.iter().filter(|e| e["t"] == "step_retry").count(),
            retries - 1
        );
        api::RunEvent::from_flat(finished).unwrap();
        api::RunEvent::from_flat(terminal).unwrap();
    }
}

#[tokio::test]
async fn fill_schema_retry_feedback_is_actionable_and_redacted() {
    let fixture = Fixture(
        Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
            "qcg-fill-schema-retry-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )))
        .unwrap(),
    );
    let root = &fixture.0;
    std::fs::create_dir_all(root.join("workspace")).unwrap();
    std::fs::write(root.join("prompt.txt"), "Return JSON").unwrap();
    std::fs::write(
        root.join("schema.json"),
        r#"{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}"#,
    )
    .unwrap();
    std::fs::write(
        root.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "fill-schema-retry"
name = "Fill schema retry"
version = "0.1.0"
[llm]
model = { provider = "fake", model = "test" }
max_tokens = 8
[audit]
level = "standard"
[budget]
max_tokens = 1000000
[permissions]
fs_write = ["workspace"]
fs_read = ["workspace"]
network = []
commands = []
containers = { enabled = false, images = [], on_missing = "error" }
side_effects = "none"
[[flow]]
id = "fill"
type = "llm.fill"
[flow.retry]
max_attempts = 1
backoff_ms = 0
on_indeterminate = "fail"
[flow.params]
prompt = "prompt.txt"
schema = "schema.json"
max_iterations = 2
max_tokens_total = 100
output_file = "out.json"
"#,
    )
    .unwrap();
    let contract = Contract::load(root.clone()).unwrap();
    let runtime = Arc::new(LlmRuntime::builtins());
    let mut registry = StepRegistry::new();
    registry.register(crate::generate::LlmFillStep { runtime });
    let provider = Arc::new(SchemaRetryProvider {
        calls: AtomicUsize::new(0),
        requests: Mutex::new(Vec::new()),
    });
    let options = RunOptions {
        elapsed_budget_mode: Default::default(),
        output_dir: root.join("workspace"),
        json_events: false,
        event_sender: None,
        interactive: false,
        answers: BTreeMap::new(),
        confirmations: BTreeMap::new(),
        max_total_steps: 100,
        max_parallel_steps: 1,
        parallel_compatibility: Default::default(),
        llm_provider: Some(provider.clone()),
        llm_seed_override: None,
        run_refs: BTreeMap::new(),
        reuse: None,
        cancellation: Default::default(),
        shutdown: None,
        operation_completion_record_failed: std::sync::Arc::new(
            std::sync::atomic::AtomicBool::new(false),
        ),
        scheduler_yield: Default::default(),
    };
    let progress = Engine::new(registry)
        .advance_with_id(
            "fill-schema-retry".into(),
            root.join("meta"),
            contract,
            BTreeMap::new(),
            options,
        )
        .await;
    assert!(matches!(progress, Progress::Done(_)), "{progress:?}");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        std::fs::read_to_string(root.join("workspace/out.json")).unwrap(),
        "{\"ok\":true}"
    );

    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let retry = requests[1]
        .messages
        .iter()
        .map(|message| message.content.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(retry.contains("schema path /properties/ok/type"), "{retry}");
    assert!(retry.contains("wrong type"), "{retry}");
    assert!(!retry.contains("SENTINEL_FILL_RESPONSE"), "{retry}");
}

/// The primary route streams provider-accounted input, then fails before any
/// delta; the fallback route succeeds. The failure is retryable, so the
/// gateway settles the failed usage and dispatches the fallback within the
/// same completion.
struct FallbackStreamProvider(AtomicUsize);

#[async_trait]
impl LlmProvider for FallbackStreamProvider {
    fn id(&self) -> &str {
        "fake"
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            streaming: true,
            ..Default::default()
        }
    }
    async fn complete(&self, _: ChatRequest) -> Result<ChatResponse, LlmError> {
        let attempt = self.0.fetch_add(1, Ordering::SeqCst);
        if attempt == 0 {
            return Err(LlmError {
                kind: LlmErrorKind::TimedOut,
                message: "primary route timed out after 95 billed input tokens".into(),
                stream_usage: Some(Box::new(TokenUsage {
                    input: 95,
                    output: 0,
                    ..Default::default()
                })),
                ..Default::default()
            });
        }
        Ok(ChatResponse {
            content: vec![ChatContent::Text("{\"ok\":true}".into())],
            usage: TokenUsage {
                input: 5,
                output: 5,
                ..Default::default()
            },
            stop: StopReason::EndTurn,
            provider_state: None,
            web_search: None,
        })
    }
}

#[tokio::test]
async fn fill_token_ceiling_counts_gateway_settled_fallback_usage() {
    // No `[budget]` section: the run-wide engine budget is unconfigured, so
    // the local `max_tokens_total` ceiling is the only guard. The fallback
    // success reports 10 tokens, but the provider billed 95 + 10 = 105; the
    // local ceiling must fail the node instead of accepting the choice.
    let fixture = Fixture(
        Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
            "qcg-fill-fallback-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )))
        .unwrap(),
    );
    let root = &fixture.0;
    std::fs::create_dir_all(root).unwrap();
    std::fs::create_dir_all(root.join("workspace")).unwrap();
    std::fs::write(root.join("prompt.txt"), "Return JSON").unwrap();
    std::fs::write(
        root.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "fill-test"
name = "Fill test"
version = "0.1.0"
[llm]
model = { provider = "fake", model = "test" }
max_tokens = 8
[audit]
level = "standard"
[permissions]
fs_write = ["workspace"]
fs_read = ["workspace"]
network = []
commands = []
containers = { enabled = false, images = [], on_missing = "error" }
side_effects = "none"
[[flow]]
id = "fill"
type = "llm.fill"
[flow.params]
prompt = "prompt.txt"
max_iterations = 1
max_tokens_total = 100
output_file = "out.json"
fallback_models = [{ provider = "fake", model = "test2" }]
[flow.params.request]
stream = true
"#,
    )
    .unwrap();
    let contract = Contract::load(root.clone()).unwrap();
    let runtime = Arc::new(LlmRuntime::builtins());
    let mut registry = StepRegistry::new();
    registry.register(crate::generate::LlmFillStep { runtime });
    let provider = Arc::new(FallbackStreamProvider(AtomicUsize::new(0)));
    let options = RunOptions {
        elapsed_budget_mode: Default::default(),
        output_dir: root.join("workspace"),
        json_events: false,
        event_sender: None,
        interactive: false,
        answers: BTreeMap::new(),
        confirmations: BTreeMap::new(),
        max_total_steps: 100,
        max_parallel_steps: 1,
        parallel_compatibility: Default::default(),
        llm_provider: Some(provider.clone()),
        llm_seed_override: None,
        run_refs: BTreeMap::new(),
        reuse: None,
        cancellation: Default::default(),
        shutdown: None,
        operation_completion_record_failed: std::sync::Arc::new(
            std::sync::atomic::AtomicBool::new(false),
        ),
        scheduler_yield: Default::default(),
    };
    let progress = Engine::new(registry)
        .advance_with_id(
            "fill-test".into(),
            root.join("meta"),
            contract,
            BTreeMap::new(),
            options,
        )
        .await;
    // Both routes dispatched within a single loop iteration: the iterations
    // ceiling is untouched, only the token ceiling fires.
    assert_eq!(provider.0.load(Ordering::SeqCst), 2);
    let Progress::Failed(failure) = progress else {
        panic!("fallback-settled usage must exhaust the local token ceiling");
    };
    assert_eq!(failure.code, FailureCode::ExecutionFailed);
    assert_eq!(
        failure.exhaustion,
        Some(BudgetExhaustion {
            resource: "tokens_total".into(),
            used: 105,
            allowed: 100,
            used_subsec_nanoseconds: None,
        })
    );
    assert_eq!(
        failure.message,
        "step `fill` failed: llm.fill token budget exceeded: 105 > 100"
    );
    assert!(!root.join("workspace/out.json").exists());
    // The run budget folded both charges: 95 settled from the failed primary
    // route plus 10 from the fallback success.
    let state = RunState::fold_journal(&root.join("meta/journal.jsonl")).unwrap();
    assert_eq!(state.budget.llm_calls, 2);
    assert_eq!(state.budget.tokens_input, 100);
    assert_eq!(state.budget.tokens_output, 5);
}

/// A memo hit must replay the gateway-settled fallback usage, not a zero:
/// the first execution exhausts the local token ceiling at 95 + 10 = 105,
/// and re-executing the same node/request from the recorded memo — with
/// no provider dispatch — must exhaust identically instead of accepting
/// the 10-token fallback success.
#[tokio::test]
async fn fill_memo_replay_preserves_failed_usage_exhaustion() {
    let fixture = Fixture(
        Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
            "qcg-fill-memo-replay-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )))
        .unwrap(),
    );
    let root = &fixture.0;
    std::fs::create_dir_all(root).unwrap();
    std::fs::create_dir_all(root.join("workspace")).unwrap();
    std::fs::write(root.join("prompt.txt"), "Return JSON").unwrap();
    std::fs::write(
        root.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "fill-test"
name = "Fill test"
version = "0.1.0"
[llm]
model = { provider = "fake", model = "test" }
max_tokens = 8
[audit]
level = "standard"
[permissions]
fs_write = ["workspace"]
fs_read = ["workspace"]
network = []
commands = []
containers = { enabled = false, images = [], on_missing = "error" }
side_effects = "none"
[[flow]]
id = "fill"
type = "llm.fill"
[flow.params]
prompt = "prompt.txt"
max_iterations = 1
max_tokens_total = 100
output_file = "out.json"
fallback_models = [{ provider = "fake", model = "test2" }]
[flow.params.request]
stream = true
"#,
    )
    .unwrap();
    let contract = Contract::load(root.clone()).unwrap();
    let runtime = Arc::new(LlmRuntime::builtins());
    let provider = Arc::new(FallbackStreamProvider(AtomicUsize::new(0)));
    let run = |tag: &str, reuse: Option<Arc<ReuseSource>>| {
        let runtime = runtime.clone();
        let provider = provider.clone();
        let contract = contract.clone();
        let meta_dir = root.join(format!("{tag}/meta"));
        let output_dir = root.join(format!("{tag}/workspace"));
        async move {
            let registry = {
                let mut registry = StepRegistry::new();
                registry.register(crate::generate::LlmFillStep { runtime });
                registry
            };
            let options = RunOptions {
                elapsed_budget_mode: Default::default(),
                output_dir,
                json_events: false,
                event_sender: None,
                interactive: false,
                answers: BTreeMap::new(),
                confirmations: BTreeMap::new(),
                max_total_steps: 100,
                max_parallel_steps: 1,
                parallel_compatibility: Default::default(),
                llm_provider: Some(provider.clone()),
                llm_seed_override: None,
                run_refs: BTreeMap::new(),
                reuse,
                cancellation: Default::default(),
                shutdown: None,
                operation_completion_record_failed: std::sync::Arc::new(
                    std::sync::atomic::AtomicBool::new(false),
                ),
                scheduler_yield: Default::default(),
            };
            Engine::new(registry)
                .advance_with_id(
                    "fill-test".into(),
                    meta_dir,
                    contract,
                    BTreeMap::new(),
                    options,
                )
                .await
        }
    };

    // The first execution records its memo while exhausting: the fallback
    // success reports 10 tokens but the provider billed 95 + 10 = 105.
    // Fill records memos whenever the executor reuses (the default), even
    // without a continuation source.
    let progress = run("first", None).await;
    assert_eq!(provider.0.load(Ordering::SeqCst), 2);
    let Progress::Failed(failure) = progress else {
        panic!("fallback-settled usage must exhaust the local token ceiling");
    };
    assert_eq!(
        failure.exhaustion,
        Some(BudgetExhaustion {
            resource: "tokens_total".into(),
            used: 105,
            allowed: 100,
            used_subsec_nanoseconds: None,
        })
    );
    assert!(!root.join("first/workspace/out.json").exists());

    // Index the recorded memo as a reuse source: the memo event plus a
    // synthetic success marker for this node, mirroring a finished source
    // run whose response may be replayed.
    let mut source_events: Vec<Value> =
        std::fs::read_to_string(root.join("first/meta/journal.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
    assert!(
        source_events
            .iter()
            .any(|event| event["t"] == "llm_memo" && event["node"] == "fill"),
        "the first execution must record a memo: {source_events:?}"
    );
    source_events
        .push(serde_json::json!({"t": "step_finished", "node": "fill", "status": "success"}));
    let source = Arc::new(ReuseSource::from_events(
        "first",
        &root.join("first/meta"),
        &source_events,
    ));

    // Re-executing from the memo must not reach the provider, yet must
    // still exhaust: the replayed 95 settled tokens join the 10 reported
    // ones before the ceiling check.
    provider.0.store(0, Ordering::SeqCst);
    let progress = run("second", Some(source)).await;
    assert_eq!(
        provider.0.load(Ordering::SeqCst),
        0,
        "the memo hit must replay without provider dispatch"
    );
    let Progress::Failed(failure) = progress else {
        panic!("memo replay must still exhaust the local token ceiling");
    };
    assert_eq!(failure.code, FailureCode::ExecutionFailed);
    assert_eq!(
        failure.exhaustion,
        Some(BudgetExhaustion {
            resource: "tokens_total".into(),
            used: 105,
            allowed: 100,
            used_subsec_nanoseconds: None,
        })
    );
    assert_eq!(
        failure.message,
        "step `fill` failed: llm.fill token budget exceeded: 105 > 100"
    );
    assert!(!root.join("second/workspace/out.json").exists());
}

/// Real-execution regression for memos that predate `failed_usage`
/// persistence (seq924): the first execution settles 95 failed tokens plus
/// a 10-token fallback success and accepts under ceiling 110. Stripping
/// `failed_usage` from the recorded sidecar simulates a cb19ece8-era memo
/// (the gateway reported the charge but the memo never persisted it).
/// Replaying the same request under ceiling 100 must refuse for the
/// unknown charge (`refused`, no numeric exhaustion) — instead of accepting
/// the 10-token success — and must not dispatch the provider or
/// double-settle the journal.
#[tokio::test]
async fn fill_memo_replay_with_stripped_failed_usage_fails_closed() {
    let fixture = Fixture(
        Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
            "qcg-fill-memo-unknown-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )))
        .unwrap(),
    );
    let root = &fixture.0;
    std::fs::create_dir_all(root).unwrap();
    std::fs::create_dir_all(root.join("workspace")).unwrap();
    std::fs::write(root.join("prompt.txt"), "Return JSON").unwrap();
    let manifest = |max_tokens_total: u64| {
        format!(
            r#"
[generator]
id = "fill-test"
name = "Fill test"
version = "0.1.0"
[llm]
model = {{ provider = "fake", model = "test" }}
max_tokens = 8
[audit]
level = "standard"
[permissions]
fs_write = ["workspace"]
fs_read = ["workspace"]
network = []
commands = []
containers = {{ enabled = false, images = [], on_missing = "error" }}
side_effects = "none"
[[flow]]
id = "fill"
type = "llm.fill"
[flow.params]
prompt = "prompt.txt"
max_iterations = 1
max_tokens_total = {max_tokens_total}
output_file = "out.json"
fallback_models = [{{ provider = "fake", model = "test2" }}]
[flow.params.request]
stream = true
"#,
        )
    };
    std::fs::write(root.join(contract::MANIFEST_FILE), manifest(110)).unwrap();
    let contract110 = Contract::load(root.clone()).unwrap();
    std::fs::write(root.join(contract::MANIFEST_FILE), manifest(100)).unwrap();
    let contract100 = Contract::load(root.clone()).unwrap();
    let runtime = Arc::new(LlmRuntime::builtins());
    let provider = Arc::new(FallbackStreamProvider(AtomicUsize::new(0)));
    let run = |tag: &str, contract: &Contract, reuse: Option<Arc<ReuseSource>>| {
        let runtime = runtime.clone();
        let provider = provider.clone();
        let contract = contract.clone();
        let meta_dir = root.join(format!("{tag}/meta"));
        let output_dir = root.join(format!("{tag}/workspace"));
        async move {
            let registry = {
                let mut registry = StepRegistry::new();
                registry.register(crate::generate::LlmFillStep { runtime });
                registry
            };
            let options = RunOptions {
                elapsed_budget_mode: Default::default(),
                output_dir,
                json_events: false,
                event_sender: None,
                interactive: false,
                answers: BTreeMap::new(),
                confirmations: BTreeMap::new(),
                max_total_steps: 100,
                max_parallel_steps: 1,
                parallel_compatibility: Default::default(),
                llm_provider: Some(provider.clone()),
                llm_seed_override: None,
                run_refs: BTreeMap::new(),
                reuse,
                cancellation: Default::default(),
                shutdown: None,
                operation_completion_record_failed: std::sync::Arc::new(
                    std::sync::atomic::AtomicBool::new(false),
                ),
                scheduler_yield: Default::default(),
            };
            Engine::new(registry)
                .advance_with_id(
                    "fill-test".into(),
                    meta_dir,
                    contract,
                    BTreeMap::new(),
                    options,
                )
                .await
        }
    };

    // 95 failed + 10 success = 105 fits under 110: the first execution
    // succeeds while recording a memo that carries `failed_usage`.
    let progress = run("first", &contract110, None).await;
    assert_eq!(provider.0.load(Ordering::SeqCst), 2);
    assert!(
        matches!(progress, Progress::Done(_)),
        "105 settled tokens must fit under ceiling 110: {progress:?}"
    );
    assert!(root.join("first/workspace/out.json").exists());

    // Simulate a cb19ece8-era sidecar: the recorded response with the
    // `failed_usage` key removed, stored under its own content hash so the
    // memo still verifies. The journal keeps the original digest.
    let first_meta = root.join("first/meta");
    let journal_text = std::fs::read_to_string(first_meta.join("journal.jsonl")).unwrap();
    let mut source_events: Vec<Value> = journal_text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let memo_event = source_events
        .iter()
        .find(|event| event["t"] == "llm_memo" && event["node"] == "fill")
        .expect("the first execution must record a memo");
    let digest = memo_event["request_digest"]
        .as_str()
        .expect("memo event must carry its digest")
        .to_string();
    let memo_ref = memo_event["memo_ref"]
        .as_str()
        .expect("memo event must carry its sidecar reference")
        .to_string();
    let sidecar_bytes =
        std::fs::read(first_meta.join(format!("llm-memo/{memo_ref}.json"))).unwrap();
    let sidecar: Value = serde_json::from_slice(&sidecar_bytes).unwrap();
    assert!(
        sidecar.get("failed_usage").is_some(),
        "the fresh memo must persist the settled charge"
    );
    assert_eq!(sidecar["failed_usage"]["input"], 95);
    let response_value = {
        let mut response = sidecar.clone();
        response
            .as_object_mut()
            .expect("sidecar must be an object")
            .remove("failed_usage");
        response
    };
    let legacy_ref =
        write_model_state(&first_meta, &response_value).expect("legacy sidecar should write");
    assert!(
        source_events.iter().any(|event| {
            event["t"] == "step_finished" && event["node"] == "fill" && event["status"] == "success"
        }),
        "the first execution must succeed: {source_events:?}"
    );
    for event in &mut source_events {
        if event["t"] == "llm_memo" && event["node"] == "fill" {
            event["memo_ref"] = Value::String(legacy_ref.clone());
        }
    }
    let _ = digest;
    let source = Arc::new(ReuseSource::from_events(
        "first",
        &first_meta,
        &source_events,
    ));

    // Replaying the stripped memo under ceiling 100 must refuse for the
    // unknown charge: no provider dispatch, no accept, no numeric
    // exhaustion.
    provider.0.store(0, Ordering::SeqCst);
    let progress = run("second", &contract100, Some(source)).await;
    assert_eq!(
        provider.0.load(Ordering::SeqCst),
        0,
        "the unknown memo hit must replay without provider dispatch"
    );
    let Progress::Failed(failure) = progress else {
        panic!("stripped-memo replay must refuse instead of accepting");
    };
    // The in-memory progress carries the refusal text with no numeric
    // exhaustion; the canonical `refused` code lives in the durable
    // terminal records below (the engine joins non-distinct run failures
    // into a generic wrapper for progress).
    assert!(
        failure.exhaustion.is_none(),
        "an unknown charge must not invent numeric exhaustion: {:?}",
        failure.exhaustion
    );
    assert!(
        failure.message.contains("lacks failed-attempt usage"),
        "the refusal must name the unknown charge: {}",
        failure.message
    );
    assert!(
        failure.message.contains("unknown")
            && failure.message.contains("unprovable")
            && failure
                .message
                .contains("refusing further provider dispatch"),
        "the refusal must state the usage is unknown/unprovable and dispatch is refused: {}",
        failure.message
    );
    assert!(
        !root.join("second/workspace/out.json").exists(),
        "a refused replay must write no output"
    );

    // The durable terminal records settle the refusal canonically: the
    // step summary and the run failure both carry `refused` with no
    // numeric exhaustion.
    let events: Vec<Value> = std::fs::read_to_string(root.join("second/meta/journal.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let finished = events
        .iter()
        .find(|e| e["t"] == "step_finished" && e["node"] == "fill")
        .expect("a refused replay must journal step_finished");
    assert_eq!(finished["status"], "failed");
    let reason: model::FailureDetail =
        serde_json::from_value(finished["reason"].clone()).expect("step reason should decode");
    assert_eq!(reason.code, FailureCode::Refused);
    assert!(
        reason.exhaustion.is_none(),
        "a refused replay must journal no numeric exhaustion: {:?}",
        reason.exhaustion
    );
    for message in [&reason.message, &failure.message] {
        assert!(
            message.contains("lacks failed-attempt usage")
                && message.contains("unknown")
                && message.contains("unprovable")
                && message.contains("refusing further provider dispatch"),
            "the terminal refusal must state the unknown charge and refused dispatch: {message}",
        );
    }
    let terminal = events
        .iter()
        .find(|e| e["t"] == "run_finished")
        .expect("a refused replay must journal run_finished");
    let terminal_failure = terminal["failures"]
        .as_array()
        .expect("run_finished must carry failures")
        .iter()
        .find(|entry| entry["path"] == "fill")
        .expect("run_finished must record the fill refusal");
    let terminal_detail: model::FailureDetail =
        serde_json::from_value(terminal_failure["failure"].clone())
            .expect("terminal failure should decode");
    assert_eq!(terminal_detail.code, FailureCode::Refused);
    assert!(
        terminal_detail.exhaustion.is_none(),
        "the terminal refusal must carry no numeric exhaustion: {:?}",
        terminal_detail.exhaustion
    );
    assert_eq!(
        terminal["metrics"]["llm_calls"], 0,
        "a dispatch-free refusal settles no provider calls"
    );
    api::RunEvent::from_flat(finished).unwrap();
    api::RunEvent::from_flat(terminal).unwrap();

    // The run budget must not double-settle the stripped charge: the replay
    // journals no `llm_route_failed` for the unknown memo hit.
    let replay_text = std::fs::read_to_string(root.join("second/meta/journal.jsonl")).unwrap();
    assert!(
        !replay_text
            .lines()
            .any(|line| line.contains("llm_route_failed")),
        "an unknown memo hit must not settle failed usage into the journal"
    );
}
