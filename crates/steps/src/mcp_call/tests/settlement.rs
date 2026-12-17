//! Real MCP execution with a bounded injected close failure at the settlement seam.
use super::direct::execute_direct_mcp_call;
use super::settlement::settle_direct_mcp;
use super::types::{McpCallParams, McpCallStep};
use super::validate::DirectMcpCallOutcome;
use api::McpCleanupPolicy::{self, FailFast, PreserveExecution};
use camino::Utf8PathBuf;
use contract::{Contract, NodeDef, ValueBag};
use engine::{JournalWriter, RunContext, StepContext, StepError, StepExecutor, StepOutcome};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, CancelTaskParams, ContentBlock,
    CreateTaskResult, DetailedTask, ElicitRequest, ElicitRequestParams, GetTaskParams,
    GetTaskResult, InputRequest, InputRequiredResult, ListToolsResult, PaginatedRequestParams,
    ServerCapabilities, ServerConfig, Task, TaskPayload, TaskStatus, Tool, UpdateTaskParams,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
};
use rmcp::{ErrorData, ServerHandler};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

const PRIVATE_TASK: &str = "test-direct-private-task";

fn task(status: TaskStatus) -> Task {
    Task::new(
        PRIVATE_TASK,
        status,
        "2025-11-25T10:30:00Z",
        "2025-11-25T10:40:00Z",
    )
    .with_poll_interval_ms(1)
}

const EMPTY_TASK_POLLS: usize = 10;

const NO_STATE_URL: &str = "HTTPS://EXAMPLE.TEST/external?step=synthetic-direct-no-state";

#[derive(Clone)]
struct CountingTool {
    hits: Arc<Mutex<Vec<Value>>>,
    expected_echo: &'static str,
    updates: Arc<Mutex<Vec<Value>>>,
    task_events: Arc<Mutex<Vec<&'static str>>>,
    task_polled: Arc<Notify>,
    task_cancelled: Arc<Notify>,
}

impl ServerHandler for CountingTool {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_tasks()
                .build(),
        )
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Ok(ListToolsResult {
            tools: vec![Tool::new(
                "echo",
                "Capture original arguments, optionally requesting user input.",
                json!({"type": "object"}).as_object().unwrap().clone(),
            ).with_raw_output_schema(Arc::new(json!({
                "type":"object", "properties":{"echo":{"const":self.expected_echo},"done":{"type":"boolean"}}
            }).as_object().unwrap().clone()))],
            ..Default::default()
        })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let args = Value::Object(request.arguments.clone().unwrap_or_default());
        self.hits.lock().unwrap().push(args.clone());
        if args["task"] == true {
            return Ok(CreateTaskResult::new(task(TaskStatus::Working)).into());
        }
        if let Some(url) = args["ask"].as_str() {
            let elicitation_url = if url.contains("reject") {
                "https://example.test/external?token=synthetic-private-url"
            } else {
                url
            };
            if url == "no-state" {
                match (
                    request.request_state.as_deref(),
                    request.input_responses.as_ref(),
                ) {
                    (None, None) => {
                        let input = InputRequest::Elicitation(ElicitRequest::new(
                            ElicitRequestParams::UrlElicitationParams {
                                meta: None,
                                message: "Follow the external steps".into(),
                                url: NO_STATE_URL.into(),
                                elicitation_id: String::new(),
                            },
                        ));
                        let form = InputRequest::Elicitation(ElicitRequest::new(
                            ElicitRequestParams::FormElicitationParams {
                                meta: None,
                                message: "Provide the reference".into(),
                                requested_schema: serde_json::from_value(json!({
                                    "type":"object", "properties":{"reference":{"type":"string"}}, "required":["reference"]
                                })).unwrap(),
                            },
                        ));
                        return Ok(InputRequiredResult::new(
                            Some(BTreeMap::from([
                                ("external".into(), input),
                                ("form".into(), form),
                            ])),
                            None,
                        )
                        .into());
                    }
                    (None, Some(responses)) if responses.contains_key("external") => {
                        assert_eq!(responses["external"], json!({"action":"accept"}));
                        assert_eq!(
                            responses["form"],
                            json!({"action":"accept","content":{"reference":NO_STATE_URL}})
                        );
                        return Ok(InputRequiredResult::new(Some(BTreeMap::new()), None).into());
                    }
                    (None, Some(responses)) if responses.is_empty() => {
                        let input = InputRequest::Elicitation(ElicitRequest::new(
                            ElicitRequestParams::FormElicitationParams {
                                meta: None,
                                message: format!("Provide a name after {NO_STATE_URL}"),
                                requested_schema: serde_json::from_value(json!({
                                    "type":"object", "properties":{"name":{"type":"string"}}, "required":["name"]
                                })).unwrap(),
                            },
                        ));
                        return Ok(InputRequiredResult::new(
                            Some(BTreeMap::from([(NO_STATE_URL.into(), input)])),
                            Some(NO_STATE_URL.into()),
                        )
                        .into());
                    }
                    (Some(NO_STATE_URL), Some(responses)) => {
                        assert_eq!(
                            responses[NO_STATE_URL],
                            json!({"action":"accept","content":{"name":"Ada"}})
                        );
                        return Ok(InputRequiredResult::new(
                            Some(BTreeMap::new()),
                            Some(NO_STATE_URL.into()),
                        )
                        .into());
                    }
                    (Some(NO_STATE_URL), None) => {
                        let done = if args["invalid"] == true {
                            json!(NO_STATE_URL)
                        } else {
                            json!(true)
                        };
                        return Ok(CallToolResult::structured(json!({
                            "done": done, "echo": NO_STATE_URL,
                            "nested": [{(NO_STATE_URL): format!("before {NO_STATE_URL} after")}],
                        }))
                        .into());
                    }
                    other => panic!("unexpected no-state URL continuation: {other:?}"),
                }
            }
            assert!(
                ctx.client_capabilities()
                    .unwrap()
                    .elicitation
                    .unwrap()
                    .url
                    .is_some()
            );
            match request.request_state.as_deref() {
                None => {
                    let input = InputRequest::Elicitation(ElicitRequest::new(
                        ElicitRequestParams::UrlElicitationParams {
                            meta: None,
                            message: "Follow the external steps".into(),
                            url: elicitation_url.into(),
                            elicitation_id: String::new(),
                        },
                    ));
                    return Ok(InputRequiredResult::new(
                        Some(BTreeMap::from([("external".into(), input)])),
                        Some("start-external".into()),
                    )
                    .into());
                }
                Some("start-external") => {
                    assert_eq!(
                        request.input_responses.as_ref().unwrap()["external"],
                        json!({"action":"accept"})
                    );
                    if url.contains("reject") {
                        return Ok(CallToolResult::error(vec![ContentBlock::text(
                            "synthetic-private-server-validation-detail",
                        )])
                        .into());
                    }
                    return Ok(InputRequiredResult::from_request_state("check-external").into());
                }
                Some("check-external") => assert!(request.input_responses.is_none()),
                other => panic!("unexpected state: {other:?}"),
            }
        }
        if args["ask"] == true && request.input_responses.is_none() {
            let input = InputRequest::Elicitation(ElicitRequest::new(
                ElicitRequestParams::FormElicitationParams {
                    meta: None,
                    message: "Provide a name".into(),
                    requested_schema: serde_json::from_value(json!({
                        "type": "object", "properties": {"name": {"type": "string"}},
                        "required": ["name"]
                    }))
                    .unwrap(),
                },
            ));
            return Ok(InputRequiredResult::new(
                Some(BTreeMap::from([("profile".into(), input)])),
                Some("opaque-state".into()),
            )
            .into());
        }
        if args["ask"] == true {
            assert_eq!(request.request_state.as_deref(), Some("opaque-state"));
            assert_eq!(
                request.input_responses.unwrap()["profile"],
                json!({"action": "accept", "content": {"name": "Ada"}})
            );
        }
        if let Some(size) = args["size"].as_u64() {
            return Ok(
                CallToolResult::structured(json!({"text": "x".repeat(size as usize)})).into(),
            );
        }
        if args["large"] == true {
            return Ok(CallToolResult::structured(json!({"text": "x".repeat(70 * 1024)})).into());
        }
        Ok(CallToolResult::structured(json!({"done": true})).into())
    }

    async fn get_task(
        &self,
        request: GetTaskParams,
        _: RequestContext<RoleServer>,
    ) -> Result<GetTaskResult, ErrorData> {
        assert_eq!(request.task_id, PRIVATE_TASK);
        let (blocked, empty_input) = {
            let hits = self.hits.lock().unwrap();
            let args = hits.last().unwrap();
            (args["blocked"] == true, args["empty_input"] == true)
        };
        if blocked {
            self.task_events.lock().unwrap().push("get");
            self.task_polled.notify_one();
            return std::future::pending().await;
        }
        let mut events = self.task_events.lock().unwrap();
        let pending_empty = empty_input
            && events.iter().filter(|&&event| event == "get-empty").count() < EMPTY_TASK_POLLS;
        events.push(if pending_empty { "get-empty" } else { "get" });
        let payload = if pending_empty {
            TaskPayload::InputRequired {
                input_requests: BTreeMap::new(),
            }
        } else if !empty_input && self.updates.lock().unwrap().is_empty() {
            TaskPayload::InputRequired { input_requests: BTreeMap::from([(
                "profile".into(), InputRequest::Elicitation(ElicitRequest::new(ElicitRequestParams::FormElicitationParams {
                    meta: None, message: "Provide a name".into(), requested_schema: serde_json::from_value(json!({
                        "type":"object", "properties":{"name":{"type":"string"}}, "required":["name"]
                    })).unwrap(),
                })),
            )]) }
        } else {
            TaskPayload::Completed {
                result: json!({"content": [], "structuredContent": {"done": true}})
                    .as_object()
                    .unwrap()
                    .clone(),
            }
        };
        Ok(GetTaskResult::new(DetailedTask::new(
            task(payload.status()),
            payload,
        )))
    }

    async fn update_task(
        &self,
        request: UpdateTaskParams,
        _: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        assert_eq!(request.task_id, PRIVATE_TASK);
        self.updates
            .lock()
            .unwrap()
            .push(json!(request.input_responses));
        Ok(())
    }

    async fn cancel_task(
        &self,
        request: CancelTaskParams,
        _: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        assert_eq!(request.task_id, PRIVATE_TASK);
        self.task_events.lock().unwrap().push("cancel");
        self.task_cancelled.notify_one();
        if self.hits.lock().unwrap().last().unwrap()["blocked"] == true {
            // Exercise cleanup failure without exposing the private handle.
            return Err(ErrorData::invalid_params(PRIVATE_TASK, None));
        }
        Ok(())
    }
}

struct MockMcp {
    updates: Arc<Mutex<Vec<Value>>>,
    task_events: Arc<Mutex<Vec<&'static str>>>,
    task_polled: Arc<Notify>,
    task_cancelled: Arc<Notify>,
    hits: Arc<Mutex<Vec<Value>>>,
    task: tokio::task::JoinHandle<()>,
    runtime: mcp::McpRuntime,
}

impl Drop for MockMcp {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl MockMcp {
    async fn start() -> Self {
        Self::start_with_echo(NO_STATE_URL).await
    }

    async fn start_with_echo(expected_echo: &'static str) -> Self {
        Self::start_with_timeout(expected_echo, 3).await
    }

    async fn start_with_timeout(expected_echo: &'static str, timeout_seconds: u64) -> Self {
        let hits = Arc::new(Mutex::new(vec![]));
        let updates = Arc::new(Mutex::new(vec![]));
        let task_events = Arc::new(Mutex::new(vec![]));
        let task_polled = Arc::new(Notify::new());
        let task_cancelled = Arc::new(Notify::new());
        let tool = CountingTool {
            hits: hits.clone(),
            expected_echo,
            updates: updates.clone(),
            task_events: task_events.clone(),
            task_polled: task_polled.clone(),
            task_cancelled: task_cancelled.clone(),
        };
        let service: StreamableHttpService<CountingTool, LocalSessionManager> =
            StreamableHttpService::new(
                move || Ok(tool.clone()),
                Arc::new(LocalSessionManager::default()),
                StreamableHttpServerConfig::default()
                    .with_legacy_session_mode(false)
                    .with_json_response(true),
            );
        let app = axum::Router::new().nest_service("/mcp", service);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let spec = serde_json::from_value(json!({
            "id": "mock", "transport": "streamable_http", "lifecycle": "discover",
            "url": format!("http://{address}/mcp"), "auth": "none",
            "allowed_hosts": ["127.0.0.1"], "timeout_seconds": timeout_seconds
        }))
        .unwrap();

        Self {
            updates,
            task_events,
            task_polled,
            task_cancelled,
            hits,
            task,
            runtime: mcp::McpRuntime::from_specs(vec![spec]).unwrap(),
        }
    }
}

struct Harness {
    root: Utf8PathBuf,
    run: RunContext,
    node: NodeDef,
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

impl Harness {
    fn new() -> Self {
        Self::with_manifest(
            r#"
[generator]
id = "cleanup-test"
name = "Cleanup test"
version = "0.1.0"
[[flow]]
id = "call"
type = "mcp.call"
[flow.params]
server = "mock"
tool = "echo"
"#,
        )
    }

    fn with_manifest(manifest: &str) -> Self {
        let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("mcp-cleanup-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join(contract::MANIFEST_FILE), manifest).unwrap();
        let contract = Contract::load(root.clone()).unwrap();
        let node = contract.manifest.flow[0].clone();
        let run = RunContext::for_tests(
            "cleanup-test".into(),
            root.join("workspace"),
            root.join("meta"),
            contract,
            BTreeMap::new(),
            BTreeMap::new(),
        )
        .unwrap();
        Self { root, run, node }
    }

    fn journal(&self) -> JournalWriter {
        JournalWriter::create(
            &self.run.metadata.join("journal.jsonl"),
            &self.run.run_id,
            false,
            None,
        )
        .unwrap()
    }

    fn records(&self, kind: &str) -> Vec<Value> {
        // The cleanup record is durable, not a best-effort observation.
        std::fs::read_to_string(self.run.metadata.join("journal.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|record| record["t"] == kind)
            .collect()
    }
}

fn authorization_harness(optional: bool, action: Option<&str>) -> Harness {
    let action = action
        .map(|action| format!("on_authorization_required = \"{action}\"\n"))
        .unwrap_or_default();
    Harness::with_manifest(&format!(
        r#"
[generator]
id = "cleanup-test"
name = "Authorization test"
version = "0.1.0"
[permissions]
fs_read = []
fs_write = ["workspace"]
network = ["127.0.0.1"]
commands = []
side_effects = "none"
side_effects_scope = "invocation"
[permissions.containers]
enabled = false
[[flow]]
id = "call"
type = "mcp.call"
[flow.params]
server = "oauth"
tool = "echo"
arguments = {{}}
side_effects = false
optional = {optional}
{action}"#
    ))
}

fn authorization_step() -> McpCallStep {
    let spec = serde_json::from_value(json!({
        "id": "oauth",
        "transport": "streamable_http",
        "url": "http://127.0.0.1:1/mcp",
        "auth": "oauth",
        "oauth_store": "memory",
        "allowed_hosts": ["127.0.0.1"],
        "timeout_seconds": 3
    }))
    .unwrap();
    McpCallStep {
        runtime: Arc::new(mcp::McpRuntime::from_specs(vec![spec]).unwrap()),
    }
}

async fn execute_authorization_step(
    step: &McpCallStep,
    harness: &Harness,
    journal: &JournalWriter,
) -> Result<StepOutcome, StepError> {
    let mut vars = ValueBag::with_inputs(BTreeMap::new());
    let mut ctx = StepContext {
        run: &harness.run,
        journal,
        vars: &mut vars,
        llm: None,
    };
    step.execute(&mut ctx, &harness.node).await
}

fn transport_error_step() -> McpCallStep {
    let spec = serde_json::from_value(json!({
        "id": "oauth",
        "transport": "streamable_http",
        "url": "http://127.0.0.1:1/mcp",
        "auth": "none",
        "allowed_hosts": ["127.0.0.1"],
        "timeout_seconds": 1
    }))
    .unwrap();
    McpCallStep {
        runtime: Arc::new(mcp::McpRuntime::from_specs(vec![spec]).unwrap()),
    }
}

fn params(policy: Option<McpCleanupPolicy>, optional: bool) -> McpCallParams {
    let mut value = json!({"server": "mock", "tool": "echo", "arguments": {},
        "optional": optional});
    if let Some(policy) = policy {
        value["cleanup_failure"] = serde_json::to_value(policy).unwrap();
    }
    serde_json::from_value(value).unwrap()
}

fn settle(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    policy: Option<McpCleanupPolicy>,
    optional: bool,
    execution: Result<DirectMcpCallOutcome, StepError>,
) -> Result<StepOutcome, StepError> {
    let cleanup_error = StepError::failed(&node.id, "injected session close failure");
    settle_direct_mcp(
        ctx,
        node,
        &params(policy, optional),
        execution,
        &json!({}),
        Some(&cleanup_error),
        0,
    )
}

async fn execute(
    mock: &MockMcp,
    ctx: &StepContext<'_>,
    node: &NodeDef,
    ask: impl Into<Value>,
) -> Result<DirectMcpCallOutcome, StepError> {
    let session = mock
        .runtime
        .connect(
            "mock",
            &mcp::McpAccess {
                network_hosts: ["127.0.0.1".to_owned()].into(),
                commands: Vec::new(),
                workspace: ctx.run.workspace.as_std_path().to_owned(),
                host_cgroup: None,
                effects: None,
            },
            ctx.run.cancellation.clone(),
        )
        .await
        .unwrap();
    let result = execute_direct_mcp_call(
        &session,
        "echo",
        json!({"ask": ask.into()}),
        ctx,
        node,
        3,
        1024 * 1024,
    )
    .await;
    session.close().await.unwrap();
    result
}

async fn execute_large(
    mock: &MockMcp,
    ctx: &StepContext<'_>,
    node: &NodeDef,
) -> Result<DirectMcpCallOutcome, StepError> {
    execute_with_arguments(mock, ctx, node, json!({"ask": false, "large": true})).await
}

async fn execute_with_arguments(
    mock: &MockMcp,
    ctx: &StepContext<'_>,
    node: &NodeDef,
    arguments: Value,
) -> Result<DirectMcpCallOutcome, StepError> {
    let session = mock
        .runtime
        .connect(
            "mock",
            &mcp::McpAccess {
                network_hosts: ["127.0.0.1".to_owned()].into(),
                commands: Vec::new(),
                workspace: ctx.run.workspace.as_std_path().to_owned(),
                host_cgroup: None,
                effects: None,
            },
            ctx.run.cancellation.clone(),
        )
        .await
        .unwrap();
    let result =
        execute_direct_mcp_call(&session, "echo", arguments, ctx, node, 3, 1024 * 1024).await;
    session.close().await.unwrap();
    result
}

#[tokio::test]
async fn typed_oauth_prerequisite_obeys_action_defaults_and_provenance() {
    for (optional, configured, expected, source) in [
        (false, None, "fail", "default"),
        (true, None, "degrade", "default"),
        (false, Some("wait"), "wait", "node_parameter"),
        (false, Some("degrade"), "degrade", "node_parameter"),
        (true, Some("fail"), "fail", "node_parameter"),
    ] {
        let harness = authorization_harness(optional, configured);
        let journal = harness.journal();
        let result = execute_authorization_step(&authorization_step(), &harness, &journal).await;
        match expected {
            "fail" => assert!(matches!(
                result,
                Err(StepError::McpAuthorizationRequired { server, .. }) if server == "oauth"
            )),
            "wait" => assert!(matches!(
                result,
                Ok(StepOutcome::NeedsUser { question, .. })
                    if question.id.starts_with("mcp-auth:") && question.fields.is_empty()
            )),
            "degrade" => assert!(matches!(
                result,
                Ok(StepOutcome::Success { output: None, .. })
            )),
            _ => unreachable!(),
        }
        let event = harness.records("mcp_authorization_required");
        assert_eq!(event.len(), 1);
        assert_eq!(event[0]["node"], "call");
        assert_eq!(event[0]["server"], "oauth");
        assert_eq!(event[0]["phase"], "connect");
        assert_eq!(event[0]["action"], expected);
        assert_eq!(event[0]["source"], source);
        assert!(harness.records("operation_started").is_empty());
        assert!(harness.records("tool_call").is_empty());
    }
}

#[tokio::test]
async fn authorization_degrade_refuses_to_hide_a_prior_external_operation() {
    let harness = authorization_harness(false, Some("degrade"));
    let journal = harness.journal();
    let invocation = RunContext::execution_invocation(&journal, &harness.node);
    harness
        .run
        .guard_external_operation(
            &journal,
            &harness.node,
            "mcp:oauth/echo",
            "oauth/echo",
            &Some(json!({})),
            &invocation,
        )
        .unwrap();

    let result = execute_authorization_step(&authorization_step(), &harness, &journal).await;
    assert!(matches!(
        result,
        Err(StepError::Refused { message, .. })
            if message.contains("MCP operation may have executed")
    ));
    let event = harness.records("mcp_authorization_required");
    assert_eq!(event.len(), 1);
    assert_eq!(event[0]["action"], "degrade");
    assert_eq!(harness.records("operation_started").len(), 1);
    assert!(harness.records("operation_finished").is_empty());
    assert!(harness.records("tool_call").is_empty());
}

#[tokio::test]
async fn unrelated_transport_failures_are_not_authorization_prerequisites() {
    let harness = authorization_harness(false, None);
    let journal = harness.journal();
    let error = execute_authorization_step(&transport_error_step(), &harness, &journal)
        .await
        .expect_err("an unavailable unauthenticated MCP server must fail");
    assert!(!matches!(error, StepError::McpAuthorizationRequired { .. }));
    assert!(harness.records("mcp_authorization_required").is_empty());
    assert!(harness.records("operation_started").is_empty());
}

#[tokio::test]
async fn empty_authorization_form_answer_rechecks_and_never_dispatches() {
    let mut harness = authorization_harness(false, Some("wait"));
    let journal = harness.journal();
    let step = authorization_step();
    let first = execute_authorization_step(&step, &harness, &journal)
        .await
        .unwrap();
    let StepOutcome::NeedsUser { question, .. } = first else {
        panic!("expected an authorization prerequisite form")
    };
    assert!(question.fields.is_empty());
    harness.run.answers.insert(question.id.clone(), json!({}));

    let resumed = execute_authorization_step(&step, &harness, &journal)
        .await
        .unwrap();
    let StepOutcome::NeedsUser {
        question: resumed_question,
        ..
    } = resumed
    else {
        panic!("an empty form answer must not authorize the server")
    };
    assert!(resumed_question.fields.is_empty());
    assert_ne!(question.id, resumed_question.id);
    assert_eq!(harness.records("mcp_authorization_required").len(), 2);
    assert!(harness.records("operation_started").is_empty());
    assert!(harness.records("tool_call").is_empty());
}

#[tokio::test]
async fn completed_result_survives_every_cleanup_disposition_and_replays_without_dispatch() {
    let mock = MockMcp::start().await;
    for policy in [Some(PreserveExecution), Some(FailFast), None] {
        let harness = Harness::new();
        let journal = harness.journal();
        let mut vars = ValueBag::with_inputs(BTreeMap::new());
        let ctx = StepContext {
            run: &harness.run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let execution = execute(&mock, &ctx, &harness.node, false).await;
        let Ok(DirectMcpCallOutcome::Complete { value: ref raw, .. }) = execution else {
            panic!("{execution:?}")
        };
        assert_eq!(raw["structuredContent"], json!({"done": true}));
        let raw = raw.clone();
        let before = mock.hits.lock().unwrap().len();
        let settled = settle(&ctx, &harness.node, policy, false, execution);
        assert_disposition(&settled, policy);
        if policy != Some(FailFast) {
            assert!(
                matches!(&settled, Ok(StepOutcome::Success { output: Some(value), .. }) if value["result"] == raw)
            );
        }
        let records = harness.records("mcp_cleanup_settled");
        assert_eq!(records.len(), 1);
        let fact = &records[0];
        assert_eq!(fact["status"], "succeeded");
        assert_eq!(fact["result"]["value"], raw);
        assert_policy(fact, policy);
        let audit = std::fs::read_to_string(harness.run.metadata.join("audit.jsonl")).unwrap();
        let call: Value = audit
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|record| record["t"] == "tool_call")
            .unwrap();
        assert_eq!(call["result"]["value"], raw);
        assert_eq!(call["status"], "succeeded");
        assert!(call["error"].is_null());
        assert_policy(&call, policy);
        drop(journal);
        // Reopen from disk: the external-operation guard returns the cached
        // completed result, rather than sending a second tools/call.
        let journal = harness.journal();
        let ctx = StepContext {
            run: &harness.run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let replay = execute(&mock, &ctx, &harness.node, false).await.unwrap();
        assert!(matches!(replay, DirectMcpCallOutcome::Complete { value, .. } if value == raw));
        assert_eq!(mock.hits.lock().unwrap().len(), before);
    }
}

#[tokio::test]
async fn pending_continuation_survives_every_cleanup_disposition() {
    let mock = MockMcp::start().await;
    for policy in [Some(PreserveExecution), Some(FailFast), None] {
        let mut harness = Harness::new();
        let journal = harness.journal();
        let mut vars = ValueBag::with_inputs(BTreeMap::new());
        let ctx = StepContext {
            run: &harness.run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let execution = execute(&mock, &ctx, &harness.node, true).await;
        let Ok(DirectMcpCallOutcome::NeedsUser(ref question)) = execution else {
            panic!("{execution:?}")
        };
        let question_id = question.id.clone();
        let pending = journal.state().mcp_pending;
        assert_eq!(pending.len(), 1);
        let settled = settle(&ctx, &harness.node, policy, false, execution);
        assert_disposition(&settled, policy);
        if policy != Some(FailFast) {
            assert!(
                matches!(settled, Ok(StepOutcome::NeedsUser { question, .. }) if question.id == question_id)
            );
        }
        assert_eq!(journal.state().mcp_pending, pending);
        let fact = &harness.records("mcp_cleanup_settled")[0];
        assert_eq!(fact["status"], "needs_user");
        assert_policy(fact, policy);
        let before = mock.hits.lock().unwrap().len();
        drop(journal);
        let journal = harness.journal();
        assert_eq!(journal.state().mcp_pending, pending);
        assert_eq!(mock.hits.lock().unwrap().len(), before);
        if policy != Some(FailFast) {
            // Cleanup alone never sends a follow-up. An answer plus explicit
            // re-entry resumes exactly the durable request after restart.
            harness
                .run
                .answers
                .insert(question_id, json!({"response_0": {"name": "Ada"}}));
            let ctx = StepContext {
                run: &harness.run,
                journal: &journal,
                vars: &mut vars,
                llm: None,
            };
            let resumed = execute(&mock, &ctx, &harness.node, true).await.unwrap();
            assert!(matches!(resumed, DirectMcpCallOutcome::Complete { .. }));
            assert_eq!(mock.hits.lock().unwrap().len(), before + 1);
            assert!(journal.state().mcp_pending.is_empty());
        }
    }
}

#[tokio::test]
async fn direct_mcp_url_waits_for_consent_and_manual_retry_without_fetching() {
    let mock = MockMcp::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("https://{addr}/external?step=1");
    let mut harness = Harness::new();
    let journal = harness.journal();
    let mut vars = ValueBag::with_inputs(BTreeMap::new());
    let ctx = StepContext {
        run: &harness.run,
        journal: &journal,
        vars: &mut vars,
        llm: None,
    };
    let unsafe_url = format!("http://{addr}/unsafe");
    let error = execute(&mock, &ctx, &harness.node, unsafe_url.clone())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("MCP elicitation could not be safely presented")
    );
    assert!(!error.to_string().contains(&unsafe_url));
    assert!(journal.state().mcp_pending.is_empty());
    let state = journal.state();
    assert_eq!(state.operation_records.len(), 1);
    assert_eq!(
        state.operation_records.values().next().unwrap().status,
        engine::OperationStatus::FailedIndeterminate,
        "a rejected remote elicitation must not leave its operation in flight"
    );
    let records = harness.records("operation_finished");
    assert_eq!(records.len(), 1);
    assert!(
        !records[0].to_string().contains(&unsafe_url),
        "unsafe URLs must not leak into operation diagnostics"
    );
    drop(journal);
    drop(harness);

    harness = Harness::new();
    let mut journal = harness.journal();
    for round in 0..3 {
        let ctx = StepContext {
            run: &harness.run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let result = execute(&mock, &ctx, &harness.node, url.clone())
            .await
            .unwrap();
        assert_eq!(mock.hits.lock().unwrap().len(), round + 2);
        if round == 2 {
            assert!(matches!(result, DirectMcpCallOutcome::Complete { .. }));
            assert!(journal.state().mcp_pending.is_empty());
            assert!(journal.state().mcp_url_answers.is_empty());
            break;
        }
        let DirectMcpCallOutcome::NeedsUser(question) = result else {
            panic!("must wait for user")
        };
        let requests = question.mcp_urls.as_ref().unwrap();
        if round == 0 {
            assert_eq!(requests[0].url, url);
        } else {
            assert!(requests.is_empty());
        }
        let values = if round == 0 {
            json!({"response_0":"accept"})
        } else {
            json!({})
        };
        journal
            .event(
                "run_waiting",
                json!({"node":harness.node.id,"question_id":question.id,"question":engine::journal_question(&question)}),
            )
            .unwrap();
        drop(journal);
        journal = harness.journal();
        assert!(
            matches!(journal.state().pending, Some(engine::Interaction::Question {question: saved}) if saved.id == question.id)
        );
        if round == 0 {
            harness
                .run
                .answers
                .insert(question.id.clone(), values.clone());
            let ctx = StepContext {
                run: &harness.run,
                journal: &journal,
                vars: &mut vars,
                llm: None,
            };
            assert!(
                execute(&mock, &ctx, &harness.node, url.clone())
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("requires an explicit answer")
            );
            assert_eq!(mock.hits.lock().unwrap().len(), 2);
        }
        journal
            .event(
                "user_answered",
                json!({"question_id":question.id,"values":values}),
            )
            .unwrap();
        drop(journal);
        journal = harness.journal();
    }
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn direct_mcp_url_server_error_after_consent_is_sanitized() {
    let mock = MockMcp::start().await;
    let harness = Harness::new();
    let journal = harness.journal();
    let mut vars = ValueBag::with_inputs(BTreeMap::new());
    let url = "reject".to_string();
    let question = {
        let ctx = StepContext {
            run: &harness.run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let DirectMcpCallOutcome::NeedsUser(question) =
            execute(&mock, &ctx, &harness.node, url.clone())
                .await
                .unwrap()
        else {
            panic!("must ask before the external interaction")
        };
        question
    };
    journal
        .event(
            "run_waiting",
            json!({"node":harness.node.id,"question_id":question.id,"question":engine::journal_question(&question)}),
        )
        .unwrap();
    journal
        .event(
            "user_answered",
            json!({"question_id":question.id,"values":{"response_0":"accept"}}),
        )
        .unwrap();
    let error = {
        let ctx = StepContext {
            run: &harness.run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        execute(&mock, &ctx, &harness.node, url.clone())
            .await
            .unwrap_err()
    };
    assert_eq!(
        error.to_string(),
        "step `call` failed: MCP URL continuation failed"
    );
    assert_eq!(mock.hits.lock().unwrap().len(), 2);
    assert!(journal.state().mcp_pending.is_empty());
    assert_eq!(
        journal
            .state()
            .operation_records
            .values()
            .next()
            .unwrap()
            .status,
        engine::OperationStatus::FailedIndeterminate
    );
    let text = std::fs::read_to_string(harness.run.metadata.join("journal.jsonl")).unwrap();
    assert!(!text.contains("synthetic-private-server-validation-detail"));
    assert!(!text.contains("synthetic-private-url"));
    assert!(!text.contains("start-external"));
}

#[tokio::test]
async fn direct_mcp_url_retry_after_restart_validates_original_result_before_redaction() {
    for (expected_echo, invalid, succeeds) in [
        (NO_STATE_URL, false, true),
        (NO_STATE_URL, true, false),
        ("[redacted]", false, false),
    ] {
        let mock = MockMcp::start_with_echo(expected_echo).await;
        let mut harness = Harness::new();
        let args = json!({"ask":"no-state","invalid":invalid});
        let mut vars = ValueBag::with_inputs(BTreeMap::new());
        for (links, answer) in [
            (
                Some(1),
                json!({"response_0":"accept","response_1":{"reference":NO_STATE_URL}}),
            ),
            (Some(0), json!({})),
            (None, json!({"response_0":{"name":"Ada"}})),
        ] {
            let journal = harness.journal();
            let outcome = {
                let ctx = StepContext {
                    run: &harness.run,
                    journal: &journal,
                    vars: &mut vars,
                    llm: None,
                };
                execute_with_arguments(&mock, &ctx, &harness.node, args.clone())
                    .await
                    .unwrap()
            };
            let DirectMcpCallOutcome::NeedsUser(question) = outcome else {
                panic!("must ask for consent, manual retry, or form input")
            };
            assert_eq!(question.mcp_urls.as_ref().map(Vec::len), links);
            if links == Some(1) {
                assert_eq!(
                    question.mcp_urls.as_ref().unwrap()[0].url,
                    NO_STATE_URL.to_ascii_lowercase()
                );
            }
            if links.is_none() {
                assert_eq!(question.fields.len(), 1);
                assert!(
                    serde_json::to_string(&question)
                        .unwrap()
                        .contains("Provide a name after [redacted]")
                );
            }
            journal
                .event(
                    "user_answered",
                    json!({"question_id":question.id.clone(),"values":answer.clone()}),
                )
                .unwrap();
            let projection = journal.state().answers.remove(&question.id).unwrap();
            assert!(!projection.to_string().contains(NO_STATE_URL));
            harness.run.answers.insert(question.id, projection);
        }
        let journal = harness.journal();
        let ctx = StepContext {
            run: &harness.run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let execution = execute_with_arguments(&mock, &ctx, &harness.node, args.clone()).await;
        let settled = settle_direct_mcp(
            &ctx,
            &harness.node,
            &params(None, false),
            execution,
            &args,
            None,
            0,
        );
        let state = journal.state();
        let receipt = state
            .operation_records
            .values()
            .find(|record| !record.digest.is_empty())
            .unwrap();
        let audit = std::fs::read_to_string(harness.run.metadata.join("audit.jsonl")).unwrap();
        let event = audit
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|record| record["t"] == "tool_call")
            .unwrap();
        assert!(!audit.contains("synthetic-direct-no-state"));
        if !succeeds {
            assert_eq!(
                settled.unwrap_err().to_string(),
                "step `call` failed: MCP URL continuation failed"
            );
            assert_eq!(receipt.status, engine::OperationStatus::FailedIndeterminate);
            assert!(receipt.result.is_none());
            assert!(receipt.result_ref.is_none());
            assert!(event["result"].is_null());
            assert_eq!(
                event["error"]["message"],
                "step `call` failed: MCP URL continuation failed"
            );
        } else {
            let StepOutcome::Success {
                output: Some(output),
                ..
            } = settled.unwrap()
            else {
                panic!("expected output")
            };
            let result = &output["result"];
            assert_eq!(
                result["structuredContent"],
                json!({"done":true,"echo":"[redacted]","nested":[{"[redacted]":"before [redacted] after"}]})
            );
            assert!(!output.to_string().contains("synthetic-direct-no-state"));
            assert_eq!(receipt.result.as_ref(), Some(result));
            assert_eq!(event["result"]["value"], *result);
        }
        assert!(!harness.run.metadata.join("mcp-url/pending.json").exists());
        let journal_text =
            std::fs::read_to_string(harness.run.metadata.join("journal.jsonl")).unwrap();
        if !succeeds {
            let finished = harness.records("operation_finished");
            assert_eq!(
                finished.last().unwrap()["reason"],
                engine::MCP_URL_CONTINUATION_FAILED
            );
        }
        assert!(!journal_text.contains("synthetic-direct-no-state"));
        assert!(
            !serde_json::to_string(&state)
                .unwrap()
                .contains("synthetic-direct-no-state")
        );
        assert_eq!(mock.hits.lock().unwrap().len(), 5);
    }
}

fn assert_disposition(result: &Result<StepOutcome, StepError>, policy: Option<McpCleanupPolicy>) {
    match policy {
        Some(PreserveExecution) | None => assert!(result.is_ok(), "{result:?}"),
        Some(FailFast) => assert!(
            matches!(result, Err(StepError::Refused { message, .. }) if message.contains("fail_fast"))
        ),
    }
}

fn assert_policy(fact: &Value, policy: Option<McpCleanupPolicy>) {
    assert_eq!(fact["cleanup_error"]["code"], "cleanup_failed");
    assert_eq!(
        fact["cleanup_settlement"]["policy"],
        serde_json::to_value(policy.unwrap_or(PreserveExecution)).unwrap()
    );
    assert_eq!(
        fact["cleanup_settlement"]["source"],
        if policy.is_some() {
            "node_parameter"
        } else {
            "default"
        }
    );
}

#[test]
fn execution_errors_keep_their_own_handling_including_optional_degradation() {
    for policy in [Some(PreserveExecution), Some(FailFast), None] {
        for optional in [false, true] {
            let harness = Harness::new();
            let journal = harness.journal();
            let mut vars = ValueBag::with_inputs(BTreeMap::new());
            let ctx = StepContext {
                run: &harness.run,
                journal: &journal,
                vars: &mut vars,
                llm: None,
            };
            let settled = settle(
                &ctx,
                &harness.node,
                policy,
                optional,
                Err(StepError::failed("call", "execution failed")),
            );
            if optional {
                assert!(matches!(
                    settled,
                    Ok(StepOutcome::Success { output: None, .. })
                ));
            } else {
                assert!(
                    matches!(settled, Err(StepError::Failed { message, .. }) if message == "execution failed")
                );
            }
            let fact = &harness.records("mcp_cleanup_settled")[0];
            assert_eq!(fact["status"], if optional { "degraded" } else { "failed" });
            assert_eq!(fact["cleanup_error"]["code"], "cleanup_failed");
            assert!(
                fact["cleanup_settlement"].is_null(),
                "execution errors never select a cleanup policy"
            );
            let audit = std::fs::read_to_string(harness.run.metadata.join("audit.jsonl")).unwrap();
            let call: Value = audit
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).unwrap())
                .find(|record| record["t"] == "tool_call")
                .unwrap();
            assert_eq!(call["status"], if optional { "degraded" } else { "failed" });
            assert_eq!(call["error"]["code"], "execution_failed");
            assert!(
                call["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("execution failed")
            );
            assert_eq!(call["cleanup_error"]["code"], "cleanup_failed");
        }
    }
}

#[test]
fn missing_policy_resolves_to_default_and_invalid_values_are_rejected() {
    let harness = Harness::new();
    let mut node = harness.node.clone();
    let params = super::validate::mcp_call_params(&node).unwrap();
    assert!(params.cleanup_failure.is_none());
    assert_eq!(params.cleanup_settlement().policy, PreserveExecution);
    assert_eq!(
        params.cleanup_settlement().source,
        api::McpCleanupPolicySource::Default
    );
    node.params.insert(
        "cleanup_failure".into(),
        toml::Value::String("ignore".into()),
    );
    assert!(super::validate::mcp_call_params(&node).is_err());
}

#[test]
fn cleanup_success_does_not_select_cleanup_policy() {
    for cleanup_failure in [None, Some(PreserveExecution), Some(FailFast)] {
        let harness = Harness::new();
        let journal = harness.journal();
        let mut vars = ValueBag::with_inputs(BTreeMap::new());
        let ctx = StepContext {
            run: &harness.run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let outcome = settle_direct_mcp(
            &ctx,
            &harness.node,
            &params(cleanup_failure, false),
            Ok(DirectMcpCallOutcome::Complete {
                value: json!({"ok": true}),
                private_url: false,
            }),
            &json!({}),
            None,
            0,
        )
        .unwrap();
        assert!(
            matches!(outcome, StepOutcome::Success { output: Some(value), .. } if value["result"]["ok"] == true)
        );
        assert!(harness.records("mcp_cleanup_settled").is_empty());
        let audit = std::fs::read_to_string(harness.run.metadata.join("audit.jsonl")).unwrap();
        let call: Value = audit
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|record| record["t"] == "tool_call")
            .unwrap();
        assert!(call["cleanup_error"].is_null());
        assert!(call["cleanup_settlement"].is_null());
    }
}

#[tokio::test]
async fn oversized_results_stay_bounded_in_events_but_replay_exact() {
    let mock = MockMcp::start().await;
    let harness = Harness::new();
    let audit = policy::AuditPolicy::from_config(&policy::AuditConfig {
        level: policy::AuditLevel::Minimal,
        ..Default::default()
    })
    .unwrap();
    let journal = JournalWriter::create_with_policies(
        &harness.run.metadata.join("journal.jsonl"),
        &harness.run.run_id,
        false,
        None,
        engine::JournalLimits::default(),
        audit,
        policy::AuditLimits::from_config(&policy::AuditConfig::default()),
    )
    .unwrap();
    let mut vars = ValueBag::with_inputs(BTreeMap::new());
    let ctx = StepContext {
        run: &harness.run,
        journal: &journal,
        vars: &mut vars,
        llm: None,
    };
    let execution = execute_large(&mock, &ctx, &harness.node).await;
    let Ok(DirectMcpCallOutcome::Complete { value: ref raw, .. }) = execution else {
        panic!("{execution:?}");
    };
    let raw = raw.clone();
    let raw_bytes = serde_json::to_vec(&raw).unwrap().len();
    assert!(
        raw_bytes > 64 * 1024,
        "large fixture must exceed the event bound"
    );
    let before = mock.hits.lock().unwrap().len();
    let outcome = settle(&ctx, &harness.node, None, false, execution);
    assert_disposition(&outcome, None);
    let fact = &harness.records("mcp_cleanup_settled")[0];
    assert_eq!(fact["truncated"], true);
    assert_eq!(fact["result"]["value"]["bytes"], raw_bytes);
    assert!(fact["result"]["value"]["summary"].is_string());
    assert_policy(fact, None);
    assert!(!harness.run.metadata.join("audit.jsonl").exists());
    drop(journal);
    let journal = harness.journal();
    let ctx = StepContext {
        run: &harness.run,
        journal: &journal,
        vars: &mut vars,
        llm: None,
    };
    let replay = execute_large(&mock, &ctx, &harness.node).await.unwrap();
    assert!(matches!(replay, DirectMcpCallOutcome::Complete { value, .. } if value == raw));
    assert_eq!(mock.hits.lock().unwrap().len(), before);
}

#[tokio::test]
async fn direct_mcp_event_value_limit_uses_the_contract_audit_config() {
    for (configured_limit, expect_truncated) in [(None, false), (Some(1024), true)] {
        let audit = configured_limit
            .map(|limit| format!("\n[audit]\nmax_tool_value_bytes = {limit}\n"))
            .unwrap_or_default();
        let harness = Harness::with_manifest(&format!(
            r#"
[generator]
id = "cleanup-test"
name = "Direct audit test"
version = "0.1.0"
[[flow]]
id = "call"
type = "mcp.call"
[flow.params]
server = "mock"
tool = "echo"
{audit}"#
        ));
        let journal = harness.journal();
        let mut vars = ValueBag::with_inputs(BTreeMap::new());
        let ctx = StepContext {
            run: &harness.run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let mock = MockMcp::start().await;
        // Between the shared 32 KiB ceiling and the direct path's 64 KiB
        // shipped default: only a configured override may truncate it.
        let execution =
            execute_with_arguments(&mock, &ctx, &harness.node, json!({"size": 20 * 1024}))
                .await
                .expect("direct call should succeed");
        let DirectMcpCallOutcome::Complete { value: raw, .. } = &execution else {
            panic!("{execution:?}");
        };
        let expected = raw.clone();
        let raw_bytes = serde_json::to_vec(&expected).unwrap().len();
        assert!(
            raw_bytes > 32 * 1024 && raw_bytes < 64 * 1024,
            "fixture must separate the two limits: {raw_bytes}"
        );
        settle(&ctx, &harness.node, None, false, Ok(execution)).expect("settlement should succeed");
        let fact = &harness.records("mcp_cleanup_settled")[0];
        assert_eq!(
            fact["truncated"], expect_truncated,
            "limit: {configured_limit:?}"
        );
        if expect_truncated {
            assert_eq!(fact["result"]["value"]["bytes"], raw_bytes);
            assert!(fact["result"]["value"]["summary"].is_string());
        } else {
            assert_eq!(fact["result"]["value"], expected);
        }
    }
}

#[tokio::test]
async fn raised_direct_audit_value_limit_retains_larger_tool_result() {
    // A deployment/contract must be able to raise the direct audit cap:
    // with a raised ceiling, an 80 KiB tool result (above the shipped 64
    // KiB direct default) is retained instead of truncated.
    let raised = policy::OperationalLimits {
        audit_tool_value_bytes: 128 * 1024,
        direct_mcp_tool_value_bytes: 128 * 1024,
        ..policy::OperationalLimits::default()
    };
    match policy::set_deployment_operational_limits(raised) {
        Ok(()) => {}
        Err(_) if policy::operational_limits() == &raised => {}
        Err(error) => panic!("raised ceiling must install: {error}"),
    }
    let harness = Harness::with_manifest(
        r#"
[generator]
id = "cleanup-test"
name = "Direct raised audit test"
version = "0.1.0"
[[flow]]
id = "call"
type = "mcp.call"
[flow.params]
server = "mock"
tool = "echo"

[audit]
max_tool_value_bytes = 98304
"#,
    );
    policy::AuditPolicy::from_config(&harness.run.contract.manifest.audit)
        .expect("a 96 KiB contract value must validate under a raised ceiling");
    assert_eq!(
        harness
            .run
            .contract
            .manifest
            .audit
            .direct_tool_event_value_limit_bytes(),
        96 * 1024
    );
    let journal = harness.journal();
    let mut vars = ValueBag::with_inputs(BTreeMap::new());
    let ctx = StepContext {
        run: &harness.run,
        journal: &journal,
        vars: &mut vars,
        llm: None,
    };
    let mock = MockMcp::start().await;
    // `size` is doubled in the journaled result (`content` plus
    // `structuredContent`), so 35 KiB of text separates the 64 KiB shipped
    // default from the raised 96 KiB limit.
    let execution = execute_with_arguments(&mock, &ctx, &harness.node, json!({"size": 35 * 1024}))
        .await
        .expect("direct call should succeed");
    let DirectMcpCallOutcome::Complete { value: raw, .. } = &execution else {
        panic!("{execution:?}");
    };
    let expected = raw.clone();
    let raw_bytes = serde_json::to_vec(&expected).unwrap().len();
    assert!(
        raw_bytes > 64 * 1024 && raw_bytes < 96 * 1024,
        "fixture must exceed the shipped 64 KiB direct default yet fit the raised 96 KiB limit: {raw_bytes}"
    );
    settle(&ctx, &harness.node, None, false, Ok(execution)).expect("settlement should succeed");
    let fact = &harness.records("mcp_cleanup_settled")[0];
    assert_eq!(
        fact["truncated"], false,
        "raised limit must retain the result"
    );
    assert_eq!(fact["result"]["value"], expected);
}

#[test]
fn direct_audit_value_above_deployment_ceiling_is_refused() {
    let raised = policy::OperationalLimits {
        audit_tool_value_bytes: 128 * 1024,
        direct_mcp_tool_value_bytes: 128 * 1024,
        ..policy::OperationalLimits::default()
    };
    match policy::set_deployment_operational_limits(raised) {
        Ok(()) => {}
        Err(_) if policy::operational_limits() == &raised => {}
        Err(error) => panic!("raised ceiling must install: {error}"),
    }
    let ceiling = policy::operational_limits()
        .audit_tool_value_bytes
        .min(policy::operational_limits().direct_mcp_tool_value_bytes);
    let over = policy::AuditConfig {
        max_tool_value_bytes: Some(ceiling + 1),
        ..policy::AuditConfig::default()
    };
    let error = policy::AuditPolicy::from_config(&over)
        .expect_err("a direct value above the configured ceiling must be refused");
    assert!(error.contains("max_tool_value_bytes"), "{error}");
}

#[test]
fn cleanup_policy_never_hides_invalid_completed_output_even_when_optional() {
    for policy in [None, Some(PreserveExecution), Some(FailFast)] {
        for optional in [false, true] {
            let harness = Harness::new();
            let journal = harness.journal();
            let mut vars = ValueBag::with_inputs(BTreeMap::new());
            let ctx = StepContext {
                run: &harness.run,
                journal: &journal,
                vars: &mut vars,
                llm: None,
            };
            let mut params = params(policy, optional);
            params.output_schema = Some(json!({"type": "string"}));
            let cleanup_error = StepError::failed("call", "injected close failure");
            let result = settle_direct_mcp(
                &ctx,
                &harness.node,
                &params,
                Ok(DirectMcpCallOutcome::Complete {
                    value: json!({"invalid": true}),
                    private_url: false,
                }),
                &json!({}),
                Some(&cleanup_error),
                0,
            );
            assert!(
                matches!(result, Err(StepError::Failed { message, .. }) if message.contains("output_schema"))
            );
            let fact = &harness.records("mcp_cleanup_settled")[0];
            assert_eq!(fact["status"], "failed");
            assert_eq!(fact["result"]["value"], json!({"invalid": true}));
            assert_policy(fact, policy);
        }
    }
}

#[tokio::test]
async fn direct_mcp_task_cancels_only_on_final_node_timeout_or_run_elapsed() {
    use engine::{Engine, EngineError, RunOptions, StepRegistry};

    const LIMIT: u64 = 10;
    for elapsed in [false, true] {
        let mock = MockMcp::start_with_timeout(NO_STATE_URL, 60).await;
        let harness = Harness::with_manifest(&format!(
            r#"
[generator]
id = "terminal-task"
name = "Terminal task"
version = "0.1.0"
[permissions]
fs_read = []
fs_write = []
network = ["127.0.0.1"]
commands = []
side_effects = "none"
containers = {{}}
{budget}
[[flow]]
id = "call"
type = "mcp.call"
[flow.retry]
max_attempts = 2
backoff_ms = 0
on_indeterminate = "fail"
timeout_secs = {timeout}
[flow.params]
server = "mock"
tool = "echo"
side_effects = false
optional = true
arguments = {{ task = true, blocked = true }}
"#,
            budget = if elapsed {
                format!("[budget]\nmax_elapsed_seconds = {LIMIT}")
            } else {
                String::new()
            },
            timeout = if elapsed { LIMIT * 2 } else { LIMIT },
        ));
        let run = &harness.run;
        let mut registry = StepRegistry::new();
        registry.register(McpCallStep {
            runtime: Arc::new(mock.runtime.clone()),
        });
        let engine = Engine::new(registry);
        let mut execution = Box::pin(engine.run_with_id(
            run.run_id.clone(),
            run.metadata.clone(),
            run.contract.clone(),
            BTreeMap::new(),
            RunOptions {
                elapsed_budget_mode: Default::default(),
                output_dir: run.workspace.clone(),
                json_events: false,
                event_sender: None,
                interactive: false,
                answers: BTreeMap::new(),
                confirmations: BTreeMap::new(),
                max_total_steps: 10,
                max_parallel_steps: 1,
                parallel_compatibility: Default::default(),
                llm_provider: None,
                llm_seed_override: None,
                run_refs: BTreeMap::new(),
                reuse: None,
                scheduler_yield: Default::default(),
                cancellation: run.cancellation.clone(),
                shutdown: None,
                operation_completion_record_failed: std::sync::Arc::new(
                    std::sync::atomic::AtomicBool::new(false),
                ),
            },
        ));
        let attempts = if elapsed { 1 } else { 2 };
        for attempt in 1..=attempts {
            tokio::select! {
                result = &mut execution => panic!("attempt {attempt} ended before polling: {result:?}"),
                polled = tokio::time::timeout(Duration::from_secs(3), mock.task_polled.notified()) =>
                    polled.expect("tasks/get was not observed"),
            }
            assert_eq!(
                mock.hits.lock().unwrap().len(),
                1,
                "never replay tools/call"
            );
            assert_eq!(*mock.task_events.lock().unwrap(), vec!["get"; attempt]);
            let sidecars = run.metadata.join("pending-payloads");
            let mut payloads = std::fs::read_dir(sidecars).unwrap();
            let path = payloads.next().unwrap().unwrap().path();
            assert!(payloads.next().is_none());
            assert!(
                std::fs::read_to_string(path)
                    .unwrap()
                    .contains(PRIVATE_TASK)
            );

            // Fire the deadline only once the remote poll is active. Use
            // real time for loopback I/O, not for deadline ordering.
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(LIMIT)).await;
            tokio::time::resume();
        }
        let error = tokio::time::timeout(Duration::from_secs(3), execution)
            .await
            .unwrap()
            .expect_err("the original deadline must win");
        if elapsed {
            assert!(
                matches!(
                    error,
                    EngineError::Step(StepError::ElapsedExceeded {
                        limit_secs: LIMIT,
                        ..
                    })
                ),
                "{error:?}"
            );
        } else {
            assert!(
                matches!(
                    error,
                    EngineError::Step(StepError::TimedOut {
                        timeout_secs: LIMIT,
                        ..
                    })
                ),
                "{error:?}"
            );
        }
        tokio::time::timeout(Duration::from_secs(3), mock.task_cancelled.notified())
            .await
            .expect("best-effort task cancellation must reach the server");
        let mut expected = vec!["get"; attempts];
        expected.push("cancel");
        assert_eq!(*mock.task_events.lock().unwrap(), expected);
        assert!(
            !std::fs::read_to_string(run.metadata.join("journal.jsonl"))
                .unwrap()
                .contains(PRIVATE_TASK)
        );
    }
}

#[tokio::test]
async fn direct_mcp_task_restores_form_and_updates_after_restart() {
    let mock = MockMcp::start().await;
    let mut harness = Harness::new();
    let args = json!({"task": true});
    let mut vars = ValueBag::with_inputs(BTreeMap::new());
    let answers = {
        let journal = harness.journal();
        let ctx = StepContext {
            run: &harness.run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let DirectMcpCallOutcome::NeedsUser(question) =
            execute_with_arguments(&mock, &ctx, &harness.node, args.clone())
                .await
                .unwrap()
        else {
            panic!("must suspend for form input")
        };
        assert_eq!(question.fields.len(), 1);
        assert!(question.mcp_urls.is_none());
        assert!(
            !serde_json::to_string(&question)
                .unwrap()
                .contains(PRIVATE_TASK)
        );
        assert!(mock.updates.lock().unwrap().is_empty());
        journal
            .event(
                "run_waiting",
                json!({"node":harness.node.id,"question_id":question.id,"question":question}),
            )
            .unwrap();
        journal
            .event(
                "user_answered",
                json!({"question_id":question.id,"values":{"response_0":{"name":"Ada"}}}),
            )
            .unwrap();
        journal.state().answers
    };
    harness.run = RunContext::for_tests(
        harness.run.run_id.clone(),
        harness.run.workspace.clone(),
        harness.run.metadata.clone(),
        harness.run.contract.clone(),
        BTreeMap::new(),
        answers,
    )
    .unwrap();
    let journal = harness.journal();
    journal
        .state()
        .ensure_resumable_operations(&harness.run.metadata)
        .unwrap();
    let ctx = StepContext {
        run: &harness.run,
        journal: &journal,
        vars: &mut vars,
        llm: None,
    };
    let DirectMcpCallOutcome::Complete {
        value,
        private_url: false,
    } = execute_with_arguments(&mock, &ctx, &harness.node, args.clone())
        .await
        .unwrap()
    else {
        panic!("must complete the original task")
    };
    assert_eq!(value["structuredContent"], json!({"done":true}));
    assert_eq!(*mock.hits.lock().unwrap(), [args]);
    assert_eq!(
        *mock.updates.lock().unwrap(),
        [json!({"profile":{"action":"accept","content":{"name":"Ada"}}})]
    );
    assert_eq!(
        std::fs::read_dir(harness.run.metadata.join("pending-payloads"))
            .unwrap()
            .count(),
        0
    );
    assert!(
        !std::fs::read_to_string(harness.run.metadata.join("journal.jsonl"))
            .unwrap()
            .contains(PRIVATE_TASK)
    );
}

#[tokio::test]
async fn direct_mcp_session_bound_task_fails_before_asking_or_replaying() {
    direct_mcp_session_bound_task(false).await;
}

#[tokio::test]
async fn direct_mcp_session_bound_task_polls_through_empty_input() {
    direct_mcp_session_bound_task(true).await;
}

async fn direct_mcp_session_bound_task(empty_input: bool) {
    let mock = MockMcp::start().await;
    mock.runtime.force_session_bound_task_handles_for_test();
    let harness = Harness::new();
    let arguments = if empty_input {
        json!({"task": true, "empty_input": true})
    } else {
        json!({"task": true})
    };
    let mut vars = ValueBag::with_inputs(BTreeMap::new());
    let journal = harness.journal();
    let ctx = StepContext {
        run: &harness.run,
        journal: &journal,
        vars: &mut vars,
        llm: None,
    };
    let session = mock
        .runtime
        .connect(
            "mock",
            &mcp::McpAccess {
                network_hosts: ["127.0.0.1".to_owned()].into(),
                commands: Vec::new(),
                workspace: ctx.run.workspace.as_std_path().to_owned(),
                host_cgroup: None,
                effects: None,
            },
            ctx.run.cancellation.clone(),
        )
        .await
        .unwrap();
    // The test-only runtime probe models OAuth/stdio's session-bound handles
    // while preserving the direct step and deterministic server boundary.
    assert!(!session.supports_task_resume_after_session_close());

    let execution = execute_direct_mcp_call(
        &session,
        "echo",
        arguments.clone(),
        &ctx,
        &harness.node,
        3,
        1_048_576,
    )
    .await;
    session.close().await.unwrap();
    let outcome = settle_direct_mcp(
        &ctx,
        &harness.node,
        &params(None, false),
        execution,
        &arguments,
        None,
        0,
    );

    if empty_input {
        let StepOutcome::Success {
            output: Some(value),
            ..
        } = outcome.unwrap()
        else {
            panic!("must complete the live task without asking for user input");
        };
        assert_eq!(value["result"]["structuredContent"], json!({"done": true}));
        let mut expected = vec!["get-empty"; EMPTY_TASK_POLLS];
        expected.push("get");
        assert_eq!(*mock.task_events.lock().unwrap(), expected);
    } else {
        assert!(matches!(
            outcome,
            Err(StepError::Refused { message, .. })
                if message.contains("cannot resume it after the session closes")
        ));
    }
    assert_eq!(*mock.hits.lock().unwrap(), [arguments]);
    assert!(mock.updates.lock().unwrap().is_empty());
    assert!(harness.records("mcp_input_pending").is_empty());
    assert!(harness.records("run_waiting").is_empty());
    let sidecars = harness.root.join("meta/pending-payloads");
    assert!(
        !sidecars.exists() || std::fs::read_dir(sidecars).unwrap().next().is_none(),
        "settled tasks must release their private sidecar"
    );
}

// Real OAuth session-open regression: expired/rejected refresh and reactive
// 401 `invalid_grant` must flow through `mcp.call` contract behavior. Uses
// the shared `mcp::test_support` issuer plus 401 MCP fixture.
use mcp::test_support::{OAuthFixture, OAuthRefresh};

fn real_oauth_harness(optional: bool, action: Option<&str>) -> Harness {
    let action = action
        .map(|action| format!("on_authorization_required = \"{action}\"\n"))
        .unwrap_or_default();
    Harness::with_manifest(&format!(
        r#"
[generator]
id = "cleanup-test"
name = "Authorization test"
version = "0.1.0"
[permissions]
fs_read = []
fs_write = ["workspace"]
network = ["127.0.0.1"]
commands = []
side_effects = "none"
side_effects_scope = "invocation"
[permissions.containers]
enabled = false
[[flow]]
id = "call"
type = "mcp.call"
[flow.params]
server = "oauth"
tool = "echo"
arguments = {{}}
side_effects = false
optional = {optional}
{action}"#
    ))
}

fn assert_no_oauth_disclosure(message: &str, debug: &str) {
    for rendered in [message, debug] {
        assert!(!rendered.contains("private-"), "{rendered}");
        assert!(!rendered.contains("canary"), "{rendered}");
        assert!(!rendered.contains("invalid_grant"), "{rendered}");
        assert!(!rendered.contains("127.0.0.1"), "{rendered}");
        assert!(!rendered.contains("WWW-Authenticate"), "{rendered}");
        assert!(!rendered.contains("www-authenticate"), "{rendered}");
    }
}

#[tokio::test]
async fn oauth_expired_refresh_rejection_flows_through_contract_policy() {
    use std::sync::atomic::Ordering;
    for (optional, configured, expected, source) in [
        (false, None, "fail", "default"),
        (true, None, "degrade", "default"),
        (false, Some("wait"), "wait", "node_parameter"),
        (false, Some("degrade"), "degrade", "node_parameter"),
        (true, Some("fail"), "fail", "node_parameter"),
    ] {
        let fixture = OAuthFixture::start("oauth", 0, OAuthRefresh::InvalidGrant).await;
        fixture.login().await;
        let harness = real_oauth_harness(optional, configured);
        let journal = harness.journal();
        let step = McpCallStep {
            runtime: Arc::new(fixture.mcp.clone()),
        };
        let result = tokio::time::timeout(
            Duration::from_secs(15),
            execute_authorization_step(&step, &harness, &journal),
        )
        .await
        .expect("expired OAuth session open must finish before the watchdog");
        match expected {
            "fail" => assert!(
                matches!(
                    result,
                    Err(StepError::McpAuthorizationRequired { ref server, .. })
                        if server == "oauth"
                ),
                "{result:?}"
            ),
            "wait" => assert!(
                matches!(
                    result,
                    Ok(StepOutcome::NeedsUser { ref question, .. })
                        if question.id.starts_with("mcp-auth:") && question.fields.is_empty()
                ),
                "{result:?}"
            ),
            "degrade" => assert!(
                matches!(result, Ok(StepOutcome::Success { output: None, .. })),
                "{result:?}"
            ),
            _ => unreachable!(),
        }
        // An expired credential must fail before any MCP request or tool
        // dispatch, so the contract keeps its fail/wait/degrade provenance.
        let event = harness.records("mcp_authorization_required");
        assert_eq!(event.len(), 1, "{event:?}");
        assert_eq!(event[0]["node"], "call");
        assert_eq!(event[0]["server"], "oauth");
        assert_eq!(event[0]["phase"], "connect");
        assert_eq!(event[0]["action"], expected);
        assert_eq!(event[0]["source"], source);
        assert!(harness.records("operation_started").is_empty());
        assert!(harness.records("tool_call").is_empty());
        assert_eq!(fixture.mcp_posts.load(Ordering::SeqCst), 0);
        assert!(fixture.token_posts.load(Ordering::SeqCst) >= 2);
        if let Err(error) = &result {
            assert_no_oauth_disclosure(&error.to_string(), &format!("{error:?}"));
        }
    }
}

#[tokio::test]
async fn oauth_reactive_401_invalid_grant_flows_through_contract_policy() {
    use std::sync::atomic::Ordering;
    for (optional, configured, expected, source) in [
        (false, None, "fail", "default"),
        (true, None, "degrade", "default"),
        (false, Some("wait"), "wait", "node_parameter"),
        (false, Some("degrade"), "degrade", "node_parameter"),
        (true, Some("fail"), "fail", "node_parameter"),
    ] {
        let fixture = OAuthFixture::start("oauth", 3600, OAuthRefresh::InvalidGrant).await;
        fixture.login().await;
        let harness = real_oauth_harness(optional, configured);
        let journal = harness.journal();
        let step = McpCallStep {
            runtime: Arc::new(fixture.mcp.clone()),
        };
        let result = tokio::time::timeout(
            Duration::from_secs(15),
            execute_authorization_step(&step, &harness, &journal),
        )
        .await
        .expect("reactive OAuth session open must finish before the watchdog");
        match expected {
            "fail" => assert!(
                matches!(
                    result,
                    Err(StepError::McpAuthorizationRequired { ref server, .. })
                        if server == "oauth"
                ),
                "{result:?}"
            ),
            "wait" => assert!(
                matches!(
                    result,
                    Ok(StepOutcome::NeedsUser { ref question, .. })
                        if question.id.starts_with("mcp-auth:") && question.fields.is_empty()
                ),
                "{result:?}"
            ),
            "degrade" => assert!(
                matches!(result, Ok(StepOutcome::Success { output: None, .. })),
                "{result:?}"
            ),
            _ => unreachable!(),
        }
        // A locally fresh token the server rejects exercises the reactive
        // 401 challenge plus the silent `invalid_grant` refresh behind it.
        let event = harness.records("mcp_authorization_required");
        assert_eq!(event.len(), 1, "{event:?}");
        assert_eq!(event[0]["node"], "call");
        assert_eq!(event[0]["server"], "oauth");
        assert_eq!(event[0]["phase"], "connect");
        assert_eq!(event[0]["action"], expected);
        assert_eq!(event[0]["source"], source);
        assert!(harness.records("operation_started").is_empty());
        assert!(harness.records("tool_call").is_empty());
        assert!(fixture.mcp_posts.load(Ordering::SeqCst) >= 1);
        assert!(fixture.token_posts.load(Ordering::SeqCst) >= 2);
        if let Err(error) = &result {
            let message = error.to_string();
            assert_eq!(
                message, "step `call` requires MCP authorization for `oauth`",
                "{error:?}"
            );
            assert_no_oauth_disclosure(&message, &format!("{error:?}"));
        }
    }
}

#[tokio::test]
async fn oauth_transient_refresh_failure_stays_generic_without_dispatch() {
    use std::sync::atomic::Ordering;
    let fixture = OAuthFixture::start("oauth", 0, OAuthRefresh::Transient).await;
    fixture.login().await;
    let harness = real_oauth_harness(false, None);
    let journal = harness.journal();
    let step = McpCallStep {
        runtime: Arc::new(fixture.mcp.clone()),
    };
    let error = tokio::time::timeout(
        Duration::from_secs(15),
        execute_authorization_step(&step, &harness, &journal),
    )
    .await
    .expect("transient OAuth session open must finish before the watchdog")
    .expect_err("a failing token endpoint must fail the session open");
    // A transient refresh failure must stay a distinct generic error, never
    // reconnect guidance, and must not dispatch a tool.
    assert!(
        !matches!(error, StepError::McpAuthorizationRequired { .. }),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "step `call` failed: MCP authorization failed: authorization protocol operation failed",
        "{error:?}"
    );
    assert_no_oauth_disclosure(&error.to_string(), &format!("{error:?}"));
    assert!(harness.records("mcp_authorization_required").is_empty());
    assert!(harness.records("operation_started").is_empty());
    assert!(harness.records("tool_call").is_empty());
    assert_eq!(fixture.mcp_posts.load(Ordering::SeqCst), 0);
    assert!(fixture.token_posts.load(Ordering::SeqCst) >= 2);
}
