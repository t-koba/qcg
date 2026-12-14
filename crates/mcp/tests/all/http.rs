//! Live streamable-HTTP MCP integration tests. The feature gate keeps these
//! server-backed assertions out of the default test target.
#![cfg(feature = "mcp-test-server")]

use mcp::{
    McpAccess, McpAuth, McpCallInput, McpCallOutcome, McpError, McpLifecycle, McpRuntime,
    McpServerSpec, McpSession, McpTaskHandle, McpTransport, OAuthCredentialStore,
};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, CancelTaskParams, CreateTaskResult,
    DetailedTask, ElicitRequest, ElicitRequestParams, ErrorCode, GetTaskParams, GetTaskResult,
    Implementation, InputRequest, InputRequiredResult, ListToolsResult, PaginatedRequestParams,
    ProtocolVersion, RequestMetaObject, ServerCapabilities, ServerConfig, Task, TaskPayload,
    TaskStatus, Tool, UpdateTaskParams,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
};
use rmcp::{ErrorData, ServerHandler};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
struct SessionServer {
    session_number: u64,
    calls: Arc<AtomicU64>,
}

impl ServerHandler for SessionServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Ok(ListToolsResult {
            tools: vec![
                Tool::new(
                    "echo",
                    "Echo one string.",
                    object(json!({
                        "type": "object",
                        "properties": { "value": { "type": "string" } },
                        "required": ["value"],
                        "additionalProperties": false
                    }))?,
                ),
                Tool::new(
                    "large",
                    "Return a large result.",
                    object(json!({
                        "type": "object",
                        "additionalProperties": false
                    }))?,
                ),
                Tool::new(
                    "slow",
                    "Wait before returning.",
                    object(json!({
                        "type": "object",
                        "additionalProperties": false
                    }))?,
                ),
                Tool::new(
                    "elicit",
                    "Require one MRTR form response.",
                    object(json!({
                        "type": "object",
                        "additionalProperties": false
                    }))?,
                ),
            ],
            ..Default::default()
        })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        if request.name == "large" {
            return Ok(CallToolResult::structured(json!({
                "value": "x".repeat(128 * 1024),
            }))
            .into());
        }
        if request.name == "slow" {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            return Ok(CallToolResult::structured(json!({ "finished": true })).into());
        }
        if request.name == "elicit" {
            if let Some(responses) = request.input_responses {
                return Ok(CallToolResult::structured(json!({
                    "response": responses.get("profile")
                }))
                .into());
            }
            let elicitation = InputRequest::Elicitation(ElicitRequest::new(
                ElicitRequestParams::FormElicitationParams {
                    meta: None,
                    message: "Provide a display name".into(),
                    requested_schema: serde_json::from_value(json!({
                        "type": "object",
                        "properties": { "name": { "type": "string" } },
                        "required": ["name"]
                    }))
                    .expect("test elicitation schema"),
                },
            ));
            return Ok(InputRequiredResult::new(
                Some(BTreeMap::from([("profile".into(), elicitation)])),
                Some("opaque-state".into()),
            )
            .into());
        }
        let value = request
            .arguments
            .as_ref()
            .and_then(|arguments| arguments.get("value"))
            .and_then(Value::as_str)
            .ok_or_else(|| ErrorData::invalid_params("value must be a string", None))?;
        let call_number = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(CallToolResult::structured(json!({
            "session": self.session_number,
            "call": call_number,
            "value": value,
        }))
        .into())
    }
}

#[tokio::test]
async fn modern_mrtr_is_exposed_for_durable_hitl_and_can_resume() {
    let cancellation = CancellationToken::new();
    let service: StreamableHttpService<SessionServer, LocalSessionManager> =
        StreamableHttpService::new(
            || {
                Ok(SessionServer {
                    session_number: 1,
                    calls: Arc::new(AtomicU64::new(0)),
                })
            },
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(false)
                .with_json_response(true)
                .with_cancellation_token(cancellation.child_token()),
        );
    let app = axum::Router::new().nest_service("/mcp", service);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server_cancellation = cancellation.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(server_cancellation.cancelled_owned())
            .await
            .unwrap();
    });
    let runtime = McpRuntime::from_specs(vec![spec_with_lifecycle(
        "mrtr",
        &format!("http://{address}/mcp"),
        McpLifecycle::Discover,
    )])
    .unwrap();
    let access = McpAccess {
        network_hosts: BTreeSet::from(["127.0.0.1".into()]),
        commands: vec![],
        workspace: std::env::current_dir().unwrap(),
        host_cgroup: None,
        effects: None,
    };
    let session = runtime
        .connect("mrtr", &access, CancellationToken::new())
        .await
        .unwrap();
    let McpCallOutcome::InputRequired(required) = session
        .call_tool_with_input("elicit", json!({}), McpCallInput::default())
        .await
        .unwrap()
    else {
        panic!("first MRTR response must require input");
    };
    assert_eq!(required.request_state.as_deref(), Some("opaque-state"));
    assert!(required.input_requests.contains_key("profile"));
    let McpCallOutcome::Complete(completed) = session
        .call_tool_with_input(
            "elicit",
            json!({}),
            McpCallInput {
                input_responses: Some(BTreeMap::from([(
                    "profile".into(),
                    json!({"action":"accept","content":{"name":"Ada"}}),
                )])),
                request_state: required.request_state,
                ..Default::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("answered MRTR response must complete");
    };
    assert_eq!(
        completed["structuredContent"]["response"]["content"]["name"],
        "Ada"
    );
    cancellation.cancel();
    server.await.unwrap();
}

fn object(value: Value) -> Result<Map<String, Value>, ErrorData> {
    value
        .as_object()
        .cloned()
        .ok_or_else(|| ErrorData::internal_error("test schema must be an object", None))
}

fn spec(id: &str, url: &str) -> McpServerSpec {
    spec_with_lifecycle(id, url, McpLifecycle::Initialize)
}

fn spec_with_lifecycle(id: &str, url: &str, lifecycle: McpLifecycle) -> McpServerSpec {
    McpServerSpec {
        origin: mcp::McpSpecOrigin::Untrusted,
        id: id.to_string(),
        transport: McpTransport::StreamableHttp,
        lifecycle,
        url: Some(url.to_string()),
        propagate_trace_context: false,
        allow_plaintext_private_http: false,
        deny_private_ips: false,
        command: vec![],
        env: BTreeMap::new(),
        env_from: BTreeMap::new(),
        headers: BTreeMap::new(),
        auth: McpAuth::None,
        credential_env: None,
        auth_header: None,
        auth_prefix: String::new(),
        oauth_scopes: vec![],
        oauth_client_id_env: None,
        oauth_client_secret_env: None,
        oauth_client_metadata_url: None,
        oauth_store: OAuthCredentialStore::Memory,
        allowed_hosts: vec!["127.0.0.1".into()],
        allowed_destinations: Vec::new(),
        non_network_tools: Vec::new(),
        destination_decider: Vec::new(),
        destination_decider_timeout_seconds: None,
        timeout_seconds: 5,
        max_response_bytes: 64 * 1024,
        tools_list_page_limit: 100,
        oauth_state_ttl_seconds: 600,
        task_poll_interval_ms: 250,
    }
}

#[derive(Clone)]
struct PaginatedToolsServer {
    cursor_bytes: usize,
    page_count: usize,
    page: Arc<AtomicU64>,
    received_cursors: Arc<Mutex<Vec<Option<String>>>>,
}

impl ServerHandler for PaginatedToolsServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let page = self.page.fetch_add(1, Ordering::SeqCst) as usize;
        self.received_cursors
            .lock()
            .expect("cursor observations should be available")
            .push(request.and_then(|params| params.cursor));
        let next_cursor = (page + 1 < self.page_count)
            .then(|| format!("{page:08x}{}", "x".repeat(self.cursor_bytes - 8)));
        Ok(ListToolsResult {
            next_cursor,
            ..Default::default()
        })
    }
}

async fn pagination_fixture(
    cursor_bytes: usize,
    page_count: usize,
    max_response_bytes: usize,
) -> (
    McpSession,
    Arc<Mutex<Vec<Option<String>>>>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let cancellation = CancellationToken::new();
    let received_cursors = Arc::new(Mutex::new(Vec::new()));
    let service: StreamableHttpService<PaginatedToolsServer, LocalSessionManager> =
        StreamableHttpService::new(
            {
                let received_cursors = received_cursors.clone();
                let page = Arc::new(AtomicU64::new(0));
                move || {
                    Ok(PaginatedToolsServer {
                        cursor_bytes,
                        page_count,
                        page: page.clone(),
                        received_cursors: received_cursors.clone(),
                    })
                }
            },
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default(),
        );
    let app = axum::Router::new().nest_service("/mcp", service);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server_cancellation = cancellation.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(server_cancellation.cancelled_owned())
            .await
            .unwrap();
    });
    let mut server_spec = spec("pagination", &format!("http://{address}/mcp"));
    server_spec.max_response_bytes = max_response_bytes;
    let runtime = McpRuntime::from_specs(vec![server_spec]).unwrap();
    let access = McpAccess {
        network_hosts: BTreeSet::from(["127.0.0.1".into()]),
        commands: vec![],
        workspace: std::env::current_dir().unwrap(),
        host_cgroup: None,
        effects: None,
    };
    let session = runtime
        .connect("pagination", &access, CancellationToken::new())
        .await
        .unwrap();
    (session, received_cursors, cancellation, server)
}

#[tokio::test]
async fn tools_list_bounds_cumulative_cursor_storage() {
    let (session, received_cursors, cancellation, server) = pagination_fixture(600, 6, 2048).await;
    let error = session
        .list_tools()
        .await
        .expect_err("cumulative cursor history must stay within the response budget");
    assert!(matches!(
        error,
        McpError::Transport(message) if message.contains("tools/list cursors exceeded 2048 bytes")
    ));
    assert_eq!(received_cursors.lock().unwrap().len(), 4);
    session.close().await.unwrap();
    cancellation.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn tools_list_preserves_small_opaque_cursors() {
    let (session, received_cursors, cancellation, server) = pagination_fixture(16, 3, 2048).await;
    assert!(session.list_tools().await.unwrap().is_empty());
    assert_eq!(
        *received_cursors.lock().unwrap(),
        vec![
            None,
            Some(format!("{:08x}{}", 0, "x".repeat(8))),
            Some(format!("{:08x}{}", 1, "x".repeat(8))),
        ]
    );
    session.close().await.unwrap();
    cancellation.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn malformed_success_json_fails_immediately_instead_of_timing_out() {
    let app = axum::Router::new().route(
        "/mcp",
        axum::routing::post(|| async {
            (
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                r#"{"jsonrpc":"2.0","result":}"#,
            )
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener should bind");
    let address = listener.local_addr().expect("listener has an address");
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("malformed MCP server should run");
    });
    let runtime = McpRuntime::from_specs(vec![spec("malformed", &format!("http://{address}/mcp"))])
        .expect("MCP profile should load");
    let access = McpAccess {
        network_hosts: BTreeSet::from(["127.0.0.1".into()]),
        commands: vec![],
        workspace: std::env::current_dir().expect("workspace should exist"),
        host_cgroup: None,
        effects: None,
    };
    let started = std::time::Instant::now();
    let error = match runtime
        .connect("malformed", &access, CancellationToken::new())
        .await
    {
        Ok(_) => panic!("malformed JSON-RPC must fail during initialization"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("invalid JSON-RPC"), "{error}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(4),
        "malformed response should fail before the five-second profile timeout"
    );
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn streamable_http_sessions_use_real_protocol_and_keep_state_isolated() {
    let next_session = Arc::new(AtomicU64::new(0));
    let factory_counter = next_session.clone();
    let cancellation = CancellationToken::new();
    let service: StreamableHttpService<SessionServer, LocalSessionManager> =
        StreamableHttpService::new(
            move || {
                Ok(SessionServer {
                    session_number: factory_counter.fetch_add(1, Ordering::SeqCst) + 1,
                    calls: Arc::new(AtomicU64::new(0)),
                })
            },
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default()
                .with_cancellation_token(cancellation.child_token()),
        );
    let app = axum::Router::new().nest_service("/mcp", service);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener should bind");
    let address = listener.local_addr().expect("listener has an address");
    let server_cancellation = cancellation.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(server_cancellation.cancelled_owned())
            .await
            .expect("MCP test server should run");
    });

    let url = format!("http://{address}/mcp");
    let runtime =
        McpRuntime::from_specs(vec![spec("shared", &url)]).expect("HTTP profile should load");
    let access = McpAccess {
        network_hosts: BTreeSet::from(["127.0.0.1".into()]),
        commands: vec![],
        workspace: std::env::current_dir().expect("workspace should exist"),
        host_cgroup: None,
        effects: None,
    };
    let (one, two) = tokio::join!(
        runtime.connect("shared", &access, CancellationToken::new()),
        runtime.connect("shared", &access, CancellationToken::new()),
    );
    let one = one.expect("first HTTP MCP session should initialize");
    let two = two.expect("second HTTP MCP session should initialize");
    assert_eq!(one.protocol_version().as_deref(), Some("2025-11-25"));
    assert_eq!(two.protocol_version().as_deref(), Some("2025-11-25"));
    let tools = one.list_tools().await.expect("tools/list");
    assert_eq!(tools[0].name, "echo");
    assert_eq!(tools[1].name, "large");

    let (one_result, two_result) = tokio::join!(
        one.call_tool("echo", json!({ "value": "one" })),
        two.call_tool("echo", json!({ "value": "two" })),
    );
    let one_result = one_result.expect("first call should complete");
    let two_result = two_result.expect("second call should complete");
    assert_ne!(
        one_result["structuredContent"]["session"],
        two_result["structuredContent"]["session"]
    );
    assert_eq!(one_result["structuredContent"]["call"], 1);
    assert_eq!(two_result["structuredContent"]["call"], 1);

    one.close().await.expect("first session should close");
    two.close().await.expect("second session should close");
    cancellation.cancel();
    server.await.expect("server task should stop");
}

#[derive(Clone)]
struct MissingToolsMethodServer;

impl ServerHandler for MissingToolsMethodServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Err(ErrorData::new(
            ErrorCode::METHOD_NOT_FOUND,
            "synthetic private remote diagnostic",
            None,
        ))
    }
}

#[tokio::test]
async fn reachable_missing_tools_method_remains_typed_and_private() {
    let service = StreamableHttpService::new(
        || Ok(MissingToolsMethodServer),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    let runtime = McpRuntime::from_specs(vec![spec(
        "missing-tools",
        &format!("http://{address}/mcp"),
    )])
    .unwrap();
    let access = McpAccess {
        network_hosts: BTreeSet::from(["127.0.0.1".into()]),
        commands: vec![],
        workspace: std::env::current_dir().unwrap(),
        host_cgroup: None,
        effects: None,
    };
    let session = runtime
        .connect("missing-tools", &access, CancellationToken::new())
        .await
        .unwrap();
    let error = session.list_tools().await.unwrap_err();
    assert!(matches!(
        error,
        McpError::RemoteError {
            method: "tools/list",
            code: -32601
        }
    ));
    assert!(
        !error
            .to_string()
            .contains("synthetic private remote diagnostic")
    );
    session.close().await.unwrap();
    server.abort();
}

fn transport_message(error: &McpError) -> Option<&str> {
    match error {
        McpError::Transport(message) | McpError::TransportDiagnostic { message, .. } => {
            Some(message)
        }
        _ => None,
    }
}

#[tokio::test]
async fn refused_loopback_connection_stays_a_transport_error() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let runtime = McpRuntime::from_specs(vec![spec(
        "connection-refused",
        &format!("http://{address}/mcp"),
    )])
    .unwrap();
    let access = McpAccess {
        network_hosts: BTreeSet::from(["127.0.0.1".into()]),
        commands: vec![],
        workspace: std::env::current_dir().unwrap(),
        host_cgroup: None,
        effects: None,
    };
    let error = match runtime
        .connect("connection-refused", &access, CancellationToken::new())
        .await
    {
        Ok(_) => panic!("no listener should be unavailable"),
        Err(error) => error,
    };
    assert!(transport_message(&error).is_some());
    assert!(error.to_string().starts_with("MCP transport failed: "));
}

#[tokio::test]
async fn streamable_http_bounds_raw_json_before_deserialization() {
    let cancellation = CancellationToken::new();
    let service: StreamableHttpService<SessionServer, LocalSessionManager> =
        StreamableHttpService::new(
            || {
                Ok(SessionServer {
                    session_number: 1,
                    calls: Arc::new(AtomicU64::new(0)),
                })
            },
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(false)
                .with_json_response(true)
                .with_cancellation_token(cancellation.child_token()),
        );
    let app = axum::Router::new().nest_service("/mcp", service);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener should bind");
    let address = listener.local_addr().expect("listener has an address");
    let server_cancellation = cancellation.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(server_cancellation.cancelled_owned())
            .await
            .expect("MCP test server should run");
    });

    let url = format!("http://{address}/mcp");
    let runtime = McpRuntime::from_specs(vec![spec_with_lifecycle(
        "bounded",
        &url,
        McpLifecycle::Discover,
    )])
    .expect("HTTP profile should load");
    let access = McpAccess {
        network_hosts: BTreeSet::from(["127.0.0.1".into()]),
        commands: vec![],
        workspace: std::env::current_dir().expect("workspace should exist"),
        host_cgroup: None,
        effects: None,
    };
    let session = runtime
        .connect("bounded", &access, CancellationToken::new())
        .await
        .expect("stateless MCP session should initialize");
    assert_eq!(session.protocol_version().as_deref(), Some("2026-07-28"));
    let error = session
        .call_tool("large", json!({}))
        .await
        .expect_err("raw JSON response must be bounded before deserialization");
    assert!(
        transport_message(&error)
            .is_some_and(|message| message.contains("HTTP response exceeded 65536 bytes"))
    );

    cancellation.cancel();
    server.await.expect("server task should stop");
}

#[tokio::test]
async fn streamable_http_call_honors_run_cancellation() {
    let server_cancellation = CancellationToken::new();
    let service: StreamableHttpService<SessionServer, LocalSessionManager> =
        StreamableHttpService::new(
            || {
                Ok(SessionServer {
                    session_number: 1,
                    calls: Arc::new(AtomicU64::new(0)),
                })
            },
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default()
                .with_cancellation_token(server_cancellation.child_token()),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener should bind");
    let address = listener.local_addr().expect("listener has an address");
    let shutdown = server_cancellation.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
            .expect("MCP test server should run");
    });

    let runtime = McpRuntime::from_specs(vec![spec("cancel", &format!("http://{address}/mcp"))])
        .expect("HTTP profile should load");
    let access = McpAccess {
        network_hosts: BTreeSet::from(["127.0.0.1".into()]),
        commands: vec![],
        workspace: std::env::current_dir().expect("workspace should exist"),
        host_cgroup: None,
        effects: None,
    };
    let run_cancellation = CancellationToken::new();
    let session = runtime
        .connect("cancel", &access, run_cancellation.clone())
        .await
        .expect("MCP session should initialize");
    let cancel = run_cancellation.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        cancel.cancel();
    });
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        session.call_tool("slow", json!({})),
    )
    .await
    .expect("cancellation should stop the call promptly")
    .expect_err("the call should be canceled");
    assert!(matches!(error, mcp::McpError::Canceled));

    drop(session);
    server_cancellation.cancel();
    server.await.expect("server task should stop");
}

#[derive(Debug, Clone)]
struct TaskStallServer {
    lifecycle: McpLifecycle,
    get_calls: Arc<AtomicU64>,
    cancel_calls: Arc<AtomicU64>,
}

impl TaskStallServer {
    fn assert_client_context(&self, meta: &RequestMetaObject) {
        // Inspect the received request metadata, not the session's fallback context.
        match self.lifecycle {
            McpLifecycle::Discover => {
                assert_eq!(meta.protocol_version(), Some(ProtocolVersion::V_2026_07_28));
                assert_eq!(
                    meta.client_info(),
                    Some(Implementation::new(
                        policy::default_service_name(),
                        env!("CARGO_PKG_VERSION"),
                    ))
                );
                assert!(
                    meta.client_capabilities()
                        .is_some_and(|caps| caps.supports_tasks()),
                    "request must advertise the Tasks extension in clientCapabilities"
                );
            }
            McpLifecycle::Initialize => {
                assert!(meta.protocol_version().is_none());
                assert!(meta.client_info().is_none());
                assert!(meta.client_capabilities().is_none());
            }
        }
    }
}

impl ServerHandler for TaskStallServer {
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
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        self.assert_client_context(&context.meta);
        Ok(ListToolsResult {
            tools: vec![Tool::new(
                "task-slow",
                "Stalled task.",
                object(json!({
                    "type": "object",
                    "properties": {
                        "x-mcp-header": { "type": "string" },
                        "value": { "type": "string" }
                    },
                    "dependentRequired": { "x-mcp-header": ["value"] },
                    "additionalProperties": false
                }))?,
            )],
            ..Default::default()
        })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        self.assert_client_context(&context.meta);
        if request.name != "task-slow" {
            return Err(ErrorData::invalid_params("unknown tool", None));
        }
        Ok(CreateTaskResult::new(Task::new(
            "task-1",
            TaskStatus::Working,
            "2025-11-25T10:30:00Z",
            "2025-11-25T10:40:00Z",
        ))
        .into())
    }

    async fn get_task(
        &self,
        _request: GetTaskParams,
        context: RequestContext<RoleServer>,
    ) -> Result<GetTaskResult, ErrorData> {
        self.assert_client_context(&context.meta);
        self.get_calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        Ok(GetTaskResult::new(DetailedTask::new(
            Task::new(
                "task-1",
                TaskStatus::Working,
                "2025-11-25T10:30:00Z",
                "2025-11-25T10:40:00Z",
            ),
            TaskPayload::Working,
        )))
    }

    async fn cancel_task(
        &self,
        _request: CancelTaskParams,
        context: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        self.assert_client_context(&context.meta);
        self.cancel_calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        Ok(())
    }
}

#[tokio::test]
async fn discover_http_tasks_carry_client_context_through_cancellation() {
    let get_calls = Arc::new(AtomicU64::new(0));
    let cancel_calls = Arc::new(AtomicU64::new(0));
    let state = TaskStallServer {
        lifecycle: McpLifecycle::Discover,
        get_calls: Arc::clone(&get_calls),
        cancel_calls: Arc::clone(&cancel_calls),
    };
    let server_cancellation = CancellationToken::new();
    let service: StreamableHttpService<TaskStallServer, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok(state.clone()),
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(false)
                .with_json_response(true)
                .with_cancellation_token(server_cancellation.child_token()),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener should bind");
    let address = listener.local_addr().expect("listener has an address");
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .expect("MCP test server should run");
    });

    let mut profile = spec_with_lifecycle(
        "task-cancel",
        &format!("http://{address}/mcp"),
        McpLifecycle::Discover,
    );
    profile.timeout_seconds = 15;
    profile.task_poll_interval_ms = 50;
    let runtime = McpRuntime::from_specs(vec![profile]).expect("HTTP profile should load");
    let access = McpAccess {
        network_hosts: BTreeSet::from(["127.0.0.1".into()]),
        commands: vec![],
        workspace: std::env::current_dir().expect("workspace should exist"),
        host_cgroup: None,
        effects: None,
    };
    let run_cancellation = CancellationToken::new();
    let session = runtime
        .connect("task-cancel", &access, run_cancellation.clone())
        .await
        .expect("MCP session should discover");
    let tools = session
        .list_tools()
        .await
        .expect("list tools with client context");
    let [tool] = tools.as_slice() else {
        panic!("tools/list must retain the tool with a dependency named x-mcp-header");
    };
    assert_eq!(tool.name, "task-slow");
    assert_eq!(
        tool.input_schema["dependentRequired"],
        json!({ "x-mcp-header": ["value"] })
    );
    // Pinned, not spawned: the session must outlive the call or its drop
    // tears down the transport the detached cleanup travels on.
    let call = session.call_tool("task-slow", json!({}));
    tokio::pin!(call);
    let waited = std::time::Instant::now();
    while get_calls.load(Ordering::SeqCst) == 0 {
        if waited.elapsed() > std::time::Duration::from_secs(5) {
            panic!("stalled poll never began");
        }
        tokio::select! {
            () = tokio::time::sleep(std::time::Duration::from_millis(10)) => {},
            _ = &mut call => panic!("stalled call finished before poll began"),
        }
    }
    let started = std::time::Instant::now();
    run_cancellation.cancel();
    let error = tokio::time::timeout(std::time::Duration::from_secs(10), call)
        .await
        .expect("stalled poll and cleanup must stay bounded")
        .expect_err("stalled task must cancel");
    assert!(
        matches!(error, mcp::McpError::Canceled),
        "stalled task must stay Canceled, got: {error}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "cancellation must win well before the 15s profile timeout"
    );
    assert!(
        get_calls.load(Ordering::SeqCst) >= 1,
        "cancel must happen after the poll began"
    );
    // Detached remote cleanup travels over HTTP after Canceled returns.
    let cleanup_waited = std::time::Instant::now();
    while cancel_calls.load(Ordering::SeqCst) == 0 {
        if cleanup_waited.elapsed() > std::time::Duration::from_secs(2) {
            panic!("bounded remote cleanup must be attempted");
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn streamable_http_task_poll_honors_cancellation_near_deadline() {
    // Short profiles must not turn observed cancellation into TimedOut: the
    // 5s cleanup bound alone exceeds the whole operation budget here, so
    // cleanup stays detached and Canceled wins.
    let get_calls = Arc::new(AtomicU64::new(0));
    let cancel_calls = Arc::new(AtomicU64::new(0));
    let state = TaskStallServer {
        lifecycle: McpLifecycle::Initialize,
        get_calls: Arc::clone(&get_calls),
        cancel_calls: Arc::clone(&cancel_calls),
    };
    let server_cancellation = CancellationToken::new();
    let service: StreamableHttpService<TaskStallServer, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok(state.clone()),
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default()
                .with_cancellation_token(server_cancellation.child_token()),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener should bind");
    let address = listener.local_addr().expect("listener has an address");
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .expect("MCP test server should run");
    });

    let mut profile = spec("task-deadline", &format!("http://{address}/mcp"));
    profile.timeout_seconds = 3;
    profile.task_poll_interval_ms = 50;
    let runtime = McpRuntime::from_specs(vec![profile]).expect("HTTP profile should load");
    let access = McpAccess {
        network_hosts: BTreeSet::from(["127.0.0.1".into()]),
        commands: vec![],
        workspace: std::env::current_dir().expect("workspace should exist"),
        host_cgroup: None,
        effects: None,
    };
    let run_cancellation = CancellationToken::new();
    let session = runtime
        .connect("task-deadline", &access, run_cancellation.clone())
        .await
        .expect("MCP session should initialize");
    // Pinned, not spawned: the session must outlive the call or its drop
    // tears down the transport the detached cleanup travels on.
    let call = session.call_tool("task-slow", json!({}));
    tokio::pin!(call);
    let waited = std::time::Instant::now();
    while get_calls.load(Ordering::SeqCst) == 0 {
        if waited.elapsed() > std::time::Duration::from_secs(5) {
            panic!("stalled poll never began");
        }
        tokio::select! {
            () = tokio::time::sleep(std::time::Duration::from_millis(10)) => {},
            _ = &mut call => panic!("stalled call finished before poll began"),
        }
    }
    let started = std::time::Instant::now();
    run_cancellation.cancel();
    let error = tokio::time::timeout(std::time::Duration::from_secs(10), call)
        .await
        .expect("cancellation must beat the 3s profile deadline")
        .expect_err("stalled task must cancel");
    assert!(
        matches!(error, mcp::McpError::Canceled),
        "cancellation near the deadline must stay Canceled, got: {error}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(3),
        "cancellation must win before the 3s profile timeout"
    );
    let cleanup_waited = std::time::Instant::now();
    while cancel_calls.load(Ordering::SeqCst) == 0 {
        if cleanup_waited.elapsed() > std::time::Duration::from_secs(2) {
            panic!("bounded remote cleanup must be attempted");
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    server.abort();
    let _ = server.await;
}

#[derive(Clone, Copy)]
enum TaskMode {
    Completes,
    RequiresInput,
    EmptyInput,
    InterruptedInput,
    ChangesUrl,
    ChangesForm,
    Expired,
    EchoesId,
    Failed,
    CompletedError,
    Unadvertised,
}

#[derive(Clone)]
struct ResumableTaskServer {
    mode: TaskMode,
    events: Arc<std::sync::Mutex<Vec<&'static str>>>,
}

const TASK_ID: &str = "receiver-issued-task";

fn test_task(status: TaskStatus) -> Task {
    Task::new(
        TASK_ID,
        status,
        "2025-11-25T10:30:00Z",
        "2025-11-25T10:40:00Z",
    )
    .with_poll_interval_ms(1) // The client applies its minimum.
}

fn task_answer() -> Value {
    json!({"action":"accept","content":{"name":"Ada"}})
}

fn changed_task_input(mode: TaskMode, changed: bool) -> InputRequest {
    match mode {
        TaskMode::ChangesUrl => InputRequest::Elicitation(ElicitRequest::new(
            ElicitRequestParams::UrlElicitationParams {
                meta: None,
                message: "Authorize the external site".into(),
                url: if changed {
                    "https://example.test/changed?token=two".into()
                } else {
                    "https://example.test/original?token=one".into()
                },
                elicitation_id: "approval".into(),
            },
        )),
        TaskMode::ChangesForm => InputRequest::Elicitation(ElicitRequest::new(
            ElicitRequestParams::FormElicitationParams {
                meta: None,
                message: "Provide a value".into(),
                requested_schema: serde_json::from_value(if changed {
                    json!({"type":"object","properties":{"name":{"type":"number"}},"required":["name"]})
                } else {
                    json!({"type":"object","properties":{"name":{"type":"string"}},"required":["name"]})
                })
                .unwrap(),
            },
        )),
        _ => unreachable!("only changed-input test modes have a changing request"),
    }
}

fn changed_task_inputs(mode: TaskMode, changed: bool) -> BTreeMap<String, InputRequest> {
    BTreeMap::from([("approval".into(), changed_task_input(mode, changed))])
}

impl ServerHandler for ResumableTaskServer {
    fn get_info(&self) -> ServerConfig {
        let capabilities = ServerCapabilities::builder().enable_tools();
        let capabilities = if matches!(self.mode, TaskMode::Unadvertised) {
            capabilities
        } else {
            capabilities.enable_tasks()
        };
        ServerConfig::new(capabilities.build())
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        assert_eq!(request.name, "task");
        assert!(request.input_responses.is_none());
        self.events.lock().unwrap().push("call");
        Ok(CreateTaskResult::new(test_task(TaskStatus::Working)).into())
    }

    async fn get_task(
        &self,
        request: GetTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<GetTaskResult, ErrorData> {
        assert_eq!(request.task_id, TASK_ID);
        let mut events = self.events.lock().unwrap();
        let first_get = !events.contains(&"get");
        // Model an eventually consistent update: one stale get before the result.
        let update_visible = events
            .split(|event| *event == "update")
            .nth(1)
            .is_some_and(|after_update| !after_update.is_empty());
        events.push("get");
        let payload = match self.mode {
            TaskMode::Expired => return Err(ErrorData::invalid_params("task expired", None)),
            TaskMode::Completes if first_get => TaskPayload::Working,
            TaskMode::Unadvertised => TaskPayload::Working,
            TaskMode::EchoesId => TaskPayload::Completed {
                result: object(json!({
                    "content": [],
                    "structuredContent": {"task": request.task_id}
                }))?,
            },
            TaskMode::Failed => TaskPayload::Failed {
                error: object(json!({
                    "message":"synthetic-private-task-detail",
                    "requestState":"synthetic-private-request-state",
                    "inputRequest":{"url":"https://example.test/private-task-input"}
                }))?,
            },
            TaskMode::CompletedError => TaskPayload::Completed {
                result: object(json!({
                    "isError":true,
                    "content":[{"type":"text","text":"synthetic-private-completed-task-error"}],
                    "structuredContent":{"requestState":"synthetic-private-request-state"}
                }))?,
            },
            TaskMode::ChangesUrl | TaskMode::ChangesForm => TaskPayload::InputRequired {
                input_requests: changed_task_inputs(self.mode, !first_get),
            },
            TaskMode::EmptyInput => TaskPayload::InputRequired {
                input_requests: BTreeMap::new(),
            },
            TaskMode::InterruptedInput if *events == ["call", "get", "get"] => TaskPayload::InputRequired {
                input_requests: BTreeMap::new(),
            },
            TaskMode::RequiresInput | TaskMode::InterruptedInput if !update_visible => TaskPayload::InputRequired {
                input_requests: BTreeMap::from([(
                    "profile".into(),
                    InputRequest::Elicitation(ElicitRequest::new(ElicitRequestParams::FormElicitationParams {
                        meta: None,
                        message: "Provide a name".into(),
                        requested_schema: serde_json::from_value(json!({"type": "object", "properties": { "name": { "type": "string" } }})).unwrap(),
                    })),
                )]),
            },
            _ => TaskPayload::Completed {
                result: object(json!({"content": [], "structuredContent": {"task": "completed"}}))?,
            },
        };
        Ok(GetTaskResult::new(DetailedTask::new(
            test_task(payload.status()),
            payload,
        )))
    }

    async fn update_task(
        &self,
        request: UpdateTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        assert!(matches!(self.mode, TaskMode::RequiresInput));
        assert_eq!(request.task_id, TASK_ID);
        assert_eq!(
            request.input_responses,
            BTreeMap::from([("profile".into(), task_answer())])
        );
        self.events.lock().unwrap().push("update");
        Ok(())
    }
}

struct TaskFixture {
    runtime: McpRuntime,
    access: McpAccess,
    events: Arc<std::sync::Mutex<Vec<&'static str>>>,
    server: tokio::task::JoinHandle<()>,
}

impl TaskFixture {
    async fn start(mode: TaskMode) -> Self {
        let events = Arc::default();
        let state = ResumableTaskServer {
            mode,
            events: Arc::clone(&events),
        };
        let service = StreamableHttpService::new(
            move || Ok(state.clone()),
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
                .await
                .unwrap();
        });
        let mut profile = spec("tasks", &format!("http://{address}/mcp"));
        if matches!(mode, TaskMode::EmptyInput) {
            profile.timeout_seconds = 1;
        }
        Self {
            runtime: McpRuntime::from_specs(vec![profile]).unwrap(),
            access: McpAccess {
                network_hosts: BTreeSet::from(["127.0.0.1".into()]),
                commands: vec![],
                workspace: std::env::current_dir().unwrap(),
                host_cgroup: None,
                effects: None,
            },
            events,
            server,
        }
    }

    async fn connect(&self) -> McpSession {
        self.runtime
            .connect("tasks", &self.access, CancellationToken::new())
            .await
            .unwrap()
    }

    fn assert_events(&self, expected: &[&str]) {
        assert_eq!(*self.events.lock().unwrap(), expected);
    }
}

impl Drop for TaskFixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn start_remote_task(session: &McpSession) -> McpTaskHandle {
    assert_eq!(session.supports_tasks(), Some(true));
    let McpCallOutcome::TaskStarted(handle) = session
        .call_tool_with_input("task", json!({}), McpCallInput::default())
        .await
        .unwrap()
    else {
        panic!("the receiver's handle must be exposed before polling");
    };
    assert_eq!(handle.task_id(), TASK_ID);
    assert_eq!(handle.poll_interval_ms(), 50);
    handle
}

#[tokio::test]
async fn streamable_http_task_starts_before_poll_and_resumes_across_sessions() {
    let fixture = TaskFixture::start(TaskMode::Completes).await;
    let session = fixture.connect().await;
    let handle = start_remote_task(&session).await;
    fixture.assert_events(&["call"]);
    session.close().await.unwrap();
    let handle = serde_json::from_value(serde_json::to_value(handle).unwrap()).unwrap();
    let session = fixture.connect().await;
    let McpCallOutcome::Complete(result) = session
        .call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                task: Some(&handle),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("task must complete")
    };
    assert_eq!(result["structuredContent"]["task"], "completed");
    fixture.assert_events(&["call", "get", "get"]);
}

#[tokio::test]
async fn streamable_http_task_rejects_a_repointed_profile_before_polling() {
    let original = TaskFixture::start(TaskMode::RequiresInput).await;
    let session = original.connect().await;
    let handle = start_remote_task(&session).await;
    let McpCallOutcome::InputRequired(required) = session
        .call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                task: Some(&handle),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("task must request input");
    };
    let profile_id = session.server_id().to_owned();
    session.close().await.unwrap();
    let handle = serde_json::from_value(serde_json::to_value(handle).unwrap()).unwrap();

    let replacement = TaskFixture::start(TaskMode::RequiresInput).await;
    let session = replacement.connect().await;
    assert_eq!(session.server_id(), profile_id);
    assert_eq!(session.supports_tasks(), Some(true));
    let result = session
        .call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                input_responses: Some(BTreeMap::from([("profile".into(), task_answer())])),
                task: Some(&handle),
                task_input_requests: Some(&required.input_requests),
                ..Default::default()
            },
        )
        .await;
    replacement.assert_events(&[]);
    original.assert_events(&["call", "get"]);
    let error = result.unwrap_err();
    assert!(matches!(error, McpError::TaskUnrecoverable));
    assert!(!error.to_string().contains(TASK_ID));
}

#[tokio::test]
async fn streamable_http_unadvertised_task_fails_without_polling_or_replay() {
    let fixture = TaskFixture::start(TaskMode::Unadvertised).await;
    let session = fixture.connect().await;
    let error = session
        .call_tool_with_input("task", json!({}), McpCallInput::default())
        .await
        .unwrap_err();
    assert!(matches!(error, McpError::TaskUnrecoverable));
    fixture.assert_events(&["call"]);
}

#[tokio::test]
async fn streamable_http_task_rejects_empty_and_unbound_resumed_handles_without_polling() {
    let fixture = TaskFixture::start(TaskMode::Completes).await;
    let session = fixture.connect().await;
    let handle = start_remote_task(&session).await;
    let saved = serde_json::to_value(handle).unwrap();
    let mut empty = saved.clone();
    empty["task_id"] = json!("");
    let mut unbound = saved;
    unbound.as_object_mut().unwrap().remove("recipient_scope");

    for value in [empty, unbound] {
        let handle = serde_json::from_value(value).unwrap();
        let result = session
            .call_tool_with_input(
                "task",
                json!({}),
                McpCallInput {
                    task: Some(&handle),
                    ..Default::default()
                },
            )
            .await;
        fixture.assert_events(&["call"]);
        assert!(matches!(result, Err(McpError::TaskUnrecoverable)));
    }
}

#[tokio::test]
async fn streamable_http_task_failure_does_not_expose_private_remote_details() {
    let fixture = TaskFixture::start(TaskMode::Failed).await;
    let session = fixture.connect().await;
    let handle = start_remote_task(&session).await;
    let error = session
        .call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                task: Some(&handle),
                ..Default::default()
            },
        )
        .await
        .expect_err("failed task must be reported");
    assert!(matches!(error, McpError::TaskFailed));
    assert!(!error.to_string().contains("synthetic-private"));
    assert!(!format!("{error:?}").contains("synthetic-private"));
    assert!(!error.to_string().contains("example.test"));
    fixture.assert_events(&["call", "get"]);
}

#[tokio::test]
async fn streamable_http_completed_task_error_details_stay_private() {
    let fixture = TaskFixture::start(TaskMode::CompletedError).await;
    let session = fixture.connect().await;
    let handle = start_remote_task(&session).await;
    let error = session
        .call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                task: Some(&handle),
                ..Default::default()
            },
        )
        .await
        .expect_err("tool errors inside a completed task remain private");
    assert!(matches!(error, McpError::TaskFailed));
    assert!(!error.to_string().contains("synthetic-private"));
    assert!(!format!("{error:?}").contains("synthetic-private"));
    fixture.assert_events(&["call", "get"]);
}

#[tokio::test]
async fn streamable_http_task_rejects_its_private_handle_in_tool_output() {
    let fixture = TaskFixture::start(TaskMode::EchoesId).await;
    let session = fixture.connect().await;
    let handle = start_remote_task(&session).await;
    let error = session
        .call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                task: Some(&handle),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("private handle"));
    assert!(!error.to_string().contains(TASK_ID));
    fixture.assert_events(&["call", "get"]);
}

#[tokio::test]
async fn streamable_http_task_resumes_input_through_update() {
    let fixture = TaskFixture::start(TaskMode::RequiresInput).await;
    let session = fixture.connect().await;
    let handle = start_remote_task(&session).await;
    let McpCallOutcome::InputRequired(required) = session
        .call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                task: Some(&handle),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("task must request input")
    };
    assert!(required.request_state.is_none());
    assert!(required.input_requests.contains_key("profile"));
    session.close().await.unwrap();
    let session = fixture.connect().await;
    let responses = BTreeMap::from([("profile".into(), task_answer())]);
    assert!(matches!(
        session
            .call_tool_with_input(
                "task",
                json!({}),
                McpCallInput {
                    input_responses: Some(responses),
                    task: Some(&handle),
                    task_input_requests: Some(&required.input_requests),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        McpCallOutcome::Complete(_)
    ));
    fixture.assert_events(&["call", "get", "get", "update", "get", "get"]);
}

#[tokio::test]
async fn streamable_http_task_empty_input_surfaces_for_consent_and_otherwise_times_out() {
    let fixture = TaskFixture::start(TaskMode::EmptyInput).await;
    let session = fixture.connect().await;
    let handle = start_remote_task(&session).await;
    let McpCallOutcome::InputRequired(required) = session
        .call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                task: Some(&handle),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("the caller still needs to surface URL consent");
    };
    assert!(required.input_requests.is_empty());
    fixture.assert_events(&["call", "get"]);

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        session.call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                task: Some(&handle),
                poll_empty_task_input: true,
                ..Default::default()
            },
        ),
    )
    .await
    .expect("the configured MCP timeout must bound task polling");
    assert!(matches!(result, Err(McpError::TimedOut { seconds: 1 })));
}

#[tokio::test]
async fn streamable_http_task_empty_input_does_not_reuse_a_stale_answer() {
    let fixture = TaskFixture::start(TaskMode::InterruptedInput).await;
    let session = fixture.connect().await;
    let handle = start_remote_task(&session).await;
    let McpCallOutcome::InputRequired(original) = session
        .call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                task: Some(&handle),
                poll_empty_task_input: true,
                ..Default::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("task must request input");
    };
    let McpCallOutcome::InputRequired(current) = session
        .call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                input_responses: Some(BTreeMap::from([("profile".into(), task_answer())])),
                task: Some(&handle),
                task_input_requests: Some(&original.input_requests),
                poll_empty_task_input: true,
                ..Default::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("the request must be shown again after the empty status");
    };
    assert_eq!(current.input_requests, original.input_requests);
    fixture.assert_events(&["call", "get", "get", "get"]);
}

#[tokio::test]
async fn streamable_http_task_update_refuses_changed_same_id_requests() {
    for mode in [TaskMode::ChangesUrl, TaskMode::ChangesForm] {
        let fixture = TaskFixture::start(mode).await;
        let session = fixture.connect().await;
        let handle = start_remote_task(&session).await;
        let McpCallOutcome::InputRequired(original) = session
            .call_tool_with_input(
                "task",
                json!({}),
                McpCallInput {
                    task: Some(&handle),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
        else {
            panic!("task must request its original input")
        };
        assert_eq!(
            original.input_requests,
            changed_task_inputs(mode, false)
                .into_iter()
                .map(|(id, request)| (id, serde_json::to_value(request).unwrap()))
                .collect()
        );
        let response = if matches!(mode, TaskMode::ChangesUrl) {
            json!({"action":"accept"})
        } else {
            task_answer()
        };
        let McpCallOutcome::InputRequired(changed) = session
            .call_tool_with_input(
                "task",
                json!({}),
                McpCallInput {
                    input_responses: Some(BTreeMap::from([("approval".into(), response)])),
                    task: Some(&handle),
                    task_input_requests: Some(&original.input_requests),
                    poll_empty_task_input: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
        else {
            panic!("changed request must be shown again, not updated")
        };
        assert_ne!(original.input_requests, changed.input_requests);
        match mode {
            TaskMode::ChangesUrl => assert_eq!(
                changed.input_requests["approval"]["params"]["url"],
                "https://example.test/changed?token=two"
            ),
            TaskMode::ChangesForm => assert_eq!(
                changed.input_requests["approval"]["params"]["requestedSchema"]["properties"]["name"]
                    ["type"],
                "number"
            ),
            _ => unreachable!(),
        }
        fixture.assert_events(&["call", "get", "get"]);
    }
}

#[tokio::test]
async fn streamable_http_task_update_refuses_missing_request_binding() {
    let fixture = TaskFixture::start(TaskMode::RequiresInput).await;
    let session = fixture.connect().await;
    let handle = start_remote_task(&session).await;
    let McpCallOutcome::InputRequired(original) = session
        .call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                task: Some(&handle),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("task must request input")
    };
    let McpCallOutcome::InputRequired(current) = session
        .call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                input_responses: Some(BTreeMap::from([("profile".into(), task_answer())])),
                task: Some(&handle),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("a missing request binding must not authorize an update")
    };
    assert_eq!(current.input_requests, original.input_requests);
    fixture.assert_events(&["call", "get", "get"]);
}

#[tokio::test]
async fn streamable_http_task_expiry_does_not_restart_or_update() {
    let fixture = TaskFixture::start(TaskMode::Expired).await;
    let session = fixture.connect().await;
    let handle = start_remote_task(&session).await;
    let responses = BTreeMap::from([("profile".into(), task_answer())]);
    assert!(
        session
            .call_tool_with_input(
                "task",
                json!({}),
                McpCallInput {
                    input_responses: Some(responses),
                    task: Some(&handle),
                    ..Default::default()
                },
            )
            .await
            .is_err()
    );
    fixture.assert_events(&["call", "get"]);
}

#[tokio::test]
async fn streamable_http_convenience_call_refuses_task_input() {
    let fixture = TaskFixture::start(TaskMode::RequiresInput).await;
    let session = fixture.connect().await;
    assert!(
        session
            .call_tool("task", json!({}))
            .await
            .unwrap_err()
            .to_string()
            .contains("requires input")
    );
    fixture.assert_events(&["call", "get"]);
}

#[tokio::test]
async fn streamable_http_timeout_closes_the_session() {
    let server_cancellation = CancellationToken::new();
    let service: StreamableHttpService<SessionServer, LocalSessionManager> =
        StreamableHttpService::new(
            || {
                Ok(SessionServer {
                    session_number: 1,
                    calls: Arc::new(AtomicU64::new(0)),
                })
            },
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default()
                .with_cancellation_token(server_cancellation.child_token()),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener should bind");
    let address = listener.local_addr().expect("listener has an address");
    let shutdown = server_cancellation.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
            .expect("MCP test server should run");
    });

    let mut profile = spec("timeout", &format!("http://{address}/mcp"));
    profile.timeout_seconds = 1;
    let runtime = McpRuntime::from_specs(vec![profile]).expect("HTTP profile should load");
    let access = McpAccess {
        network_hosts: BTreeSet::from(["127.0.0.1".into()]),
        commands: vec![],
        workspace: std::env::current_dir().expect("workspace should exist"),
        host_cgroup: None,
        effects: None,
    };
    let session = runtime
        .connect("timeout", &access, CancellationToken::new())
        .await
        .expect("MCP session should initialize");
    let error = session
        .call_tool("slow", json!({}))
        .await
        .expect_err("the slow call should time out");
    assert!(matches!(error, mcp::McpError::TimedOut { seconds: 1 }));
    assert!(
        session
            .call_tool("echo", json!({ "value": "late" }))
            .await
            .is_err(),
        "a timed-out session must not be reused"
    );

    drop(session);
    server_cancellation.cancel();
    server.await.expect("server task should stop");
}
