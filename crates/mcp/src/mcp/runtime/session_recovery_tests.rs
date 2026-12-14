use super::super::error::McpCallOutcome;
use super::super::oauth_transport::OAuthTransportClient;
use super::*;
use crate::McpCallInput;
use axum::response::IntoResponse;
use axum::{
    Json, Router,
    routing::{get, post},
};
use http::{HeaderMap, StatusCode};
use rmcp::model::{
    ClientJsonRpcMessage, CreateTaskResult, DetailedTask, GetTaskParams, GetTaskRequest,
    GetTaskResult, InputRequest, RequestId, Task, TaskPayload, TaskStatus,
};
use rmcp::transport::auth::StoredCredentials;
use rmcp::transport::streamable_http_client::{StreamableHttpClient, StreamableHttpError};
use serde_json::{Value, json};

#[tokio::test]
async fn oauth_recovers_expired_tool_posts_but_does_not_replay_task_posts() {
    check_session_recovery(McpAuth::Oauth).await;
}

#[tokio::test]
async fn stable_scope_still_recovers_expired_task_posts() {
    check_session_recovery(McpAuth::None).await;
}

async fn check_session_recovery(auth: McpAuth) {
    const REPLY_BODY: &str = "synthetic-private-response-body";
    let oauth = auth == McpAuth::Oauth;
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let app = Router::new().route(
        "/mcp",
        post({
            let events = events.clone();
            move |headers: HeaderMap, Json(request): Json<Value>| async move {
                let method = request["method"].as_str().unwrap();
                if method == "notifications/initialized" {
                    return StatusCode::ACCEPTED.into_response();
                }
                let session = headers
                    .get("mcp-session-id")
                    .map(|value| value.to_str().unwrap().parse::<usize>().unwrap());
                let mut events = events.lock().unwrap();
                events.push((method.to_owned(), session));
                let mut new_session = None;
                let result = match method {
                    "initialize" => {
                        assert_eq!(session, None);
                        new_session =
                            Some(events.iter().filter(|(m, _)| m == "initialize").count());
                        json!({
                            "protocolVersion": request["params"]["protocolVersion"],
                            "capabilities": {"extensions": {(TASKS_EXTENSION_ID): {}}},
                            "serverInfo": {"name": "session-expiry-test", "version": "1"}
                        })
                    }
                    "tools/list" if session == Some(1) => {
                        return StatusCode::NOT_FOUND.into_response();
                    }
                    "tools/list" => json!({"tools": []}),
                    "tools/call"
                        if session == Some(2) && request["params"]["name"] == "ordinary" =>
                    {
                        return StatusCode::NOT_FOUND.into_response();
                    }
                    "tools/call" if request["params"]["name"] == "start_task" => {
                        let retry = request["params"]["arguments"]["retry"] == true;
                        if oauth && session == Some(3) && retry {
                            return StatusCode::NOT_FOUND.into_response();
                        }
                        json!(CreateTaskResult::new(
                            Task::new(
                                task_id(session, if retry { "retry" } else { "fresh" }),
                                TaskStatus::Working,
                                "2025-11-25T10:30:00Z",
                                "2025-11-25T10:30:00Z",
                            )
                            .with_poll_interval_ms(50)
                        ))
                    }
                    "tools/call" => json!({"content": []}),
                    "tasks/get" => {
                        let expected_task = if oauth {
                            task_id(Some(4), "retry")
                        } else {
                            task_id(Some(3), "fresh")
                        };
                        assert_eq!(request["params"]["taskId"], expected_task);
                        let id = request["params"]["taskId"].as_str().unwrap();
                        return (StatusCode::NOT_FOUND, format!("{REPLY_BODY}: {id}"))
                            .into_response();
                    }
                    _ => panic!("unexpected method: {method}"),
                };
                let mut response =
                    Json(json!({"jsonrpc": "2.0", "id": request["id"], "result": result}))
                        .into_response();
                if let Some(new_session) = new_session {
                    response
                        .headers_mut()
                        .insert("mcp-session-id", new_session.into());
                }
                response
            }
        })
        .delete(|| async { StatusCode::NO_CONTENT }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut spec: McpServerSpec = toml::from_str(&format!(
        r#"
        id = "expiry-test"
        url = "{uri}"
        allowed_hosts = ["127.0.0.1"]
        lifecycle = "initialize"
        timeout_seconds = 3
        "#
    ))
    .unwrap();
    spec.auth = auth;
    let runtime = McpRuntime::from_specs(vec![spec]).unwrap();
    let profile = runtime.resolve("expiry-test").unwrap();
    if oauth {
        runtime.inner.authorized_clients.lock().await.insert(
            profile.id().into(),
            test_auth_client(&uri, mcp_http_client(profile).unwrap()).await,
        );
    }
    let session = runtime
        .connect_http(profile.clone(), CancellationToken::new(), None)
        .await
        .unwrap();
    let old_handle = if oauth {
        Some(start_task(&session).await)
    } else {
        None
    };
    assert!(session.list_tools().await.unwrap().is_empty());
    if let Some(old_handle) = old_handle.as_ref() {
        assert!(matches!(
            resume_task(&session, old_handle).await,
            Err(McpError::TaskUnrecoverable)
        ));
        // A stale handle must also not be sent by cleanup.
        let _ = session.cancel_paused_task(old_handle).await;
    }
    let mut expected = vec![("initialize", None)];
    if oauth {
        expected.push(("tools/call", Some(1)));
    }
    expected.extend([
        ("tools/list", Some(1)),
        ("initialize", None),
        ("tools/list", Some(2)),
    ]);

    assert_eq!(
        session.call_tool("ordinary", json!({})).await.unwrap()["content"],
        json!([])
    );
    expected.extend([
        ("tools/call", Some(2)),
        ("initialize", None),
        ("tools/call", Some(3)),
    ]);
    if oauth {
        // A fresh task can be created on the session recovered from an ordinary
        // call, without reopening it again.
        let fresh = start_task(&session).await;
        assert_eq!(fresh.task_id(), task_id(Some(3), "fresh"));
        // A task-producing tools/call already in flight when that session
        // expires is replayed once on its replacement.
        let handle = start_task_with_args(&session, json!({"retry":true})).await;
        assert_eq!(handle.task_id(), task_id(Some(4), "retry"));
        let error = resume_task(&session, &handle).await.unwrap_err();
        assert!(error.to_string().contains("request not retried"));
        assert_private_error(&error, REPLY_BODY);
        // A task-method 404 also invalidates handles, without replacing the session.
        assert!(matches!(
            resume_task(&session, &handle).await,
            Err(McpError::TaskUnrecoverable)
        ));
        expected.extend([
            ("tools/call", Some(3)),
            ("tools/call", Some(3)),
            ("initialize", None),
            ("tools/call", Some(4)),
            ("tasks/get", Some(4)),
        ]);
    } else {
        let handle = start_task(&session).await;
        let error = resume_task(&session, &handle).await.unwrap_err();
        assert!(error.to_string().contains("Session expired"));
        assert_private_error(&error, REPLY_BODY);
        expected.extend([
            ("tools/call", Some(3)),
            ("tasks/get", Some(3)),
            ("initialize", None),
            ("tasks/get", Some(4)),
        ]);
    }
    session.close().await.unwrap();
    let actual = events.lock().unwrap();
    assert_eq!(
        actual
            .iter()
            .map(|(method, id)| (method.as_str(), *id))
            .collect::<Vec<_>>(),
        expected
    );
    server.abort();
}

#[tokio::test]
async fn oauth_update_and_cancel_404s_are_not_retried() {
    const REPLY_BODY: &str = "synthetic-private-task-method-404";
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let app = Router::new().route(
        "/mcp",
        post({
            let events = events.clone();
            move |headers: HeaderMap, Json(request): Json<Value>| {
                let events = events.clone();
                async move {
                    let method = request["method"].as_str().unwrap().to_owned();
                    if method == "notifications/initialized" {
                        return StatusCode::ACCEPTED.into_response();
                    }
                    let session = headers
                        .get("mcp-session-id")
                        .map(|value| value.to_str().unwrap().parse::<usize>().unwrap());
                    events.lock().unwrap().push((method.clone(), session));
                    let mut new_session = None;
                    let result = match method.as_str() {
                        "initialize" => {
                            assert_eq!(session, None);
                            new_session = Some(
                                events
                                    .lock()
                                    .unwrap()
                                    .iter()
                                    .filter(|(event, _)| event == "initialize")
                                    .count(),
                            );
                            json!({
                                "protocolVersion": request["params"]["protocolVersion"],
                                "capabilities": {"extensions": {(TASKS_EXTENSION_ID): {}}},
                                "serverInfo": {"name": "task-method-404-test", "version": "1"}
                            })
                        }
                        "tools/list" => json!({"tools": []}),
                        "tools/call" => {
                            let task_id = format!("synthetic-private-task-{}", session.unwrap());
                            json!(CreateTaskResult::new(
                                Task::new(
                                    task_id,
                                    TaskStatus::Working,
                                    "2025-11-25T10:30:00Z",
                                    "2025-11-25T10:30:00Z",
                                )
                                .with_poll_interval_ms(50)
                            ))
                        }
                        "tasks/get" => {
                            assert_eq!(session, Some(1));
                            assert_eq!(request["params"]["taskId"], "synthetic-private-task-1");
                            let input_requests: BTreeMap<String, InputRequest> =
                                serde_json::from_value(json!({
                                    "approval": {
                                        "method": "elicitation/create",
                                        "params": {
                                            "mode": "form",
                                            "message": "Approve the task?",
                                            "requestedSchema": {
                                                "type": "object",
                                                "properties": {"approved": {"type": "boolean"}},
                                                "required": ["approved"]
                                            }
                                        }
                                    }
                                }))
                                .unwrap();
                            let payload = TaskPayload::InputRequired { input_requests };
                            let task = Task::new(
                                "synthetic-private-task-1",
                                payload.status(),
                                "2025-11-25T10:30:00Z",
                                "2025-11-25T10:30:00Z",
                            )
                            .with_poll_interval_ms(50);
                            json!(GetTaskResult::new(DetailedTask::new(task, payload)))
                        }
                        "tasks/update" | "tasks/cancel" => {
                            let expected_method = if session == Some(1) {
                                "tasks/update"
                            } else {
                                "tasks/cancel"
                            };
                            assert_eq!(method, expected_method);
                            let task_id = format!("synthetic-private-task-{}", session.unwrap());
                            assert_eq!(request["params"]["taskId"], task_id);
                            if method == "tasks/update" {
                                assert_eq!(
                                    request["params"]["inputResponses"],
                                    json!({"approval":{"action":"accept","content":{"approved":true}}})
                                );
                            }
                            return (
                                StatusCode::NOT_FOUND,
                                format!("{REPLY_BODY}: {task_id}"),
                            )
                                .into_response();
                        }
                        other => panic!("unexpected method: {other}"),
                    };
                    let mut response = Json(json!({
                        "jsonrpc": "2.0",
                        "id": request["id"],
                        "result": result
                    }))
                    .into_response();
                    if let Some(session_id) = new_session {
                        response
                            .headers_mut()
                            .insert("mcp-session-id", session_id.into());
                    }
                    response
                }
            }
        })
        .delete(|| async { StatusCode::NO_CONTENT }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut spec: McpServerSpec = toml::from_str(&format!(
        r#"
        id = "task-method-404"
        url = "{uri}"
        allowed_hosts = ["127.0.0.1"]
        lifecycle = "initialize"
        timeout_seconds = 3
        "#
    ))
    .unwrap();
    spec.auth = McpAuth::Oauth;
    let runtime = McpRuntime::from_specs(vec![spec]).unwrap();
    let profile = runtime.resolve("task-method-404").unwrap();
    runtime.inner.authorized_clients.lock().await.insert(
        profile.id().into(),
        test_auth_client(&uri, mcp_http_client(profile).unwrap()).await,
    );

    let update_session = runtime
        .connect_http(profile.clone(), CancellationToken::new(), None)
        .await
        .unwrap();
    assert!(update_session.list_tools().await.unwrap().is_empty());
    let handle = start_task(&update_session).await;
    let McpCallOutcome::InputRequired(required) =
        resume_task(&update_session, &handle).await.unwrap()
    else {
        panic!("expected task input request");
    };
    let responses = BTreeMap::from([(
        "approval".to_owned(),
        json!({"action":"accept", "content":{"approved":true}}),
    )]);
    let error = update_session
        .call_tool_with_input(
            "start_task",
            json!({}),
            McpCallInput {
                input_responses: Some(responses.clone()),
                task: Some(&handle),
                task_input_requests: Some(&required.input_requests),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("request not retried"));
    assert_private_error(&error, REPLY_BODY);
    assert!(matches!(
        resume_task(&update_session, &handle).await,
        Err(McpError::TaskUnrecoverable)
    ));
    update_session.close().await.unwrap();

    let cancel_session = runtime
        .connect_http(profile.clone(), CancellationToken::new(), None)
        .await
        .unwrap();
    assert!(cancel_session.list_tools().await.unwrap().is_empty());
    let handle = start_task(&cancel_session).await;
    let _ = cancel_session.cancel_paused_task(&handle).await;
    // The first 404 invalidates the session pin before another cancel can
    // reach the receiver.
    let _ = cancel_session.cancel_paused_task(&handle).await;
    cancel_session.close().await.unwrap();

    assert_eq!(
        *events.lock().unwrap(),
        [
            ("initialize".to_owned(), None),
            ("tools/list".to_owned(), Some(1)),
            ("tools/call".to_owned(), Some(1)),
            ("tasks/get".to_owned(), Some(1)),
            ("tasks/get".to_owned(), Some(1)),
            ("tasks/update".to_owned(), Some(1)),
            ("initialize".to_owned(), None),
            ("tools/list".to_owned(), Some(2)),
            ("tools/call".to_owned(), Some(2)),
            ("tasks/cancel".to_owned(), Some(2)),
        ]
    );
    server.abort();
}

#[tokio::test]
async fn oauth_task_pin_survives_get_404_but_is_rechecked_after_auth() {
    let posts = Arc::new(AtomicUsize::new(0));
    let app = Router::new().route(
        "/mcp",
        get(|| async { StatusCode::NOT_FOUND }).post({
            let posts = posts.clone();
            move || async move {
                posts.fetch_add(1, Ordering::Relaxed);
                StatusCode::ACCEPTED
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri: Arc<str> = format!("http://{}/mcp", listener.local_addr().unwrap()).into();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let origin = TaskSessionOrigin::default();
    let client = OAuthTransportClient {
        auth: test_auth_client(&uri, BoundedHttpClient::new(3, 4096, false).unwrap()).await,
        origin: origin.clone(),
    };
    let handle = McpTaskHandle::new(task_id(Some(1), "get"), 50).bind_recipient(
        None,
        &origin,
        origin.generation(),
    );
    let session_id = Some(Arc::from("1"));
    assert!(matches!(
        client
            .get_stream(uri.clone(), session_id.clone(), None, None, HashMap::new())
            .await,
        Err(StreamableHttpError::SessionExpired)
    ));
    assert!(handle.matches_recipient(None, &origin));

    let mut request = GetTaskRequest::new(GetTaskParams::new(handle.task_id().to_owned()));
    request
        .extensions
        .insert(handle.session_pin().unwrap().clone());
    let auth_pending = client.auth.auth_manager.lock().await;
    let post = client.post_message(
        uri,
        ClientJsonRpcMessage::request(request.into(), RequestId::Number(1)),
        session_id,
        None,
        HashMap::new(),
    );
    tokio::pin!(post);
    // The early check passes, but AuthClient is blocked waiting for its token lock.
    assert!(futures_util::poll!(&mut post).is_pending());
    origin.advance();
    drop(auth_pending);
    assert!(matches!(
        post.await,
        Err(StreamableHttpError::UnexpectedServerResponse(reason))
            if reason == "MCP task session binding is no longer current"
    ));
    assert_eq!(posts.load(Ordering::Relaxed), 0);
    server.abort();
}

async fn test_auth_client(uri: &str, http: BoundedHttpClient) -> AuthClient<BoundedHttpClient> {
    // Seed an in-memory token so the real OAuth path runs without provider I/O.
    let store = InMemoryCredentialStore::new();
    store
        .save(StoredCredentials::new(
            "test-client".into(),
            Some(
                serde_json::from_value(
                    json!({"access_token": "synthetic-test-token", "token_type": "Bearer"}),
                )
                .unwrap(),
            ),
            vec![],
            None,
        ))
        .await
        .unwrap();
    let mut manager = AuthorizationManager::new(uri).await.unwrap();
    manager.set_credential_store(store);
    AuthClient::new(http, manager)
}

fn task_id(session: Option<usize>, call: &str) -> String {
    format!("synthetic-private-task-id-{}-{call}", session.unwrap())
}

fn assert_private_error(error: &McpError, reply_body: &str) {
    for rendered in [error.to_string(), format!("{error:?}")] {
        assert!(!rendered.contains(reply_body) && !rendered.contains("synthetic-private-task-id"));
    }
}

async fn start_task(session: &McpSession) -> McpTaskHandle {
    start_task_with_args(session, json!({})).await
}

async fn start_task_with_args(session: &McpSession, arguments: Value) -> McpTaskHandle {
    let McpCallOutcome::TaskStarted(handle) = session
        .call_tool_with_input("start_task", arguments, McpCallInput::default())
        .await
        .unwrap()
    else {
        panic!("expected task handle")
    };
    handle
}

async fn resume_task(
    session: &McpSession,
    handle: &McpTaskHandle,
) -> Result<McpCallOutcome, McpError> {
    session
        .call_tool_with_input(
            "start_task",
            json!({}),
            McpCallInput {
                task: Some(handle),
                ..Default::default()
            },
        )
        .await
}

/// Fake OAuth issuer plus an MCP server that always answers 401 with a
/// provider challenge. The token endpoint verdict is scripted per test so the
/// session-open path runs end to end without provider I/O.
struct OAuthSessionOpenFixture {
    _server: tokio::task::JoinHandle<()>,
    runtime: McpRuntime,
    access: McpAccess,
    store: ProfileCredentialStore,
    issuer: String,
    token_posts: Arc<std::sync::atomic::AtomicU64>,
    mcp_posts: Arc<std::sync::atomic::AtomicU64>,
}

async fn oauth_session_open_fixture(
    token_status: StatusCode,
    token_body: Value,
    expired_credentials: bool,
) -> OAuthSessionOpenFixture {
    use std::sync::atomic::Ordering;
    use std::time::{SystemTime, UNIX_EPOCH};

    let token_posts = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mcp_posts = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let resource = format!("{base}/mcp");
    let issuer = format!("{base}/issuer");
    let app = Router::new()
        .route(
            "/mcp",
            post({
                let mcp_posts = mcp_posts.clone();
                let base = base.clone();
                move |_headers: HeaderMap, Json(request): Json<Value>| {
                    let mcp_posts = mcp_posts.clone();
                    let base = base.clone();
                    async move {
                        mcp_posts.fetch_add(1, Ordering::SeqCst);
                        if request["method"] == "notifications/initialized" {
                            return StatusCode::ACCEPTED.into_response();
                        }
                        // A revoked, expired or missing token all end here:
                        // the 401 challenge drives rmcp's reactive path.
                        (
                            StatusCode::UNAUTHORIZED,
                            [(
                                "www-authenticate",
                                format!(
                                    "Bearer resource_metadata=\"{base}/.well-known/oauth-protected-resource/mcp\", error=\"invalid_token\", error_description=\"private-provider-challenge https://auth.example.test/private?secret=challenge-canary\""
                                ),
                            )],
                            "private-challenge-body-canary",
                        )
                            .into_response()
                    }
                }
            }),
        )
        .route(
            "/.well-known/oauth-protected-resource/mcp",
            get({
                let resource = resource.clone();
                let issuer = issuer.clone();
                move || async move {
                    Json(json!({
                        "resource": resource,
                        "authorization_servers": [issuer]
                    }))
                }
            }),
        )
        .route(
            "/.well-known/oauth-authorization-server/issuer",
            get({
                let issuer = issuer.clone();
                move || async move {
                    Json(json!({
                        "issuer": issuer,
                        "authorization_endpoint": format!("{issuer}/authorize"),
                        "token_endpoint": format!("{issuer}/token")
                    }))
                }
            }),
        )
        .route(
            "/issuer/token",
            post({
                let token_posts = token_posts.clone();
                move || {
                    let token_posts = token_posts.clone();
                    async move {
                        token_posts.fetch_add(1, Ordering::SeqCst);
                        (token_status, Json(token_body)).into_response()
                    }
                }
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let spec: McpServerSpec = toml::from_str(&format!(
        r#"
            id = "oauth-session-open"
            url = "{resource}"
            allowed_hosts = ["127.0.0.1"]
            auth = "oauth"
            oauth_store = "memory"
            timeout_seconds = 5
        "#
    ))
    .unwrap();
    let runtime = McpRuntime::from_specs(vec![spec]).unwrap();
    let profile = runtime.resolve("oauth-session-open").unwrap().clone();
    let store = runtime.store(&profile).unwrap();
    let received_at = if expired_credentials {
        0
    } else {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    };
    let token_response: rmcp::transport::auth::OAuthTokenResponse = serde_json::from_value(json!({
        "access_token": "private-seeded-access-token",
        "token_type": "Bearer",
        "expires_in": 3600,
        "refresh_token": "private-seeded-refresh-token"
    }))
    .unwrap();
    store
        .save(
            StoredCredentials::new(
                "registered-client".into(),
                Some(token_response),
                vec![],
                Some(received_at),
            )
            .with_issuer(Some(issuer.clone())),
        )
        .await
        .unwrap();
    let access = McpAccess {
        network_hosts: ["127.0.0.1".to_string()].into(),
        commands: Vec::new(),
        workspace: std::env::temp_dir(),
        host_cgroup: None,
        effects: None,
    };
    OAuthSessionOpenFixture {
        _server: server,
        runtime,
        access,
        store,
        issuer,
        token_posts,
        mcp_posts,
    }
}

fn assert_no_provider_disclosure(error: &McpError) {
    for rendered in [error.to_string(), format!("{error:?}")] {
        assert!(!rendered.contains("private-"), "{rendered}");
        assert!(!rendered.contains("canary"), "{rendered}");
        assert!(!rendered.contains("auth.example.test"), "{rendered}");
        assert!(!rendered.contains("127.0.0.1"), "{rendered}");
        assert!(!rendered.contains("invalid_grant"), "{rendered}");
        assert!(!rendered.contains("WWW-Authenticate"), "{rendered}");
        assert!(!rendered.contains("www-authenticate"), "{rendered}");
    }
}

#[tokio::test]
async fn oauth_invalid_grant_surfaces_static_reconnect_guidance() {
    // The library cannot suppress arbitrary downstream subscribers: rmcp itself
    // logs the `invalid_grant` body at `rmcp::transport::auth` WARN
    // ("Token refresh not possible, re-authorization required") and the
    // `WWW-Authenticate` challenge at `rmcp::transport::worker` ERROR
    // ("worker quit with fatal ... AuthRequired(...)"). Log secrecy for the
    // supported product is enforced by the CLI's forced `off` filter for
    // exactly those targets (see `cli::setup`); this test asserts only the
    // returned public error and credential retention.
    //
    // rmcp only establishes authorization-required here (missing/expired
    // credentials, rejected refresh collapsed by `try_refresh_or_reauth`,
    // and the reactive 401 challenge), so the typed outcome must keep safe
    // reconnect guidance without claiming a confirmed revocation, and the
    // server id must stay the operator-configured id.
    use std::sync::atomic::Ordering;

    let fixture = oauth_session_open_fixture(
        StatusCode::BAD_REQUEST,
        json!({
            "error": "invalid_grant",
            "error_description": "private-provider-text https://auth.example.test/token?secret=token-canary"
        }),
        false,
    )
    .await;
    // A locally fresh token the server rejects exercises the reactive HTTP
    // 401 challenge path plus the silent `invalid_grant` refresh.
    let error = match tokio::time::timeout(
        std::time::Duration::from_secs(10),
        fixture.runtime.connect(
            "oauth-session-open",
            &fixture.access,
            CancellationToken::new(),
        ),
    )
    .await
    .expect("session open must finish before the watchdog")
    {
        Ok(_) => panic!("invalid_grant must fail the session open"),
        Err(error) => error,
    };
    assert!(fixture.token_posts.load(Ordering::SeqCst) >= 1);
    assert!(fixture.mcp_posts.load(Ordering::SeqCst) >= 1);
    assert!(
        matches!(
            error,
            McpError::AuthorizationRequired { ref server }
            if server == "oauth-session-open"
        ),
        "{error:?}"
    );
    let message = error.to_string();
    assert_eq!(
        message,
        "MCP server `oauth-session-open` requires OAuth authorization; connect it from the web UI",
        "{error:?}"
    );
    assert!(!message.to_lowercase().contains("revok"), "{message}");
    assert_no_provider_disclosure(&error);
    // The rejection must not consume or clear the stored credentials: the
    // reconnect flow reuses the same store, and the issuer binding is intact.
    let stored = fixture
        .store
        .load()
        .await
        .expect("stored credentials must stay readable")
        .expect("stored credentials must survive invalid_grant");
    assert_eq!(stored.client_id, "registered-client");
    assert_eq!(stored.issuer.as_deref(), Some(fixture.issuer.as_str()));
    let response = stored.token_response.expect("token must be retained");
    assert_eq!(
        serde_json::to_value(&response).unwrap()["refresh_token"],
        json!("private-seeded-refresh-token")
    );
}

#[tokio::test]
async fn oauth_expired_refresh_rejection_surfaces_authorization_required() {
    // An actually expired local token whose refresh is rejected with
    // `invalid_grant` exercises the credential-layer collapsed path
    // (`get_access_token` -> `try_refresh_or_reauth` -> `AuthorizationRequired`)
    // before any MCP request, so no tool dispatch happens.
    use std::sync::atomic::Ordering;

    let fixture = oauth_session_open_fixture(
        StatusCode::BAD_REQUEST,
        json!({
            "error": "invalid_grant",
            "error_description": "private-provider-text https://auth.example.test/token?secret=expired-canary"
        }),
        true,
    )
    .await;
    let error = match tokio::time::timeout(
        std::time::Duration::from_secs(10),
        fixture.runtime.connect(
            "oauth-session-open",
            &fixture.access,
            CancellationToken::new(),
        ),
    )
    .await
    .expect("session open must finish before the watchdog")
    {
        Ok(_) => panic!("expired invalid_grant must fail the session open"),
        Err(error) => error,
    };
    assert!(fixture.token_posts.load(Ordering::SeqCst) >= 1);
    assert_eq!(
        fixture.mcp_posts.load(Ordering::SeqCst),
        0,
        "expired credentials must fail before any MCP request"
    );
    assert!(
        matches!(
            error,
            McpError::AuthorizationRequired { ref server }
            if server == "oauth-session-open"
        ),
        "{error:?}"
    );
    let message = error.to_string();
    assert_eq!(
        message,
        "MCP server `oauth-session-open` requires OAuth authorization; connect it from the web UI",
        "{error:?}"
    );
    assert!(!message.to_lowercase().contains("revok"), "{message}");
    assert_no_provider_disclosure(&error);
    let stored = fixture
        .store
        .load()
        .await
        .expect("stored credentials must stay readable")
        .expect("stored credentials must survive an expired rejection");
    assert_eq!(stored.client_id, "registered-client");
    assert_eq!(stored.issuer.as_deref(), Some(fixture.issuer.as_str()));
    assert_eq!(
        serde_json::to_value(stored.token_response.expect("token must be retained")).unwrap()["refresh_token"],
        json!("private-seeded-refresh-token")
    );
}

#[tokio::test]
async fn oauth_transient_refresh_failure_stays_generic() {
    use std::sync::atomic::Ordering;

    let fixture = oauth_session_open_fixture(
        StatusCode::INTERNAL_SERVER_ERROR,
        json!({
            "error": "server_error",
            "error_description": "private-provider-text transient-canary"
        }),
        true,
    )
    .await;
    // An expired token with an unreachable token endpoint is transient: it
    // must stay a distinct generic error, never reconnect guidance.
    let error = match tokio::time::timeout(
        std::time::Duration::from_secs(10),
        fixture.runtime.connect(
            "oauth-session-open",
            &fixture.access,
            CancellationToken::new(),
        ),
    )
    .await
    .expect("session open must finish before the watchdog")
    {
        Ok(_) => panic!("a failing token endpoint must fail the session open"),
        Err(error) => error,
    };
    assert!(fixture.token_posts.load(Ordering::SeqCst) >= 1);
    assert_eq!(fixture.mcp_posts.load(Ordering::SeqCst), 0);
    assert_eq!(
        error.to_string(),
        "MCP authorization failed: authorization protocol operation failed",
        "{error:?}"
    );
    assert_no_provider_disclosure(&error);
    let stored = fixture
        .store
        .load()
        .await
        .expect("stored credentials must stay readable")
        .expect("stored credentials must survive a transient failure");
    assert_eq!(
        serde_json::to_value(stored.token_response.expect("token must be retained")).unwrap()["refresh_token"],
        json!("private-seeded-refresh-token")
    );
}
