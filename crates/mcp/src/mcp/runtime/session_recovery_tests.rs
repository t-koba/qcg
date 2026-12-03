use super::*;
use axum::response::IntoResponse;
use axum::{Json, Router, routing::post};
use http::{HeaderMap, StatusCode};
use rmcp::model::{CreateTaskResult, Task, TaskStatus};
use rmcp::transport::auth::StoredCredentials;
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
    const TASK_ID: &str = "synthetic-private-task-id";
    const REPLY_BODY: &str = "synthetic-private-response-body";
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
                    "tools/call" if session == Some(2) => {
                        return StatusCode::NOT_FOUND.into_response();
                    }
                    "tools/call" if request["params"]["name"] == "start_task" => {
                        json!(CreateTaskResult::new(
                            Task::new(
                                TASK_ID,
                                TaskStatus::Working,
                                "2025-11-25T10:30:00Z",
                                "2025-11-25T10:30:00Z",
                            )
                            .with_poll_interval_ms(50)
                        ))
                    }
                    "tools/call" => json!({"content": []}),
                    "tasks/get" | "tasks/cancel" => {
                        assert_eq!(request["params"]["taskId"], TASK_ID);
                        return (StatusCode::NOT_FOUND, format!("{REPLY_BODY}: {TASK_ID}"))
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
    if auth == McpAuth::Oauth {
        // Seed an in-memory token so the real OAuth POST path runs without provider I/O.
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
        let mut manager = AuthorizationManager::new(&uri).await.unwrap();
        manager.set_credential_store(store);
        runtime.inner.authorized_clients.lock().await.insert(
            profile.id().into(),
            AuthClient::new(mcp_http_client(profile).unwrap(), manager),
        );
    }
    let session = runtime
        .connect_http(profile.clone(), CancellationToken::new(), None)
        .await
        .unwrap();
    assert!(session.list_tools().await.unwrap().is_empty());
    assert_eq!(
        session.call_tool("ordinary", json!({})).await.unwrap()["content"],
        json!([])
    );
    let super::super::error::McpCallOutcome::TaskStarted(handle) = session
        .call_tool_with_input("start_task", json!({}), None, None, None, None)
        .await
        .unwrap()
    else {
        panic!("expected task handle")
    };
    let error = session
        .call_tool_with_input("start_task", json!({}), None, None, Some(&handle), None)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        !error.contains(REPLY_BODY) && !error.contains(TASK_ID),
        "{error}"
    );
    let mut expected = vec![
        ("initialize", None),
        ("tools/list", Some(1)),
        ("initialize", None),
        ("tools/list", Some(2)),
        ("tools/call", Some(2)),
        ("initialize", None),
        ("tools/call", Some(3)),
        ("tools/call", Some(3)),
        ("tasks/get", Some(3)),
    ];
    if auth == McpAuth::Oauth {
        assert!(error.contains("request not retried"), "{error}");
        // Await the same cancel POST used by best-effort cleanup, for an exact wire trace.
        session.cancel_paused_task(&handle).await;
        expected.push(("tasks/cancel", Some(3)));
    } else {
        assert!(error.contains("Session expired"), "{error}");
        expected.extend([("initialize", None), ("tasks/get", Some(4))]);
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
