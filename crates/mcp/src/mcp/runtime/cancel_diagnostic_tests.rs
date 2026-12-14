//! Best-effort paused-task cancel diagnostics: each genuine failure warns
//! once with the sanitized server identity, and Ok paths stay silent.
//!
//! The private task handle must never reach the logs; every cancel test
//! asserts its absence from the captured diagnostics.
use super::super::access::McpAccess;
use super::super::error::{McpTaskHandle, TaskSessionOrigin};
use super::super::profile::CredentialGuard;
use super::super::spec::McpServerSpec;
use super::McpRuntime;
use axum::response::IntoResponse;
use axum::{Json, Router, routing::post};
use http::StatusCode;
use rmcp::model::TASKS_EXTENSION_ID;
use serde_json::{Value, json};

const CONNECT_FAILED: &str = "mcp_cancel_paused_task_connect_failed";
const CANCEL_FAILED: &str = "mcp_cancel_paused_task_cancel_failed";
const CLOSE_FAILED: &str = "mcp_cancel_paused_task_close_failed";
const TIMED_OUT: &str = "mcp_cancel_paused_task_timed_out";
const ALL_CODES: [&str; 4] = [CONNECT_FAILED, CANCEL_FAILED, CLOSE_FAILED, TIMED_OUT];

/// Private handle content that must never appear in any diagnostic.
const TASK_CANARY: &str = "private-task-canary-id";
const CREDENTIAL_CANARY: &str = "private-bearer-canary";

fn test_access() -> McpAccess {
    McpAccess {
        network_hosts: ["127.0.0.1".to_string()].into(),
        commands: Vec::new(),
        workspace: std::env::temp_dir(),
        host_cgroup: None,
        effects: None,
    }
}

/// A handle bound to `runtime`'s recipient scope for `server_id`, so the
/// cancel attempt reaches the server instead of failing as unrecoverable.
fn scoped_handle(runtime: &McpRuntime, server_id: &str) -> McpTaskHandle {
    let profile = runtime.resolve(server_id).unwrap().clone();
    let scope = profile.task_recipient_scope(&CredentialGuard::None);
    assert!(scope.is_some(), "stable HTTP profile must bind a recipient");
    McpTaskHandle::new(TASK_CANARY.into(), 50).bind_recipient(
        scope,
        &TaskSessionOrigin::default(),
        0,
    )
}

struct CancelFixture {
    server: tokio::task::JoinHandle<()>,
    runtime: McpRuntime,
    server_id: String,
}

impl Drop for CancelFixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// Minimal stateless Streamable HTTP MCP server. `initialize` advertises the
/// tasks extension; `tasks/cancel` and session close (DELETE) answer with the
/// given statuses. A hanging initialize exercises the cancel timeout when
/// `hang_initialize` is set.
async fn cancel_fixture(
    server_id: &str,
    cancel_status: StatusCode,
    delete_status: StatusCode,
    hang_initialize: bool,
    timeout_seconds: u64,
) -> CancelFixture {
    let app = Router::new()
        .route(
            "/mcp",
            post(move |Json(request): Json<Value>| async move {
                let method = request["method"].as_str().unwrap_or("");
                if method == "notifications/initialized" {
                    return StatusCode::ACCEPTED.into_response();
                }
                if method == "initialize" {
                    if hang_initialize {
                        tokio::time::sleep(std::time::Duration::from_secs(20)).await;
                    }
                    let mut response = Json(json!({
                        "jsonrpc": "2.0",
                        "id": request["id"],
                        "result": {
                            "protocolVersion": request["params"]["protocolVersion"],
                            "capabilities": {"extensions": {(TASKS_EXTENSION_ID): {}}},
                            "serverInfo": {"name": "cancel-canary", "version": "1"}
                        }
                    }))
                    .into_response();
                    response
                        .headers_mut()
                        .insert("mcp-session-id", axum::http::HeaderValue::from_static("1"));
                    return response;
                }
                if method == "tasks/cancel" {
                    if cancel_status != StatusCode::OK {
                        return (cancel_status, "cancel-canary-failure").into_response();
                    }
                    return Json(json!({
                        "jsonrpc": "2.0",
                        "id": request["id"],
                        "result": {"resultType": "complete"}
                    }))
                    .into_response();
                }
                panic!("unexpected method: {method}");
            }),
        )
        .route(
            "/mcp",
            axum::routing::delete(move || async move { delete_status.into_response() }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let spec: McpServerSpec = toml::from_str(&format!(
        r#"
        id = "{server_id}"
        url = "{uri}"
        allowed_hosts = ["127.0.0.1"]
        lifecycle = "initialize"
        timeout_seconds = {timeout_seconds}
        "#
    ))
    .unwrap();
    let runtime = McpRuntime::from_specs(vec![spec]).unwrap();
    CancelFixture {
        server,
        runtime,
        server_id: server_id.into(),
    }
}

/// A configured HTTP profile whose ephemeral loopback port has no listener.
async fn refused_connection_fixture(server_id: &str) -> CancelFixture {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let url = format!("http://{address}/mcp");
    let spec: McpServerSpec = toml::from_str(&format!(
        r#"
        id = "{server_id}"
        url = "{url}"
        allowed_hosts = ["127.0.0.1"]
        lifecycle = "initialize"
        timeout_seconds = 5
        "#
    ))
    .unwrap();
    CancelFixture {
        server: tokio::spawn(std::future::pending()),
        runtime: McpRuntime::from_specs(vec![spec]).unwrap(),
        server_id: server_id.into(),
    }
}

/// Raw TCP fixture: answers `initialize` and the initialized notification,
/// then closes the connection on `tasks/cancel` so the send fails at transport.
async fn reset_on_cancel_fixture(server_id: &str) -> CancelFixture {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move { serve_reset_on_cancel(stream).await });
        }
    });
    let spec: McpServerSpec = toml::from_str(&format!(
        r#"
        id = "{server_id}"
        url = "{uri}"
        allowed_hosts = ["127.0.0.1"]
        lifecycle = "initialize"
        timeout_seconds = 5
        "#
    ))
    .unwrap();
    let runtime = McpRuntime::from_specs(vec![spec]).unwrap();
    CancelFixture {
        server,
        runtime,
        server_id: server_id.into(),
    }
}

async fn serve_reset_on_cancel(stream: tokio::net::TcpStream) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (mut reader, mut writer) = stream.into_split();
    let mut buffer = Vec::<u8>::new();
    let mut chunk = [0u8; 4096];
    loop {
        let headers_end = loop {
            let n = reader.read(&mut chunk).await.unwrap_or(0);
            if n == 0 {
                return;
            }
            buffer.extend_from_slice(&chunk[..n]);
            if let Some(end) = find_headers_end(&buffer) {
                break end;
            }
        };
        let headers: Vec<u8> = buffer.drain(..headers_end).collect();
        let headers = String::from_utf8_lossy(&headers).into_owned();
        let content_length = headers
            .lines()
            .filter_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.trim()
                    .eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().unwrap_or(0))
            })
            .next()
            .unwrap_or(0);
        while buffer.len() < content_length {
            let n = reader.read(&mut chunk).await.unwrap_or(0);
            if n == 0 {
                return;
            }
            buffer.extend_from_slice(&chunk[..n]);
        }
        let body: Vec<u8> = buffer.drain(..content_length).collect();
        if headers.starts_with("DELETE ") {
            let _ = writer
                .write_all(
                    b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            return;
        }
        let request: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        let method = request["method"].as_str().unwrap_or("");
        if method == "tasks/cancel" {
            // Hang up without answering: the cancel send fails at transport.
            return;
        }
        let payload = if method == "initialize" {
            let response = json!({
                "jsonrpc": "2.0",
                "id": request["id"],
                "result": {
                    "protocolVersion": request["params"]["protocolVersion"],
                    "capabilities": {"extensions": {(TASKS_EXTENSION_ID): {}}},
                    "serverInfo": {"name": "cancel-canary", "version": "1"}
                }
            });
            let body = serde_json::to_vec(&response).unwrap();
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nMcp-Session-Id: 1\r\nConnection: keep-alive\r\n\r\n",
                body.len()
            )
            .into_bytes()
            .into_iter()
            .chain(body)
            .collect::<Vec<_>>()
        } else {
            b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n".to_vec()
        };
        if writer.write_all(&payload).await.is_err() {
            return;
        }
    }
}

fn find_headers_end(buffer: &[u8]) -> Option<usize> {
    buffer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|position| position + 4)
}

fn assert_only(
    logs: &crate::log_capture::CapturedLogs,
    code: &str,
    server_id: &str,
    failure_kind: &str,
) {
    let failures = logs.with_code(code);
    assert_eq!(
        failures.len(),
        1,
        "one exactly-once {code} diagnostic, got: {failures:?}"
    );
    let failure = &failures[0];
    assert_eq!(failure.field("operation"), Some("cancel_paused_task"));
    assert_eq!(failure.field("server_id"), Some(server_id));
    assert_eq!(failure.field("failure_kind"), Some(failure_kind));
    assert!(
        failure
            .field("cause")
            .is_some_and(|cause| !cause.is_empty()),
        "failure must retain safe cause detail, got: {failure:?}"
    );
    for other in ALL_CODES {
        if other != code {
            assert!(
                logs.with_code(other).is_empty(),
                "no {other} diagnostic expected, got: {:?}",
                logs.with_code(other)
            );
        }
    }
    assert!(
        !logs.joined().contains(TASK_CANARY),
        "private task handle must never reach diagnostics"
    );
}

#[test]
fn paused_cancel_error_detail_redacts_credentials_and_url_queries() {
    let error = super::McpError::TransportDiagnostic {
        message: "transport failed".into(),
        diagnostic: format!(
            "request failed at https://host.invalid/mcp?access_token=private-query-canary with Authorization: Bearer {CREDENTIAL_CANARY}"
        ),
    };
    let cause = super::cancel_error_cause(&error);
    assert!(!cause.contains("private-query-canary"), "{cause}");
    assert!(!cause.contains(CREDENTIAL_CANARY), "{cause}");
}

#[tokio::test(flavor = "current_thread")]
async fn paused_task_cancel_connect_failure_warns_once() {
    let runtime = McpRuntime::from_specs(Vec::new()).unwrap();
    let handle = McpTaskHandle::new(TASK_CANARY.into(), 50).bind_recipient(
        Some([7u8; 32]),
        &TaskSessionOrigin::default(),
        0,
    );
    let logs = crate::log_capture::CapturedLogs::default();
    let _guard = logs.install();
    runtime
        .cancel_paused_task("cancel-missing-server", &test_access(), &handle)
        .await;
    assert_only(
        &logs,
        CONNECT_FAILED,
        "cancel-missing-server",
        "configuration",
    );
}

#[tokio::test(flavor = "current_thread")]
async fn paused_task_cancel_http_error_reply_stays_silent() {
    // The cancel reply is discarded without being read, so even an HTTP
    // error status reads as delivered: the request was sent, and statuses
    // are part of the uninspected reply. Only a failed send warns.
    let fixture = cancel_fixture(
        "cancel-canary",
        StatusCode::INTERNAL_SERVER_ERROR,
        StatusCode::NO_CONTENT,
        false,
        5,
    )
    .await;
    let handle = scoped_handle(&fixture.runtime, &fixture.server_id);
    let logs = crate::log_capture::CapturedLogs::default();
    let _guard = logs.install();
    fixture
        .runtime
        .cancel_paused_task(&fixture.server_id, &test_access(), &handle)
        .await;
    for code in ALL_CODES {
        assert!(
            logs.with_code(code).is_empty(),
            "no {code} diagnostic expected for an HTTP error reply, got: {:?}",
            logs.with_code(code)
        );
    }
    assert!(
        !logs.joined().contains(TASK_CANARY),
        "private task handle must never reach diagnostics"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn paused_task_cancel_distinguishes_refused_and_reset_causes() {
    let logs = crate::log_capture::CapturedLogs::default();
    let _guard = logs.install();

    let refused = refused_connection_fixture("cancel-refused").await;
    let refused_handle = scoped_handle(&refused.runtime, &refused.server_id);
    refused
        .runtime
        .cancel_paused_task(&refused.server_id, &test_access(), &refused_handle)
        .await;

    let reset = reset_on_cancel_fixture("cancel-reset").await;
    let reset_handle = scoped_handle(&reset.runtime, &reset.server_id);
    reset
        .runtime
        .cancel_paused_task(&reset.server_id, &test_access(), &reset_handle)
        .await;

    let refused_logs = logs.with_code(CONNECT_FAILED);
    let reset_logs = logs.with_code(CANCEL_FAILED);
    assert_eq!(refused_logs.len(), 1, "refusal warning: {refused_logs:?}");
    assert_eq!(reset_logs.len(), 1, "reset warning: {reset_logs:?}");
    assert_eq!(refused_logs[0].field("failure_kind"), Some("transport"));
    assert_eq!(reset_logs[0].field("failure_kind"), Some("transport"));
    let refused_cause = refused_logs[0].field("cause").unwrap();
    let reset_cause = reset_logs[0].field("cause").unwrap();
    assert!(
        refused_cause.to_ascii_lowercase().contains("refus"),
        "connection refusal cause should be actionable: {refused_cause:?}"
    );
    assert_ne!(
        refused_cause, reset_cause,
        "refusal and reset should retain distinct safe causes"
    );
    assert!(reset_cause.contains("paused task cancellation transport failed"));
    assert!(reset_cause.contains("client error (SendRequest)"));
    assert!(!logs.joined().contains(TASK_CANARY));
    for code in [CLOSE_FAILED, TIMED_OUT] {
        assert!(logs.with_code(code).is_empty());
    }
}

#[cfg(feature = "test-probe")]
#[tokio::test(flavor = "current_thread")]
async fn paused_task_cancel_close_failure_warns_once() {
    // A hanging close can never outrun the attempt bound (the outer timeout
    // strictly precedes the close watchdog), so a genuine close error is
    // injected through the session-close probe instead. Disabling the close
    // warn must fail this test.
    let _fail_session_close = crate::mcp::session::close_probe::fail_session_close();
    let fixture = cancel_fixture(
        "cancel-canary",
        StatusCode::OK,
        StatusCode::NO_CONTENT,
        false,
        5,
    )
    .await;
    let handle = scoped_handle(&fixture.runtime, &fixture.server_id);
    let logs = crate::log_capture::CapturedLogs::default();
    let _guard = logs.install();
    fixture
        .runtime
        .cancel_paused_task(&fixture.server_id, &test_access(), &handle)
        .await;
    assert_only(&logs, CLOSE_FAILED, "cancel-canary", "transport");
}

#[tokio::test(flavor = "current_thread")]
async fn paused_task_cancel_timeout_warns_once() {
    let fixture = cancel_fixture(
        "cancel-canary",
        StatusCode::OK,
        StatusCode::NO_CONTENT,
        true,
        30,
    )
    .await;
    let handle = scoped_handle(&fixture.runtime, &fixture.server_id);
    let logs = crate::log_capture::CapturedLogs::default();
    let _guard = logs.install();
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        fixture
            .runtime
            .cancel_paused_task(&fixture.server_id, &test_access(), &handle),
    )
    .await
    .expect("cancel attempt stays bounded by its own timeout");
    assert_only(&logs, TIMED_OUT, "cancel-canary", "timeout");
}

#[tokio::test(flavor = "current_thread")]
async fn paused_task_cancel_success_stays_silent() {
    let fixture = cancel_fixture(
        "cancel-canary",
        StatusCode::OK,
        StatusCode::NO_CONTENT,
        false,
        5,
    )
    .await;
    let handle = scoped_handle(&fixture.runtime, &fixture.server_id);
    let logs = crate::log_capture::CapturedLogs::default();
    let _guard = logs.install();
    fixture
        .runtime
        .cancel_paused_task(&fixture.server_id, &test_access(), &handle)
        .await;
    for code in ALL_CODES {
        assert!(
            logs.with_code(code).is_empty(),
            "no {code} diagnostic expected on success, got: {:?}",
            logs.with_code(code)
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn paused_task_cancel_without_recipient_scope_stays_silent() {
    // No recipient scope means no resumable task exists; the attempt returns
    // before any connection, so even an unknown server stays silent.
    let runtime = McpRuntime::from_specs(Vec::new()).unwrap();
    let handle = McpTaskHandle::new(TASK_CANARY.into(), 50);
    assert!(handle.recipient_scope().is_none());
    let logs = crate::log_capture::CapturedLogs::default();
    let _guard = logs.install();
    runtime
        .cancel_paused_task("cancel-missing-server", &test_access(), &handle)
        .await;
    for code in ALL_CODES {
        assert!(
            logs.with_code(code).is_empty(),
            "no {code} diagnostic expected without a recipient, got: {:?}",
            logs.with_code(code)
        );
    }
}
