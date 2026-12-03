use super::support::{
    TempGuard, temp_run_dir, wait_for_run_execution_lease, wait_for_runs_store_release,
    wait_for_snapshot,
};
use crate::{LocalService, RunStoreMode, ServiceDeploymentPolicy};
use api::{RunStatus, StartRun};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

const HANDLE: &str = "synthetic-private-receiver-task";

/// Keep the receiver-issued task across HTTP sessions and service instances.
async fn serve_request(socket: TcpStream, events: &Mutex<Vec<&'static str>>) {
    let mut socket = BufReader::new(socket);
    let mut line = String::new();
    socket.read_line(&mut line).await.unwrap();
    let method = line.split_once(' ').unwrap().0.to_owned();
    let mut length = 0;
    let mut session = String::new();
    loop {
        line.clear();
        assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse().unwrap();
            }
            if name.eq_ignore_ascii_case("mcp-session-id") {
                session = value.trim().to_owned();
            }
        }
    }
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await.unwrap();
    let mut header = String::new();
    let (status, body) = match method.as_str() {
        "GET" => ("405 Method Not Allowed", String::new()),
        "DELETE" => {
            events.lock().unwrap().push(match session.as_str() {
                "original" => "original closed",
                "replacement" => "replacement closed",
                _ => panic!("unexpected session"),
            });
            ("204 No Content", String::new())
        }
        "POST" => {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let task = |status| {
                json!({
                    "taskId": HANDLE, "status": status,
                    "createdAt": "2026-01-01T00:00:00Z", "lastUpdatedAt": "2026-01-01T00:00:00Z",
                    "ttlMs": null, "pollIntervalMs": 50
                })
            };
            let mut events = events.lock().unwrap();
            let result = match request["method"].as_str().unwrap() {
                "initialize" => {
                    let session = if events.is_empty() {
                        "original"
                    } else {
                        "replacement"
                    };
                    events.push(session);
                    header = format!("Mcp-Session-Id: {session}\r\n");
                    json!({"protocolVersion": request["params"]["protocolVersion"],
                        "capabilities":{"tools":{},"extensions":{"io.modelcontextprotocol/tasks":{}}},
                        "serverInfo":{"name":"retained-mock","version":"1"}})
                }
                "notifications/initialized" => Value::Null,
                "tools/list" => json!({"tools":[{"name":"echo","inputSchema":{"type":"object"}}]}),
                "tools/call" => {
                    assert_eq!(session, "original");
                    assert_eq!(request["params"]["name"], "echo");
                    events.push("call");
                    let mut result = task("working");
                    result["resultType"] = json!("task");
                    result
                }
                "tasks/get" => {
                    assert_eq!(session, "original");
                    assert_eq!(request["params"]["taskId"], HANDLE);
                    events.push("get");
                    let mut result = task("input_required");
                    result["resultType"] = json!("complete");
                    result["inputRequests"] = json!({
                        "profile":{"method":"elicitation/create","params":{
                            "mode":"form", "message":"Provide a name",
                            "requestedSchema":{"type":"object","properties":{"name":{"type":"string"}},"required":["name"]}
                        }}
                    });
                    result
                }
                "tasks/cancel" => {
                    assert_eq!(session, "replacement");
                    assert_eq!(request["params"]["taskId"], HANDLE);
                    events.push("cancel");
                    // Otherwise 404 would trigger session recovery. The
                    // receiver's untrusted reply also reflects the handle.
                    json!({"error":{"code":-32602,"message":HANDLE}})
                }
                "tasks/update" => panic!("cancellation must not update a task"),
                _ => panic!("unexpected MCP method"),
            };
            if result.is_null() {
                ("202 Accepted", String::new())
            } else if let Some(error) = result.get("error") {
                (
                    "404 Not Found",
                    json!({"jsonrpc":"2.0","error":error}).to_string(),
                )
            } else {
                (
                    "200 OK",
                    json!({"jsonrpc":"2.0","id":request["id"],"result":result}).to_string(),
                )
            }
        }
        _ => panic!("unexpected HTTP method"),
    };
    let response = format!(
        "HTTP/1.1 {status}\r\n{header}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket
        .get_mut()
        .write_all(response.as_bytes())
        .await
        .unwrap();
}

#[tokio::test]
async fn paused_mcp_task_cancellation_uses_only_the_recovered_handle() {
    for mode in ["live", "restart", "corrupt", "repointed"] {
        let root = TempGuard(temp_run_dir("paused-mcp-task-cancel"));
        let generator = root.0.join("generator");
        std::fs::create_dir_all(&generator).unwrap();
        std::fs::write(
            generator.join(contract::MANIFEST_FILE),
            r#"
[generator]
id = "generator"
name = "Retained task cancellation"
version = "0.1.0"
[permissions]
fs_read = []
fs_write = []
commands = []
containers = {}
network = ["127.0.0.1"]
side_effects = "allowed"
[[flow]]
id = "call"
type = "mcp.call"
[flow.params]
server = "retained"
tool = "echo"
arguments = {}
"#,
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let server = tokio::spawn({
            let events = events.clone();
            async move {
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    tokio::time::timeout(Duration::from_secs(3), serve_request(socket, &events))
                        .await
                        .unwrap();
                }
            }
        });
        let providers = root.0.join("providers.toml");
        let write_profile = |path| {
            std::fs::write(
                &providers,
                format!(
                    r#"
[public_mcp_server]
enabled = false
[[mcp_server]]
id = "retained"
transport = "streamable_http"
lifecycle = "initialize"
url = "http://{addr}/{path}"
allowed_hosts = ["127.0.0.1"]
timeout_seconds = 3
"#
                ),
            )
            .unwrap()
        };
        write_profile("mcp");
        let runs = root.0.join("runs");
        let open = || {
            LocalService::with_generator_roots_policy_and_store_mode(
                vec![root.0.clone()],
                runs.clone(),
                Some(providers.clone()),
                policy::DEFAULT_MAX_ACTIVE_RUNS,
                policy::DEFAULT_MAX_TRACKED_RUNS,
                RunStoreMode::Exclusive,
                ServiceDeploymentPolicy::default(),
            )
            .unwrap()
        };
        let mut service = open();
        let id = service
            .start_run(StartRun {
                generator_id: "generator".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let run_dir = service.run_dir_for(&id).await.unwrap();
        let waiting = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
        assert!(waiting.question.is_some());
        assert!(!serde_json::to_string(&waiting).unwrap().contains(HANDLE));
        wait_for_run_execution_lease(&run_dir).await;
        let original = ["original", "call", "get", "original closed"];
        assert_eq!(*events.lock().unwrap(), original);
        let metadata = crate::summaries::run_meta_dir(&run_dir);
        let sidecar = std::fs::read_dir(metadata.join("pending-payloads"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let contents = std::fs::read_to_string(&sidecar).unwrap();
        assert!(contents.contains(HANDLE));
        if mode != "live" {
            drop(service);
            wait_for_runs_store_release(&runs).await;
            if mode == "corrupt" {
                std::fs::write(&sidecar, contents.replace(HANDLE, "not-the-original")).unwrap();
            }
            if mode == "repointed" {
                write_profile("new-recipient");
            }
            service = open();
            assert_eq!(
                service.snapshot(id.clone()).await.unwrap().state,
                RunStatus::Waiting
            );
        }
        service.cancel(id.clone()).await.unwrap();
        service.cancel(id.clone()).await.unwrap(); // terminal retries do not resend
        let canceled = service.snapshot(id).await.unwrap();
        assert_eq!(canceled.state, RunStatus::Canceled);
        assert!(!serde_json::to_string(&canceled).unwrap().contains(HANDLE));
        let journal = std::fs::read_to_string(metadata.join("journal.jsonl")).unwrap();
        assert!(!journal.contains(HANDLE));
        assert_eq!(journal.matches("\"t\":\"run_canceled\"").count(), 1);
        if matches!(mode, "live" | "restart") {
            assert_eq!(
                *events.lock().unwrap(),
                [
                    original.as_slice(),
                    &["replacement", "cancel", "replacement closed"]
                ]
                .concat()
            );
        } else {
            assert_eq!(*events.lock().unwrap(), original);
        }
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
}
