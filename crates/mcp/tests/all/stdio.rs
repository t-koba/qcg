//! Live stdio MCP integration tests against the spawned test server, including
//! child startup and teardown. The feature gate keeps them out of default tests.
#![cfg(feature = "mcp-test-server")]

use mcp::{
    McpAccess, McpAuth, McpCommandAccess, McpRuntime, McpServerSpec, McpTransport,
    OAuthCredentialStore,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const TEST_SERVER: &str = env!("CARGO_BIN_EXE_mcp_stdio_test_server");

fn command(session_id: &str) -> Vec<String> {
    vec![
        TEST_SERVER.to_owned(),
        "--session-id".to_owned(),
        session_id.to_owned(),
    ]
}

fn spec(id: &str, command: Vec<String>) -> McpServerSpec {
    McpServerSpec {
        origin: mcp::McpSpecOrigin::Untrusted,
        id: id.to_owned(),
        transport: McpTransport::Stdio,
        lifecycle: mcp::McpLifecycle::Initialize,
        url: None,
        propagate_trace_context: false,
        allow_plaintext_private_http: false,
        deny_private_ips: false,
        command,
        env: BTreeMap::new(),
        env_from: BTreeMap::new(),
        headers: BTreeMap::new(),
        auth: McpAuth::None,
        credential_env: None,
        auth_header: None,
        auth_prefix: String::new(),
        oauth_scopes: Vec::new(),
        oauth_client_id_env: None,
        oauth_client_secret_env: None,
        oauth_client_metadata_url: None,
        oauth_store: OAuthCredentialStore::Memory,
        allowed_hosts: Vec::new(),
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

fn access(commands: &[Vec<String>]) -> McpAccess {
    McpAccess {
        network_hosts: BTreeSet::new(),
        commands: commands
            .iter()
            .cloned()
            .map(McpCommandAccess::trusted_host)
            .collect(),
        workspace: std::env::current_dir().expect("test workspace should be available"),
        host_cgroup: None,
        effects: None,
    }
}

fn structured_content(response: &Value) -> &Value {
    &response["structuredContent"]
}

#[tokio::test]
async fn stdio_child_initializes_lists_tools_and_calls_echo() {
    let server_command = command("single-session");
    let runtime = McpRuntime::from_specs(vec![spec("single", server_command.clone())])
        .expect("stdio profile should be valid");
    let session = runtime
        .connect(
            "single",
            &access(std::slice::from_ref(&server_command)),
            CancellationToken::new(),
        )
        .await
        .expect("real stdio MCP child should initialize");

    let tools = session.list_tools().await;
    let call = session.call_tool("echo", json!({"value": "hello"})).await;
    session
        .close()
        .await
        .expect("stdio child should close cleanly");

    let tools = tools.expect("tools/list should succeed after initialize");
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].name, "echo");
    assert_eq!(tools[0].input_schema["required"], json!(["value"]));

    let call = call.expect("tools/call should succeed");
    assert_eq!(structured_content(&call)["sessionId"], "single-session");
    assert_eq!(structured_content(&call)["callCount"], 1);
    assert_eq!(structured_content(&call)["value"], "hello");
}

#[tokio::test]
async fn concurrent_stdio_sessions_keep_process_state_isolated() {
    let server_command = command("shared-profile");
    let runtime = McpRuntime::from_specs(vec![spec("shared", server_command.clone())])
        .expect("stdio profile should be valid");
    let access = access(std::slice::from_ref(&server_command));
    let session_a = runtime
        .connect("shared", &access, CancellationToken::new())
        .await
        .expect("session a should initialize");
    let session_b = runtime
        .connect("shared", &access, CancellationToken::new())
        .await
        .expect("session b should initialize");

    let (first_a, first_b) = tokio::join!(
        session_a.call_tool("echo", json!({"value": "a-1"})),
        session_b.call_tool("echo", json!({"value": "b-1"})),
    );
    let second_a = session_a.call_tool("echo", json!({"value": "a-2"})).await;
    let second_b = session_b.call_tool("echo", json!({"value": "b-2"})).await;

    session_a
        .close()
        .await
        .expect("session a child should close cleanly");
    session_b
        .close()
        .await
        .expect("session b child should close cleanly");

    let first_a = first_a.expect("session a first call should succeed");
    let first_b = first_b.expect("session b first call should succeed");
    let second_a = second_a.expect("session a second call should succeed");
    let second_b = second_b.expect("session b second call should succeed");

    assert_eq!(structured_content(&first_a)["sessionId"], "shared-profile");
    assert_eq!(structured_content(&first_a)["callCount"], 1);
    assert_eq!(structured_content(&first_a)["value"], "a-1");
    assert_eq!(structured_content(&second_a)["sessionId"], "shared-profile");
    assert_eq!(structured_content(&second_a)["callCount"], 2);
    assert_eq!(structured_content(&second_a)["value"], "a-2");

    assert_eq!(structured_content(&first_b)["sessionId"], "shared-profile");
    assert_eq!(structured_content(&first_b)["callCount"], 1);
    assert_eq!(structured_content(&first_b)["value"], "b-1");
    assert_eq!(structured_content(&second_b)["sessionId"], "shared-profile");
    assert_eq!(structured_content(&second_b)["callCount"], 2);
    assert_eq!(structured_content(&second_b)["value"], "b-2");
}

#[tokio::test]
async fn stdio_close_reaps_child_process() {
    let server_command = command("close-session");
    let runtime = McpRuntime::from_specs(vec![spec("close", server_command.clone())])
        .expect("stdio profile should be valid");
    let session = runtime
        .connect(
            "close",
            &access(std::slice::from_ref(&server_command)),
            CancellationToken::new(),
        )
        .await
        .expect("close session should initialize");

    let close_result = tokio::time::timeout(Duration::from_secs(2), session.close())
        .await
        .expect("closing a stdio child should be bounded");
    close_result.expect("stdio child process should be reaped on close");
}

#[cfg(unix)]
#[allow(dead_code)]
#[path = "../../../container/test_support/mod.rs"]
mod daemon_policy_test_support;

#[cfg(unix)]
#[tokio::test]
async fn frozen_daemon_policy_reaches_normal_container_session_close() {
    let Some(daemon) = daemon_policy_test_support::Daemon::isolated(
        "stdio::frozen_daemon_policy_reaches_normal_container_session_close",
    ) else {
        return;
    };
    std::fs::write(daemon.root.join("server"), TEST_SERVER).unwrap();
    let argv = vec!["mcp-server".to_string()];
    let runtime = McpRuntime::from_specs(vec![spec("container", argv.clone())])
        .unwrap()
        .with_container_timeouts(policy::ContainerTimeouts::from_seconds([1; 5]).unwrap());
    for docker in [false, true] {
        daemon.mode("hang-stop");
        let access = McpAccess {
            network_hosts: BTreeSet::new(),
            workspace: daemon.root.clone(),
            // Container runtime clients must never attach the host payload scope.
            // This unusable scope would make either client's spawn fail if attached.
            host_cgroup: Some(policy::HostCgroupScope {
                delegated_parent: "/sys/fs/cgroup/missing".into(),
                run_root: "/sys/fs/cgroup/missing/invalid".into(),
                run_id: "container".into(),
                nonce: "invalid".into(),
                boot_id: "boot".into(),
            }),
            effects: None,
            commands: vec![McpCommandAccess {
                argv: argv.clone(),
                isolation: mcp::McpCommandIsolation::Container,
                runtime: Some(if docker {
                    mcp::McpContainerRuntime::Docker
                } else {
                    mcp::McpContainerRuntime::Incus
                }),
                image: Some(format!(
                    "{}@sha256:{}",
                    if docker { "alpine" } else { "images:alpine" },
                    "a".repeat(64)
                )),
            }],
        };
        let session = runtime
            .connect("container", &access, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(session.list_tools().await.unwrap()[0].name, "echo");
        let start = std::time::Instant::now();
        session.close().await.unwrap();
        assert!(
            start.elapsed() < Duration::from_secs(4),
            "close ignored captured stop timeout"
        );
        assert!(
            daemon
                .log()
                .contains(if docker { "rm -f qcg-" } else { "delete -f" })
        );
    }
}
