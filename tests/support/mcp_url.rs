// Shared loopback fixture for tracked and direct MCP URL elicitation.
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};

pub const URL: &str = "https://example.test/sign-in?token=synthetic-url-token#review";
pub const MESSAGE: &str = "synthetic-private-message";
pub const OPAQUE: &str = "synthetic-opaque-state";
pub const BINDING: &str = "synthetic-remote-binding";

pub fn reply(request: Value, calls: &AtomicUsize, action: &str, mixed: bool) -> Option<Value> {
    let result = match request["method"].as_str().unwrap() {
        "initialize" => json!({"protocolVersion":request["params"]["protocolVersion"],
            "capabilities":{"tools":{}},"serverInfo":{"name":"private-mock","version":"1"}}),
        "notifications/initialized" => return None,
        "tools/list" => json!({"tools":[{"name":"echo","inputSchema":{"type":"object"}}]}),
        "tools/call" => {
            let params = &request["params"];
            assert_eq!(params["name"], "echo");
            assert_eq!(params["arguments"], json!({"original":"unchanged"}));
            match calls.fetch_add(1, Ordering::SeqCst) {
                0 => {
                    assert!(params["requestState"].is_null());
                    assert!(params["inputResponses"].is_null());
                    let mut requests = json!({(BINDING):{"method":"elicitation/create",
                        "params":{"mode":"url", "message":MESSAGE, "url":URL, "elicitationId":"test"}}});
                    if mixed {
                        requests["zz-form"] = json!({"method":"elicitation/create", "params":{
                            "mode":"form", "message":"Provide the reference",
                            "requestedSchema":{"type":"object", "required":["reference"],
                                "properties":{"reference":{"type":"string","enum":[URL]}}}}});
                    }
                    json!({"resultType":"input_required", "requestState":OPAQUE, "inputRequests":requests})
                }
                1 => {
                    assert_eq!(params["requestState"], OPAQUE);
                    let mut expected = json!({(BINDING): {"action":action}});
                    if mixed {
                        expected["zz-form"] =
                            json!({"action":"accept", "content":{"reference":URL}});
                    }
                    assert_eq!(params["inputResponses"], expected);
                    json!({"content":[],"structuredContent":{"done":true,"echoed":URL}})
                }
                _ => panic!("unexpected extra MCP call"),
            }
        }
        _ => panic!("unexpected mock MCP method"),
    };
    Some(json!({"jsonrpc":"2.0","id":request["id"],"result":result}))
}

pub const GENERATOR: &str = r#"
[generator]
id = "url-test"
name = "Private interaction test"
version = "0.1.0"
[permissions]
fs_read = []
fs_write = []
network = ["127.0.0.1"]
commands = []
containers = {}
side_effects = "allowed"
[[flow]]
id = "call"
type = "mcp.call"
[flow.params]
server = "private-mock"
tool = "echo"
arguments = { original = "unchanged" }
"#;

pub fn providers(addr: std::net::SocketAddr) -> String {
    format!(
        r#"
[public_mcp_server]
enabled = false
[[mcp_server]]
id = "private-mock"
transport = "streamable_http"
lifecycle = "initialize"
url = "http://{addr}/mcp"
auth = "none"
allowed_hosts = ["127.0.0.1"]
timeout_seconds = 3
"#
    )
}
