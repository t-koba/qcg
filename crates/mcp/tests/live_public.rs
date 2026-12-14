//! Opt-in wire smoke for the built-in generator's anonymous research tools.

use std::time::Duration;

use mcp::{
    McpAccess, McpCallInput, McpCallOutcome, McpError, McpRuntime, McpSession, McpTool,
    shipped_public_profiles,
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

const MANIFEST: &str = include_str!("../../../generators/generator/qcg.toml");
const BUDGET: Duration = Duration::from_secs(60);
const TARGET: &str = "https://example.com/";
const QUERY: &str = "IANA example domains documentation";
const OBJECTIVE: &str = "Find IANA's documentation about reserved example domains.";

#[derive(Debug)]
enum Failure {
    Unavailable(&'static str),
    ProviderError(&'static str),
    ContractMismatch(&'static str),
}
use Failure::{ContractMismatch, ProviderError, Unavailable};
type Check<T> = Result<T, Failure>;

#[derive(Clone, Copy, Debug)]
enum Provider {
    Exa,
    Parallel,
}

fn research_tools(manifest: &toml::Value) -> Option<&[toml::Value]> {
    let step = manifest
        .get("flow")?
        .as_array()?
        .iter()
        .find(|step| step.get("id").and_then(toml::Value::as_str) == Some("research_both"))?;
    Some(step.get("params")?.get("tools")?.as_array()?)
}

fn binding<'a>(tools: &'a [toml::Value], alias: &str) -> Check<(&'a str, &'a str)> {
    let mut matches = tools
        .iter()
        .filter(|tool| tool.get("name").and_then(toml::Value::as_str) == Some(alias));
    let tool = matches
        .next()
        .ok_or(ContractMismatch("missing research_both alias"))?;
    if matches.next().is_some()
        || tool.get("kind").and_then(toml::Value::as_str) != Some("mcp")
        || tool.get("side_effects").and_then(toml::Value::as_bool) != Some(false)
    {
        return Err(ContractMismatch(
            "research_both alias is not a unique read-only MCP binding",
        ));
    }
    let field = |name| {
        tool.get(name)
            .and_then(toml::Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or(ContractMismatch(
                "MCP binding is missing a server or tool name",
            ))
    };
    Ok((field("server")?, field("tool")?))
}

fn limited_runtime() -> Check<McpRuntime> {
    let mut profiles = shipped_public_profiles().to_vec();
    for spec in &mut profiles {
        spec.timeout_seconds = spec.timeout_seconds.min(20);
        spec.max_response_bytes = spec.max_response_bytes.min(256 * 1024);
        spec.tools_list_page_limit = spec.tools_list_page_limit.min(2);
    }
    McpRuntime::from_config(Some(profiles), Vec::new())
        .map_err(|_| ContractMismatch("invalid shipped public profile"))
}

fn discovered<'a>(tools: &'a [McpTool], name: &str) -> Check<&'a McpTool> {
    let mut matches = tools.iter().filter(|tool| tool.name == name);
    match (matches.next(), matches.next()) {
        (Some(tool), None) => Ok(tool),
        _ => Err(ContractMismatch(
            "missing or duplicate bound tool in tools/list",
        )),
    }
}

type InputBuilder<'a> = Box<dyn Fn(Value, &[(&str, Value)]) -> Check<Value> + 'a>;

fn prepare_input<'a>(tool: &'a McpTool, fields: &[&str]) -> Check<InputBuilder<'a>> {
    let schema = &tool.input_schema;
    let properties = schema["properties"]
        .as_object()
        .filter(|props| {
            schema["type"] == "object" && fields.iter().all(|key| props.contains_key(*key))
        })
        .ok_or(ContractMismatch(
            "input schema lacks expected object properties",
        ))?;
    // Use the same bounded compiler as the agent path; external references are refused.
    let validator = policy::compile_bounded_validator(schema)
        .map_err(|_| ContractMismatch("invalid or unbounded input schema"))?;
    Ok(Box::new(
        move |mut args: Value, optional: &[(&str, Value)]| {
            for (key, value) in optional {
                if properties.contains_key(*key) {
                    let mut candidate = args.clone();
                    candidate[*key] = value.clone();
                    if validator.is_valid(&candidate) {
                        args = candidate;
                    }
                }
            }
            if !validator.is_valid(&args) {
                return Err(ContractMismatch("input schema rejects smoke arguments"));
            }
            Ok(args)
        },
    ))
}

fn text(block: &Value) -> Option<&str> {
    (block["type"] == "text")
        .then(|| block["text"].as_str())
        .flatten()
        .filter(|text| !text.trim().is_empty())
}

fn parallel_session(result: &Value) -> Check<String> {
    // Prefer the structured MCP result; legacy content can carry JSON text.
    let decoded;
    let payload = if let Some(structured) = result.get("structuredContent") {
        structured
    } else {
        decoded = result["content"]
            .as_array()
            .and_then(|blocks| {
                blocks
                    .iter()
                    .filter_map(text)
                    .find_map(|s| serde_json::from_str::<Value>(s).ok())
            })
            .ok_or(ContractMismatch("Parallel search has no JSON result"))?;
        &decoded
    };
    if !payload["results"].is_array() {
        return Err(ContractMismatch(
            "Parallel search result has no results array",
        ));
    }
    payload["session_id"]
        .as_str()
        .filter(|id| !id.trim().is_empty() && !id.chars().any(char::is_control))
        .map(str::to_owned)
        .ok_or(ContractMismatch(
            "Parallel search result has no usable session_id",
        ))
}

fn classify_call_error(error: McpError, stage: &'static str) -> Failure {
    match error {
        McpError::ToolFailed { .. }
        | McpError::TaskFailed
        | McpError::AuthorizationRequired { .. } => ProviderError(stage),
        McpError::Configuration(_) | McpError::ProtocolIncompatible { .. } => {
            ContractMismatch(stage)
        }
        McpError::RemoteError { code, .. }
            if code == rmcp::model::ErrorCode::METHOD_NOT_FOUND.0 =>
        {
            ContractMismatch(stage)
        }
        McpError::RemoteError { .. } => ProviderError(stage),
        McpError::TaskUnrecoverable | McpError::ToolListChanged => ContractMismatch(stage),
        McpError::Authorization(_)
        | McpError::Transport(_)
        | McpError::TransportDiagnostic { .. }
        | McpError::TimedOut { .. }
        | McpError::Canceled => Unavailable(stage),
    }
}

async fn call(
    session: &McpSession,
    tool: &McpTool,
    args: Value,
    stage: &'static str,
) -> Check<Value> {
    let result = match session
        .call_tool_with_input(&tool.name, args, McpCallInput::default())
        .await
        .map_err(|error| classify_call_error(error, stage))?
    {
        McpCallOutcome::Complete(result) => result,
        McpCallOutcome::InputRequired(_) | McpCallOutcome::TaskStarted(_) => {
            return Err(ContractMismatch(
                "read-only tool unexpectedly requested input",
            ));
        }
    };
    let content = result["content"]
        .as_array()
        .ok_or(ContractMismatch("tool result has no content array"))?;
    let structured = &result["structuredContent"];
    if !content.iter().any(|block| text(block).is_some())
        && !structured
            .as_object()
            .is_some_and(|value| !value.is_empty())
        && !structured.as_array().is_some_and(|value| !value.is_empty())
    {
        return Err(ContractMismatch(
            "tool result has no text or structured payload",
        ));
    }
    Ok(result)
}

async fn search_then_fetch(
    session: &McpSession,
    provider: Provider,
    search_name: &str,
    fetch_name: &str,
) -> Check<()> {
    let tools = session
        .list_tools()
        .await
        .map_err(|error| classify_call_error(error, "tools/list failed"))?;
    let search = discovered(&tools, search_name)?;
    let fetch = discovered(&tools, fetch_name)?;
    match provider {
        Provider::Exa => {
            let search_input = prepare_input(search, &["query"])?;
            let chars = ("maxCharacters", json!(512));
            let search_args = search_input(
                json!({"query": QUERY}),
                &[("numResults", json!(1)), chars.clone()],
            )?;
            let fetch_input = prepare_input(fetch, &["urls"])?;
            let fetch_args = fetch_input(json!({"urls": [TARGET]}), &[chars])?;
            call(session, search, search_args, "search failed").await?;
            call(session, fetch, fetch_args, "fetch failed").await?;
        }
        Provider::Parallel => {
            let search_input = prepare_input(search, &["objective", "search_queries"])?;
            let fetch_input = prepare_input(fetch, &["urls", "session_id"])?;
            // Continue the provider's search session, not the MCP transport session.
            let search_args = search_input(
                json!({"objective": OBJECTIVE, "search_queries": [QUERY]}),
                &[],
            )?;
            let result = call(session, search, search_args, "search failed").await?;
            let id = parallel_session(&result)?;
            let fetch_args = fetch_input(
                json!({"urls": [TARGET], "session_id": id}),
                &[(
                    "objective",
                    json!("Return a short excerpt from the supplied page."),
                )],
            )?;
            call(session, fetch, fetch_args, "fetch failed").await?;
        }
    }
    Ok(())
}

fn provider_bindings(tools: &[toml::Value], provider: Provider) -> Check<(&str, &str, &str)> {
    let (search_alias, fetch_alias) = match provider {
        Provider::Exa => ("exa_search", "exa_fetch"),
        Provider::Parallel => ("parallel_search", "parallel_fetch"),
    };
    let (server, search) = binding(tools, search_alias)?;
    let (fetch_server, fetch) = binding(tools, fetch_alias)?;
    if server != fetch_server || search == fetch {
        return Err(ContractMismatch(
            "expected distinct search and fetch tools on one profile",
        ));
    }
    Ok((server, search, fetch))
}

async fn smoke(runtime: &McpRuntime, tools: &[toml::Value], provider: Provider) -> Check<()> {
    let (server, search, fetch) = provider_bindings(tools, provider)?;
    let profile = runtime
        .resolve(server)
        .map_err(|_| ContractMismatch("binding is not a shipped public profile"))?;
    let access = McpAccess {
        network_hosts: profile.allowed_hosts().iter().cloned().collect(),
        commands: Vec::new(),
        workspace: env!("CARGO_MANIFEST_DIR").into(),
        host_cgroup: None,
        effects: None,
    };
    let cancellation = CancellationToken::new();
    let _cancel = cancellation.clone().drop_guard();
    let session = runtime
        .connect(server, &access, cancellation)
        .await
        .map_err(|error| match error {
            McpError::Configuration(_) => ContractMismatch("profile or network permission"),
            McpError::RemoteError { code, .. }
                if code == rmcp::model::ErrorCode::METHOD_NOT_FOUND.0 =>
            {
                ContractMismatch("MCP peer does not implement a required method")
            }
            McpError::RemoteError { .. } => ProviderError("initialization failed"),
            McpError::ProtocolIncompatible { .. } => {
                ContractMismatch("MCP peer does not support compatible initialization")
            }
            McpError::TaskUnrecoverable => {
                ContractMismatch("MCP peer returned an unusable task handle")
            }
            McpError::AuthorizationRequired { .. } | McpError::Authorization(_) => {
                ProviderError("authorization required")
            }
            _ => Unavailable("connect failed"),
        })?;
    let result = search_then_fetch(&session, provider, search, fetch).await;
    let close = session
        .close()
        .await
        .map_err(|_| Unavailable("close failed"));
    result.and(close)
}

#[tokio::test]
#[ignore = "contacts public MCP services; requires QCG_LIVE_MCP_SMOKE=1"]
async fn public_research_search_then_fetch() {
    assert!(
        std::env::var("QCG_LIVE_MCP_SMOKE").as_deref() == Ok("1"),
        "set QCG_LIVE_MCP_SMOKE=1 to opt in to contacting public MCP services"
    );
    let manifest = toml::from_str(MANIFEST)
        .unwrap_or_else(|_| panic!("CONTRACT MISMATCH: invalid built-in manifest"));
    let tools = research_tools(&manifest).expect("CONTRACT MISMATCH: missing research_both tools");
    let runtime = limited_runtime().expect("CONTRACT MISMATCH: public profile configuration");
    let mut passed = true;
    for provider in [Provider::Exa, Provider::Parallel] {
        let result = tokio::time::timeout(BUDGET, smoke(&runtime, tools, provider))
            .await
            .unwrap_or(Err(Unavailable("provider deadline exceeded")));
        match result {
            Ok(()) => eprintln!("{provider:?}: PASS"),
            Err(error) => {
                passed = false;
                let (kind, reason) = match error {
                    Unavailable(reason) => ("UNAVAILABLE", reason),
                    ProviderError(reason) => ("PROVIDER ERROR", reason),
                    ContractMismatch(reason) => ("CONTRACT MISMATCH", reason),
                };
                eprintln!("{provider:?}: {kind}: {reason}");
            }
        }
    }
    assert!(
        passed,
        "public MCP smoke failed; see provider classifications above"
    );
}

#[test]
fn research_both_bindings_resolve_in_the_smoke_runtime() {
    let manifest = toml::from_str(MANIFEST).unwrap();
    let tools = research_tools(&manifest).unwrap();
    let runtime = limited_runtime().unwrap();
    for (provider, expected_profile) in [
        (Provider::Exa, "exa-public"),
        (Provider::Parallel, "parallel-public"),
    ] {
        let (server, _, _) = provider_bindings(tools, provider).unwrap();
        assert_eq!(server, expected_profile);
        assert!(runtime.resolve(server).is_ok());
    }
}

#[test]
fn discovered_schema_gates_required_arguments_and_optional_caps() {
    let tool = McpTool {
        name: "fixture".into(),
        title: None,
        description: None,
        input_schema: json!({
            "type": "object",
            "properties": {"query": {"type": "string"}, "numResults": {"type": "integer", "const": 1}},
            "required": ["query"],
            "additionalProperties": false
        }),
        output_schema: None,
    };
    let args = prepare_input(&tool, &["query"]).unwrap();
    assert_eq!(
        args(
            json!({"query": "fixture"}),
            &[("numResults", json!(1)), ("maxCharacters", json!(512))]
        )
        .unwrap(),
        json!({"query": "fixture", "numResults": 1})
    );
    assert!(matches!(
        args(json!({"query": []}), &[]),
        Err(ContractMismatch(_))
    ));
    assert!(matches!(
        prepare_input(&tool, &["urls"]),
        Err(ContractMismatch(_))
    ));
}

#[test]
fn provider_tool_errors_are_not_reported_as_network_unavailability() {
    assert!(matches!(
        classify_call_error(
            McpError::ToolFailed {
                tool: "web_search".into(),
                result: json!({"isError": true})
            },
            "search failed"
        ),
        ProviderError("search failed")
    ));
    assert!(matches!(
        classify_call_error(McpError::TimedOut { seconds: 1 }, "search failed"),
        Unavailable("search failed")
    ));
    assert!(matches!(
        classify_call_error(
            McpError::Transport("connection reset".into()),
            "search failed"
        ),
        Unavailable("search failed")
    ));
    assert!(matches!(
        classify_call_error(
            McpError::RemoteError {
                method: "tools/list",
                code: rmcp::model::ErrorCode::METHOD_NOT_FOUND.0,
            },
            "tools/list failed"
        ),
        ContractMismatch("tools/list failed")
    ));
    assert!(matches!(
        classify_call_error(
            McpError::RemoteError {
                method: "tools/list",
                code: rmcp::model::ErrorCode::INTERNAL_ERROR.0,
            },
            "tools/list failed"
        ),
        ProviderError("tools/list failed")
    ));
}

#[test]
fn parallel_session_comes_from_the_search_payload() {
    let payload = json!({"results": [], "session_id": "server-issued"});
    assert_eq!(
        parallel_session(&json!({"structuredContent": payload})).unwrap(),
        "server-issued"
    );
    assert_eq!(
        parallel_session(&json!({"content": [{"type": "text", "text": payload.to_string()}]}))
            .unwrap(),
        "server-issued"
    );
    for bad in [
        json!({"results": []}),
        json!({"results": [], "session_id": " "}),
        json!({"session_id": "server-issued"}),
    ] {
        assert!(matches!(
            parallel_session(&json!({"structuredContent": bad})),
            Err(ContractMismatch(_))
        ));
    }
}
