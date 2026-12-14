use super::*;
use async_trait::async_trait;
use camino::Utf8PathBuf;
use model::{ReasoningEffort, ResponseVerbosity, StructuredOutputMode, ToolChoice};
use policy::credential_like_name;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;
use tokio::sync::mpsc;

fn sample_request() -> ChatRequest {
    ChatRequest {
        provider: "openai".into(),
        model: "gpt-test".into(),
        system: Some("system".into()),
        messages: vec![ChatMessage::text("user", "hello")],
        tools: vec![],
        response_schema: None,
        structured_output: StructuredOutputMode::Auto,
        temperature: Some(0.5),
        top_p: None,
        max_tokens: 128,
        stop_sequences: vec![],
        seed: Some(42),
        reasoning_effort: None,
        tool_choice: None,
        parallel_tool_calls: None,
        verbosity: None,
        stream: false,
        prompt_cache: PromptCache::Off,
        cache_write: CacheWritePolicy::Allow,
        cache_retention: None,
        provider_web_search: None,
    }
}

fn spawn_http_response(status: u16, body: String, headers: String) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("test listener should bind");
    let address = listener
        .local_addr()
        .expect("test listener should have an address");
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("test request should arrive");
        let mut request = [0_u8; 4096];
        let _ = stream.read(&mut request);
        let response = format!(
            "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n{}",
            body.len(),
            body
        );
        let _ = stream.write_all(response.as_bytes());
    });
    (format!("http://{address}"), handle)
}

/// A `providers.toml` document holding exactly one `[[provider]]` row,
/// assembled from the fields the case under test varies. `extra` carries
/// the remaining keys - `capabilities`, retry bounds, `[[provider.models]]`
/// sections - and is either empty or newline-terminated. The reserved
/// `example.invalid` host keeps a row offline: no case here may reach
/// the network.
fn test_provider_row(id: &str, api: &str, base_url: &str, extra: &str) -> String {
    format!("\n[[provider]]\nid = \"{id}\"\napi = \"{api}\"\nbase_url = \"{base_url}\"\n{extra}")
}

#[test]
fn parses_chat_completions_text_response() {
    let response = parse_chat_completions_response(json!({
        "choices": [{
            "message": { "content": "hello" },
            "finish_reason": "stop"
        }],
        "usage": { "prompt_tokens": 3, "completion_tokens": 2 }
    }))
    .expect("response should parse");

    assert_eq!(response.usage.input, 3);
    assert_eq!(response.usage.output, 2);
    assert!(matches!(response.stop, StopReason::EndTurn));
    assert!(matches!(&response.content[0], ChatContent::Text(text) if text == "hello"));
}

#[test]
fn parses_chat_completions_tool_call_response() {
    let response = parse_chat_completions_response(json!({
        "choices": [{
            "message": {
                "content": null,
                "tool_calls": [{
                    "id": "call_1",
                    "type": "function",
                    "function": {
                        "name": "write_draft",
                        "arguments": "{\"path\":\"drafts/result.txt\",\"content\":\"ok\"}"
                    }
                }]
            },
            "finish_reason": "tool_calls"
        }],
        "usage": { "prompt_tokens": 10, "completion_tokens": 4 }
    }))
    .expect("response should parse");

    assert!(matches!(response.stop, StopReason::ToolUse));
    match &response.content[0] {
        ChatContent::ToolCall { id, name, args } => {
            assert_eq!(id, "call_1");
            assert_eq!(name, "write_draft");
            assert_eq!(args["path"], "drafts/result.txt");
        }
        other => panic!("expected tool call, got {other:?}"),
    }
}

#[test]
fn formats_openai_tools() {
    let tool = openai_tool(&ToolSpec {
        name: "fetch".into(),
        description: "fetch something".into(),
        input_schema: json!({ "type": "object" }),
    });
    assert_eq!(tool["type"], "function");
    assert_eq!(tool["function"]["name"], "fetch");
    assert_eq!(tool["function"]["parameters"]["type"], "object");
}

#[test]
fn tool_continuations_keep_provider_call_ids() {
    let call = ChatToolCall {
        id: "call_1".into(),
        name: "fetch".into(),
        args: json!({ "key": "value" }),
    };
    let mut request = sample_request();
    request.messages = vec![
        ChatMessage::assistant_tool_calls("", vec![call.clone()]),
        ChatMessage::tool_result("call_1", "{\"ok\":true}"),
    ];

    let chat = openai_messages(&request);
    assert_eq!(chat[1]["tool_calls"][0]["id"], "call_1");
    assert_eq!(chat[2]["tool_call_id"], "call_1");

    let responses = responses_input(&request);
    assert_eq!(responses[1]["call_id"], "call_1");
    assert_eq!(responses[2]["type"], "function_call_output");
    assert_eq!(responses[2]["call_id"], "call_1");

    let anthropic = anthropic_messages(&request);
    assert_eq!(anthropic[0]["content"][0]["id"], "call_1");
    assert_eq!(anthropic[1]["content"][0]["tool_use_id"], "call_1");
}

#[test]
fn responses_continuation_preserves_reasoning_state() {
    let mut request = sample_request();
    request.system = None;
    request.messages = vec![
        ChatMessage::text("user", "hello"),
        ChatMessage::provider_state(vec![
            json!({ "type": "reasoning", "encrypted_content": "opaque" }),
            json!({ "type": "function_call", "call_id": "call_1", "name": "fetch", "arguments": "{}" }),
        ]),
        ChatMessage::tool_result("call_1", "done"),
    ];

    let input = responses_input(&request);

    assert_eq!(input[0]["role"], "user");
    assert_eq!(input[1]["type"], "reasoning");
    assert_eq!(input[2]["type"], "function_call");
    assert_eq!(input[3]["type"], "function_call_output");
    assert_eq!(input[3]["call_id"], "call_1");
}

#[test]
fn chat_completions_payload_gates_seed_by_capability() {
    let request = sample_request();

    let payload = chat_completions_payload(
        &request,
        true,
        ChatTokenLimitField::MaxTokens,
        None,
        None,
        false,
    );
    assert_eq!(payload["seed"], 42);

    let payload = chat_completions_payload(
        &request,
        false,
        ChatTokenLimitField::MaxTokens,
        None,
        None,
        false,
    );
    assert!(payload.get("seed").is_none());
}

#[test]
fn chat_completions_payload_omits_null_fields_and_includes_schema_and_tools() {
    let mut request = sample_request();
    request.temperature = None;
    request.response_schema = Some(json!({ "type": "object" }));
    request.tools = vec![ToolSpec {
        name: "fetch".into(),
        description: "fetch".into(),
        input_schema: json!({ "type": "object" }),
    }];

    let payload = chat_completions_payload(
        &request,
        false,
        ChatTokenLimitField::MaxTokens,
        None,
        None,
        false,
    );

    assert!(payload.get("temperature").is_none());
    assert_eq!(payload["max_tokens"], 128);
    assert_eq!(payload["response_format"]["type"], "json_schema");
    assert_eq!(payload["response_format"]["json_schema"]["strict"], false);
    assert_eq!(payload["tool_choice"], "auto");
    assert_eq!(payload["messages"][0]["role"], "system");
}

#[test]
fn structured_output_mode_selects_strict_compatible_or_prompt_transport() {
    let mut request = sample_request();
    request.response_schema = Some(json!({
        "type": "object",
        "additionalProperties": false,
        "properties": { "answer": { "type": "string" } },
        "required": ["answer"]
    }));
    let auto = chat_completions_payload(
        &request,
        false,
        ChatTokenLimitField::MaxCompletionTokens,
        None,
        None,
        false,
    );
    assert_eq!(auto["response_format"]["json_schema"]["strict"], true);

    request.structured_output = StructuredOutputMode::NativeCompatible;
    let compatible = responses_payload(&request, None, None, false);
    assert_eq!(compatible["text"]["format"]["strict"], false);

    request.structured_output = StructuredOutputMode::Prompt;
    let prompt = chat_completions_payload(
        &request,
        false,
        ChatTokenLimitField::MaxCompletionTokens,
        None,
        None,
        false,
    );
    assert!(prompt.get("response_format").is_none());
    let anthropic = anthropic_payload(&request, None, None, None);
    assert!(anthropic.get("tool_choice").is_none());
}

#[test]
fn auto_matches_explicit_native_transport_or_fail_closed() {
    let strict_closed = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": { "answer": { "type": "string" } },
        "required": ["answer"]
    });
    let mut auto_req = sample_request();
    auto_req.temperature = None;
    auto_req.seed = None;
    auto_req.response_schema = Some(strict_closed.clone());
    auto_req.structured_output = StructuredOutputMode::Auto;
    let mut strict_req = auto_req.clone();
    strict_req.structured_output = StructuredOutputMode::NativeStrict;

    for api in [
        ApiFlavor::ChatCompletions,
        ApiFlavor::Responses,
        ApiFlavor::AnthropicMessages,
    ] {
        validate_chat_request(&auto_req, api).expect("auto strict-closed should validate");
        validate_chat_request(&strict_req, api).expect("explicit strict-closed should validate");
    }
    assert_eq!(
        native_response_schema(&auto_req),
        native_response_schema(&strict_req),
        "auto must select the same native transport as explicit"
    );
    assert_eq!(
        native_response_schema(&auto_req),
        Some((&strict_closed, true))
    );
    assert_eq!(
        chat_completions_payload(
            &auto_req,
            false,
            ChatTokenLimitField::MaxCompletionTokens,
            None,
            None,
            false,
        )["response_format"],
        chat_completions_payload(
            &strict_req,
            false,
            ChatTokenLimitField::MaxCompletionTokens,
            None,
            None,
            false,
        )["response_format"]
    );
    assert_eq!(
        responses_payload(&auto_req, None, None, false)["text"],
        responses_payload(&strict_req, None, None, false)["text"]
    );
    let auto_anthropic = anthropic_payload(&auto_req, None, None, None);
    let strict_anthropic = anthropic_payload(&strict_req, None, None, None);
    assert_eq!(auto_anthropic["tools"], strict_anthropic["tools"]);
    assert_eq!(
        auto_anthropic["tool_choice"],
        strict_anthropic["tool_choice"]
    );
    assert_eq!(auto_anthropic["tool_choice"]["name"], "response");

    // Native-incompatible schema: auto falls back to prompt while explicit
    // fails closed before transport.
    let open_schema = json!({
        "type": "object",
        "anyOf": [{ "type": "object", "additionalProperties": false }]
    });
    let mut auto_open = sample_request();
    auto_open.temperature = None;
    auto_open.seed = None;
    auto_open.response_schema = Some(open_schema.clone());
    auto_open.structured_output = StructuredOutputMode::Auto;
    let mut strict_open = auto_open.clone();
    strict_open.structured_output = StructuredOutputMode::NativeStrict;

    validate_chat_request(&auto_open, ApiFlavor::ChatCompletions)
        .expect("auto must fall back to prompt validation for incompatible schema");
    assert!(
        native_response_schema(&auto_open).is_none(),
        "auto must not select native transport for incompatible schema"
    );
    assert!(
        chat_completions_payload(
            &auto_open,
            false,
            ChatTokenLimitField::MaxCompletionTokens,
            None,
            None,
            false,
        )
        .get("response_format")
        .is_none()
    );
    assert!(
        anthropic_payload(&auto_open, None, None, None)["tools"]
            .as_array()
            .is_none_or(|tools| tools.iter().all(|tool| tool["name"] != "response"))
    );
    let error = validate_chat_request(&strict_open, ApiFlavor::ChatCompletions)
        .expect_err("explicit native_strict must reject incompatible schema");
    assert!(
        error.to_string().contains("unsupported keywords")
            || error.to_string().contains("fully closed"),
        "{error}"
    );

    // Anthropic owns tool_choice on both paths.
    for mode in [
        StructuredOutputMode::Auto,
        StructuredOutputMode::NativeStrict,
    ] {
        let mut owned = sample_request();
        owned.temperature = None;
        owned.seed = None;
        owned.response_schema = Some(strict_closed.clone());
        owned.structured_output = mode;
        owned.tools = vec![ToolSpec {
            name: "lookup".into(),
            description: "lookup".into(),
            input_schema: json!({ "type": "object" }),
        }];
        owned.tool_choice = Some(ToolChoice::required());
        let error = validate_chat_request(&owned, ApiFlavor::AnthropicMessages)
            .expect_err("Anthropic must own tool_choice on every native path");
        assert!(error.to_string().contains("owns tool_choice"), "{error}");
    }
}

#[test]
fn provider_boundary_rejects_native_schema_without_capability() {
    let mut request = sample_request();
    request.response_schema = Some(json!({
        "type": "object",
        "properties": {},
        "additionalProperties": false
    }));
    request.structured_output = StructuredOutputMode::Auto;

    let error = validate_structured_output_capabilities(
        &request,
        ApiFlavor::ChatCompletions,
        &Capabilities::default(),
    )
    .expect_err("native transport must require the provider capability");
    assert!(error.to_string().contains("native structured output"));

    request.structured_output = StructuredOutputMode::Prompt;
    validate_structured_output_capabilities(
        &request,
        ApiFlavor::ChatCompletions,
        &Capabilities::default(),
    )
    .expect("prompt mode must remain available without native support");
}

#[test]
fn provider_boundary_rejects_reserved_and_invalid_tool_schemas() {
    let mut request = sample_request();
    request.tools = vec![ToolSpec {
        name: "response".into(),
        description: "reserved".into(),
        input_schema: json!({ "type": "object" }),
    }];
    let error = validate_chat_request(&request, ApiFlavor::ChatCompletions)
        .expect_err("reserved tool name must fail");
    assert!(error.to_string().contains("reserved"));

    request.tools[0].name = "broken".into();
    request.tools[0].input_schema = json!({ "type": "object", "required": "value" });
    let error = validate_chat_request(&request, ApiFlavor::ChatCompletions)
        .expect_err("invalid tool schema must fail");
    assert!(error.to_string().contains("input_schema is invalid"));

    request.tools[0].input_schema = json!({
        "type": "object",
        "properties": { "value": { "$dynamicRef": "https://example.invalid/schema.json" } }
    });
    let error = validate_chat_request(&request, ApiFlavor::ChatCompletions)
        .expect_err("external tool schema reference must fail");
    assert!(error.to_string().contains("external reference"));
}

#[test]
fn anthropic_rejects_top_level_union_tool_schemas() {
    for keyword in ["anyOf", "oneOf", "allOf"] {
        let mut request = sample_request();
        request.tools = vec![ToolSpec {
            name: "union_tool".into(),
            description: "union".into(),
            input_schema: json!({
                "type": "object",
                "properties": { "value": { "type": "string" } },
                keyword: [{ "type": "string" }]
            }),
        }];
        let error = validate_chat_request(&request, ApiFlavor::AnthropicMessages)
            .expect_err("Anthropic must reject top-level unions fail-closed");
        assert!(
            error.to_string().contains(keyword),
            "{error} missing {keyword}"
        );
        validate_chat_request(&request, ApiFlavor::ChatCompletions)
            .expect("other APIs still accept the same schema");
    }
}

#[test]
fn documents_nested_anyof_with_siblings_forwarded_openai_compatible() {
    // Minimal opencode/Gemini shape: a nested array carrying `anyOf` alongside
    // `description`/`items` siblings. This pins the current fail-open forwarding
    // on the OpenAI-compatible path; a Gemini-backed endpoint rejects it
    // (`any_of` must be the only field). No silent rewrite: the payload must
    // forward the schema verbatim until a networked probe decides fail-closed
    // vs provider-scoped guidance.
    let input_schema = json!({
        "type": "object",
        "properties": {
            "comments": {
                "type": "array",
                "description": "review comments",
                "items": { "type": "string" },
                "anyOf": [
                    { "type": "string" },
                    { "type": "array", "items": { "type": "string" } }
                ]
            }
        }
    });
    assert!(
        Capabilities::default()
            .native_schema_syntax(&input_schema)
            .is_some(),
        "nested anyOf-with-siblings still passes the native syntax gate"
    );
    for api in [ApiFlavor::ChatCompletions, ApiFlavor::Responses] {
        let mut request = sample_request();
        request.temperature = None;
        request.seed = None;
        request.tools = vec![ToolSpec {
            name: "review".into(),
            description: "review".into(),
            input_schema: input_schema.clone(),
        }];
        validate_chat_request(&request, api)
            .expect("nested anyOf-with-siblings is currently forwarded fail-open");
        let forwarded = openai_tool(&request.tools[0]);
        assert_eq!(
            forwarded["function"]["parameters"]["properties"]["comments"]["anyOf"],
            input_schema["properties"]["comments"]["anyOf"],
            "forwarding must stay verbatim, never silently strip siblings"
        );
    }
}

#[test]
fn native_schema_compatibility_rejects_unsupported_keywords_and_external_refs() {
    let supported = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "answer": { "type": "string", "pattern": "^[a-z]+$" },
            "score": { "type": "number", "minimum": 0, "maximum": 1 },
            "tags": {
                "type": "array",
                "minItems": 1,
                "maxItems": 3,
                "items": { "type": "string" }
            }
        },
        "required": ["answer", "score", "tags"]
    });
    assert!(native_schema_compatible(&supported));
    assert!(strict_schema_compatible(&supported));

    for schema in [
        json!({ "type": "array", "items": { "type": "string" } }),
        json!({ "type": "object", "properties": { "answer": { "type": "string", "minLength": 1 } } }),
        json!({ "type": "object", "properties": { "answer": { "$ref": "https://example.invalid/schema.json" } } }),
        json!({ "type": "object", "properties": { "answer": { "$ref": "#/$defs/missing" } } }),
        json!({ "type": "object", "properties": { "answer": { "type": "string", "minimum": 1 } } }),
        json!({ "type": "object", "properties": { "answer": { "properties": {} } } }),
        json!({ "type": "object", "properties": [] }),
        json!({ "type": "object", "properties": {}, "required": "answer" }),
        json!({ "type": "object", "anyOf": [{ "type": "object" }] }),
    ] {
        assert!(!native_schema_compatible(&schema), "{schema}");
        assert!(!strict_schema_compatible(&schema), "{schema}");
    }
}

#[tokio::test]
async fn fake_provider_schema_response_uses_an_explicit_default() {
    let schema = json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["summary"],
        "properties": {
            "summary": { "type": "string", "minLength": 1 }
        },
        "default": { "summary": "bounded specialist result" }
    });
    let mut request = sample_request();
    request.response_schema = Some(schema);
    request.structured_output = StructuredOutputMode::Prompt;
    let response = FakeLlmProvider
        .complete(request)
        .await
        .expect("fake provider should complete");
    assert!(matches!(
        &response.content[0],
        ChatContent::Text(text) if text == r#"{"summary":"bounded specialist result"}"#
    ));
}

#[test]
fn multimodal_parts_map_to_provider_native_payloads() {
    let mut request = sample_request();
    request.messages = vec![ChatMessage::with_parts(
        "user",
        vec![
            ChatContentPart::Text {
                text: "inspect".into(),
            },
            ChatContentPart::InputImage {
                media_type: "image/png".into(),
                data: "aGVsbG8=".into(),
                detail: Some(ImageDetail::High),
            },
            ChatContentPart::InputFile {
                media_type: "application/pdf".into(),
                data: "cGRm".into(),
                filename: "input.pdf".into(),
            },
        ],
    )];
    let chat = chat_completions_payload(
        &request,
        true,
        ChatTokenLimitField::MaxTokens,
        None,
        None,
        false,
    );
    assert_eq!(chat["messages"][1]["content"][1]["type"], "image_url");
    assert_eq!(
        chat["messages"][1]["content"][1]["image_url"]["url"],
        "data:image/png;base64,aGVsbG8="
    );
    let responses = responses_payload(&request, None, None, false);
    assert_eq!(responses["input"][1]["content"][2]["type"], "input_file");
    assert_eq!(responses["input"][1]["content"][2]["filename"], "input.pdf");
    let anthropic = anthropic_payload(&request, None, None, None);
    assert_eq!(anthropic["messages"][0]["content"][1]["type"], "image");
    assert_eq!(
        anthropic["messages"][0]["content"][2]["source"]["media_type"],
        "application/pdf"
    );
}

#[test]
fn provider_payloads_map_explicit_invocation_policy() {
    let mut request = sample_request();
    request.temperature = None;
    request.top_p = Some(0.25);
    request.stop_sequences = vec!["END".into()];
    request.tools = vec![ToolSpec {
        name: "lookup".into(),
        description: "Look up a value".into(),
        input_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {}
        }),
    }];
    request.tool_choice = Some(ToolChoice::required());
    request.parallel_tool_calls = Some(false);
    request.verbosity = Some(ResponseVerbosity::High);

    validate_chat_request(&request, ApiFlavor::ChatCompletions)
        .expect("portable request policy should validate");
    let chat = chat_completions_payload(
        &request,
        true,
        ChatTokenLimitField::MaxTokens,
        None,
        None,
        false,
    );
    assert_eq!(chat["top_p"], 0.25);
    assert_eq!(chat["stop"], json!(["END"]));
    assert_eq!(chat["tool_choice"], "required");
    assert_eq!(chat["parallel_tool_calls"], false);

    let responses = responses_payload(&request, None, None, false);
    assert_eq!(responses["top_p"], 0.25);
    assert!(responses.get("stop").is_none());
    assert_eq!(responses["tool_choice"], "required");
    assert_eq!(responses["parallel_tool_calls"], false);
    assert_eq!(responses["text"]["verbosity"], "high");

    let anthropic = anthropic_payload(&request, None, None, None);
    assert_eq!(anthropic["top_p"], 0.25);
    assert_eq!(anthropic["stop_sequences"], json!(["END"]));
    assert_eq!(anthropic["tool_choice"]["type"], "any");
    assert_eq!(anthropic["tool_choice"]["disable_parallel_tool_use"], true);

    request.tool_choice = Some(ToolChoice::Tool {
        tool: "lookup".into(),
    });
    assert_eq!(
        chat_completions_payload(
            &request,
            true,
            ChatTokenLimitField::MaxTokens,
            None,
            None,
            false
        )["tool_choice"]["function"]["name"],
        "lookup"
    );
    assert_eq!(
        responses_payload(&request, None, None, false)["tool_choice"]["name"],
        "lookup"
    );
    assert_eq!(
        anthropic_payload(&request, None, None, None)["tool_choice"]["name"],
        "lookup"
    );
}

#[test]
fn responses_payload_keeps_verbosity_alongside_native_schema_format() {
    let schema = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": { "answer": { "type": "string" } },
        "required": ["answer"]
    });

    // Verbosity-only keeps the text object without a format key.
    let mut verbose_only = sample_request();
    verbose_only.verbosity = Some(ResponseVerbosity::Low);
    let payload = responses_payload(&verbose_only, None, None, false);
    assert_eq!(payload["text"]["verbosity"], "low");
    assert!(payload["text"].get("format").is_none());

    // Schema-only keeps the format object without a verbosity key.
    let mut schema_only = sample_request();
    schema_only.response_schema = Some(schema.clone());
    schema_only.structured_output = StructuredOutputMode::NativeStrict;
    let payload = responses_payload(&schema_only, None, None, false);
    assert_eq!(payload["text"]["format"]["type"], "json_schema");
    assert!(payload["text"]["format"]["strict"].as_bool().unwrap());
    assert!(payload["text"].get("verbosity").is_none());

    // The combination keeps both: verbosity must survive the format branch.
    let mut combined = schema_only.clone();
    combined.verbosity = Some(ResponseVerbosity::Low);
    let payload = responses_payload(&combined, None, None, false);
    assert_eq!(payload["text"]["verbosity"], "low");
    assert_eq!(payload["text"]["format"]["type"], "json_schema");
    assert_eq!(payload["text"]["format"]["schema"], schema);
}

#[test]
fn invocation_policy_rejects_conflicts_and_tool_controls_without_tools() {
    let mut request = sample_request();
    request.top_p = Some(0.5);
    assert!(
        validate_chat_request(&request, ApiFlavor::ChatCompletions)
            .unwrap_err()
            .to_string()
            .contains("mutually exclusive")
    );

    request.top_p = None;
    request.tool_choice = Some(ToolChoice::required());
    assert!(
        validate_chat_request(&request, ApiFlavor::ChatCompletions)
            .unwrap_err()
            .to_string()
            .contains("require at least one tool")
    );
}

#[tokio::test]
async fn chat_stream_accumulates_text_deltas_and_usage() {
    let (events, mut receiver) = mpsc::channel(4);
    let mut accumulator = ChatCompletionAccumulator::default();
    accumulator
        .ingest(
            &json!({"choices":[{"delta":{"content":"hel"},"finish_reason":null}]}),
            &events,
        )
        .await
        .unwrap();
    accumulator
        .ingest(
            &json!({
                "choices":[{"delta":{"content":"lo"},"finish_reason":"stop"}],
                "usage":{"prompt_tokens":2,"completion_tokens":1}
            }),
            &events,
        )
        .await
        .unwrap();
    let response = accumulator.finish().unwrap();
    assert!(matches!(&response.content[0], ChatContent::Text(text) if text == "hello"));
    assert_eq!(response.usage.input, 2);
    assert!(
        matches!(receiver.try_recv(), Ok(ChatStreamEvent::TextDelta { text }) if text == "hel")
    );
    assert!(matches!(receiver.try_recv(), Ok(ChatStreamEvent::TextDelta { text }) if text == "lo"));
}

#[tokio::test]
async fn chat_stream_refusal_deltas_classify_as_refusal() {
    // Refusal text with finish_reason="stop" must not become EndTurn: the
    // direct parser gives nonempty refusal precedence as Refusal.
    let direct = parse_chat_completions_response(json!({
        "choices": [{
            "message": { "content": null, "refusal": "Cannot comply" },
            "finish_reason": "stop"
        }],
        "usage": { "prompt_tokens": 10, "completion_tokens": 3 }
    }))
    .expect("direct refusal should parse");
    assert_eq!(direct.stop, StopReason::Refusal);

    // Split refusal across deltas still classifies, with identical content
    // and usage to the direct parse.
    let (events, _receiver) = mpsc::channel(8);
    let mut accumulator = ChatCompletionAccumulator::default();
    for (text, refusal, finish) in [
        (Some("Cannot "), Some(""), None),
        (Some(""), Some("comply"), Some("stop")),
    ] {
        let mut delta = serde_json::Map::new();
        if let Some(text) = text {
            delta.insert("content".into(), json!(text));
        }
        if let Some(refusal) = refusal {
            delta.insert("refusal".into(), json!(refusal));
        }
        let mut choice = serde_json::Map::new();
        choice.insert("delta".into(), Value::Object(delta));
        choice.insert(
            "finish_reason".into(),
            finish.map_or(Value::Null, |s: &str| json!(s)),
        );
        accumulator
            .ingest(
                &json!({
                    "choices": [choice],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 3}
                }),
                &events,
            )
            .await
            .unwrap();
    }
    let streamed = accumulator.finish().expect("refusal stream should finish");
    assert_eq!(streamed.stop, StopReason::Refusal);
    assert_eq!(streamed.stop, direct.stop);
    assert_eq!(streamed.usage.input, direct.usage.input);
    assert_eq!(streamed.usage.output, direct.usage.output);
    assert!(matches!(&streamed.content[0], ChatContent::Text(text) if text == "Cannot comply"));

    // Plain text with finish stop stays EndTurn: the flag must not leak.
    let (events, _receiver) = mpsc::channel(4);
    let mut accumulator = ChatCompletionAccumulator::default();
    accumulator
        .ingest(
            &json!({
                "choices": [{"delta": {"content": "hello"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 2, "completion_tokens": 1}
            }),
            &events,
        )
        .await
        .unwrap();
    assert_eq!(
        accumulator
            .finish()
            .expect("clean stream should finish")
            .stop,
        StopReason::EndTurn
    );
}

#[tokio::test]
async fn chat_stream_rejects_malformed_usage_with_direct_parity() {
    // Malformed required counts must fail on both paths instead of the
    // stream journaling fabricated zeros.
    for usage in [
        json!({}),
        json!({"prompt_tokens": -1, "completion_tokens": "bad"}),
        json!({"prompt_tokens": 10}),
    ] {
        let direct = parse_chat_completions_response(json!({
            "choices": [{
                "message": { "content": "hello" },
                "finish_reason": "stop"
            }],
            "usage": usage.clone()
        }));
        assert!(
            direct.is_err(),
            "direct parser must reject malformed usage {usage}"
        );
        let (events, _receiver) = mpsc::channel(4);
        let mut accumulator = ChatCompletionAccumulator::default();
        accumulator
            .ingest(
                &json!({
                    "choices": [{"delta": {"content": "hello"}, "finish_reason": "stop"}],
                    "usage": usage
                }),
                &events,
            )
            .await
            .unwrap();
        let error = accumulator
            .finish()
            .expect_err("stream must reject malformed usage {usage}");
        assert!(error.to_string().contains("usage"), "{error}");
    }
    // Valid zero counts stay accepted on both paths: required means
    // present integers, not nonzero.
    let direct = parse_chat_completions_response(json!({
        "choices": [{
            "message": { "content": "hello" },
            "finish_reason": "stop"
        }],
        "usage": { "prompt_tokens": 0, "completion_tokens": 0 }
    }))
    .expect("direct parser must accept explicit zeros");
    assert_eq!(direct.usage.input, 0);
    let (events, _receiver) = mpsc::channel(4);
    let mut accumulator = ChatCompletionAccumulator::default();
    accumulator
        .ingest(
            &json!({
                "choices": [{"delta": {"content": "hello"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 0, "completion_tokens": 0}
            }),
            &events,
        )
        .await
        .unwrap();
    let streamed = accumulator
        .finish()
        .expect("stream must accept explicit zeros");
    assert_eq!(streamed.usage.input, 0);
    assert_eq!(streamed.usage.output, 0);
}

#[tokio::test]
async fn anthropic_stream_requires_input_usage_with_direct_parity() {
    // No message_start: input usage is missing and must fail like the
    // direct parser instead of journaling zero.
    let direct = parse_anthropic_response(json!({
        "content": [{ "type": "text", "text": "hello" }],
        "stop_reason": "end_turn",
        "usage": { "output_tokens": 2 }
    }));
    assert!(
        direct.is_err(),
        "direct parser must reject missing input usage"
    );
    let (events, _receiver) = mpsc::channel(4);
    let mut accumulator = AnthropicAccumulator::default();
    // Text plus stop so only the missing input usage can fail finish.
    accumulator
        .ingest(
            &json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": { "type": "text_delta", "text": "hello" }
            }),
            &events,
        )
        .await
        .unwrap();
    accumulator
        .ingest(
            &json!({
                "type": "message_delta",
                "delta": { "stop_reason": "end_turn" },
                "usage": { "output_tokens": 2 }
            }),
            &events,
        )
        .await
        .unwrap();
    let error = accumulator
        .finish()
        .expect_err("stream must reject missing input usage");
    assert!(error.to_string().contains("input usage"), "{error}");
}

#[tokio::test]
async fn circuit_breaker_opens_after_declared_failures() {
    let mut spec = spec_with_base_url("guarded", "http://127.0.0.1:1/v1/");
    spec.circuit_breaker_failures = Some(2);
    let provider = HttpProvider::from_spec(spec);
    for _ in 0..2 {
        provider.record_request_result::<()>(&Err(LlmError {
            message: "unavailable".into(),
            kind: LlmErrorKind::HttpStatus(503),
            ..Default::default()
        }));
    }
    let error = provider
        .acquire_request_slot()
        .await
        .expect_err("open circuit must reject without issuing a request");
    assert_eq!(error.kind, LlmErrorKind::CircuitOpen);
}

#[test]
fn chat_completions_payload_maps_reasoning_effort_and_completion_limit() {
    let mut request = sample_request();
    request.temperature = None;
    request.seed = None;
    request.reasoning_effort = Some(ReasoningEffort::High);

    let payload = chat_completions_payload(
        &request,
        false,
        ChatTokenLimitField::MaxCompletionTokens,
        None,
        None,
        false,
    );

    assert_eq!(payload["reasoning_effort"], "high");
    assert_eq!(payload["max_completion_tokens"], 128);
    assert!(payload.get("max_tokens").is_none());
}

#[test]
fn responses_payload_maps_reasoning_effort() {
    let mut request = sample_request();
    request.temperature = None;
    request.seed = None;
    request.reasoning_effort = Some(ReasoningEffort::Max);

    let payload = responses_payload(&request, None, None, false);

    assert_eq!(payload["reasoning"]["effort"], "max");
    assert_eq!(payload["max_output_tokens"], 128);
    assert_eq!(payload["store"], false);
}

#[tokio::test]
async fn responses_only_return_answer_text() {
    let draft = r#"{"answer":false}"#;
    let answer = r#"{"answer":true}"#;
    let message = |text: &str| {
        json!({
            "type": "message", "content": [{"type": "output_text", "text": text}]
        })
    };
    let mut commentary = message(draft);
    commentary["phase"] = json!("commentary");
    let mut final_message = message(answer);
    final_message["phase"] = json!("final_answer");
    let mut legacy = message(answer);
    legacy["phase"] = Value::Null;
    for (output, accepted) in [
        (json!([commentary, final_message]), true),
        (json!([message(answer)]), true),
        (json!([legacy]), true),
        (json!([commentary]), false),
        (
            json!([{"type":"message", "phase":"unknown", "content":[{"type":"text", "text":draft}]}]),
            false,
        ),
    ] {
        let terminal = json!({
            "status": "completed", "output": output, "output_text": draft,
            "usage": { "input_tokens": 7, "output_tokens": 2 }
        });
        let billing = WebSearchBilling::Unknown;
        let direct = parse_responses_response(terminal.clone(), false, billing);
        let (events, _receiver) = mpsc::channel(4);
        let mut stream = HttpStreamAccumulator::new(ApiFlavor::Responses, false, billing).unwrap();
        stream
            .ingest(
                json!({"type":"response.output_text.delta", "delta":draft}),
                &events,
            )
            .await
            .unwrap();
        let streamed = stream
            .ingest(
                json!({"type":"response.completed", "response":terminal}),
                &events,
            )
            .await
            .map(Option::unwrap);
        for result in [direct, streamed] {
            if !accepted {
                assert!(result.is_err());
                continue;
            }
            let response = result.unwrap();
            assert_eq!((response.usage.input, response.usage.output), (7, 2));
            assert_eq!(response.stop, StopReason::EndTurn);
            assert!(
                matches!(response.content.as_slice(), [ChatContent::Text(text)] if text == answer)
            );
        }
    }
}

#[test]
fn parses_responses_function_call() {
    let response = parse_responses_response(
        json!({
            "status": "completed",
            "output": [{
                "type": "function_call",
                "call_id": "call_1",
                "name": "write_draft",
                "arguments": "{\"path\":\"drafts/result.txt\",\"content\":\"ok\"}"
            }],
            "usage": { "input_tokens": 9, "output_tokens": 3 }
        }),
        false,
        WebSearchBilling::Unknown,
    )
    .expect("response should parse");

    assert!(matches!(response.stop, StopReason::ToolUse));
    assert!(response.provider_state.is_some());
    match &response.content[0] {
        ChatContent::ToolCall { id, name, args } => {
            assert_eq!(id, "call_1");
            assert_eq!(name, "write_draft");
            assert_eq!(args["content"], "ok");
        }
        other => panic!("expected tool call, got {other:?}"),
    }
}

#[test]
fn response_parsers_report_reasoning_tokens_as_output_detail() {
    let chat = parse_chat_completions_response(json!({
        "choices": [{ "message": { "content": "ok" }, "finish_reason": "stop" }],
        "usage": {
            "prompt_tokens": 3,
            "completion_tokens": 11,
            "completion_tokens_details": { "reasoning_tokens": 7 }
        }
    }))
    .expect("chat response should parse");
    assert_eq!(chat.usage.output, 11);
    assert_eq!(chat.usage.reasoning, 7);

    let responses = parse_responses_response(
        json!({
            "status": "completed",
            "output": [{
                "type": "message",
                "content": [{ "type": "output_text", "text": "ok" }]
            }],
            "usage": {
                "input_tokens": 3,
                "output_tokens": 11,
                "output_tokens_details": { "reasoning_tokens": 7 }
            }
        }),
        false,
        WebSearchBilling::Unknown,
    )
    .expect("Responses API response should parse");
    assert_eq!(responses.usage.output, 11);
    assert_eq!(responses.usage.reasoning, 7);
}

#[test]
fn response_parsers_report_cached_input_tokens() {
    let chat = parse_chat_completions_response(json!({
        "choices": [{ "message": { "content": "ok" }, "finish_reason": "stop" }],
        "usage": {
            "prompt_tokens": 100,
            "completion_tokens": 10,
            "prompt_tokens_details": { "cached_tokens": 40 }
        }
    }))
    .expect("chat response should parse");
    assert_eq!(chat.usage.input, 100);
    assert_eq!(chat.usage.cached_input, 40);

    let responses = parse_responses_response(
        json!({
            "status": "completed",
            "output": [{
                "type": "message",
                "content": [{ "type": "output_text", "text": "ok" }]
            }],
            "usage": {
                "input_tokens": 100,
                "output_tokens": 10,
                "input_tokens_details": { "cached_tokens": 25 }
            }
        }),
        false,
        WebSearchBilling::Unknown,
    )
    .expect("Responses API response should parse");
    assert_eq!(responses.usage.input, 100);
    assert_eq!(responses.usage.cached_input, 25);

    let anthropic = parse_anthropic_response(json!({
        "content": [{ "type": "text", "text": "hello" }],
        "stop_reason": "end_turn",
        "usage": {
            "input_tokens": 100,
            "output_tokens": 10,
            "cache_read_input_tokens": 60,
            "cache_creation_input_tokens": 5
        }
    }))
    .expect("Anthropic response should parse");
    assert_eq!(anthropic.usage.input, 165);
    assert_eq!(anthropic.usage.cache_creation_input, 5);
    assert_eq!(anthropic.usage.cached_input, 60);
}

#[test]
fn anthropic_payload_forces_response_tool_choice() {
    let mut request = sample_request();
    request.response_schema = Some(json!({ "type": "object" }));

    let payload = anthropic_payload(&request, None, None, None);

    assert_eq!(payload["tool_choice"]["name"], "response");
    assert_eq!(payload["system"], "system");
    assert!(
        payload["tools"]
            .as_array()
            .expect("tools")
            .iter()
            .any(|tool| tool["name"] == "response")
    );
}

#[test]
fn parses_anthropic_text_response() {
    let response = parse_anthropic_response(json!({
        "content": [{ "type": "text", "text": "hello" }],
        "stop_reason": "end_turn",
        "usage": { "input_tokens": 5, "output_tokens": 2 }
    }))
    .expect("response should parse");

    assert_eq!(response.usage.input, 5);
    assert_eq!(response.usage.output, 2);
    assert!(matches!(response.stop, StopReason::EndTurn));
    assert!(matches!(&response.content[0], ChatContent::Text(text) if text == "hello"));
}

#[test]
fn parses_anthropic_tool_use_response() {
    let response = parse_anthropic_response(json!({
        "content": [{
            "type": "tool_use",
            "id": "toolu_1",
            "name": "write_file",
            "input": { "path": "out.txt", "content": "ok" }
        }],
        "stop_reason": "tool_use",
        "usage": { "input_tokens": 8, "output_tokens": 3 }
    }))
    .expect("response should parse");

    assert!(matches!(response.stop, StopReason::ToolUse));
    match &response.content[0] {
        ChatContent::ToolCall { id, name, args } => {
            assert_eq!(id, "toolu_1");
            assert_eq!(name, "write_file");
            assert_eq!(args["path"], "out.txt");
        }
        other => panic!("expected tool call, got {other:?}"),
    }
}

#[test]
fn parses_anthropic_schema_tool_as_text() {
    let response = parse_anthropic_response(json!({
        "content": [{
            "type": "tool_use",
            "id": "toolu_schema",
            "name": "response",
            "input": { "title": "structured" }
        }],
        "stop_reason": "tool_use",
        "usage": { "input_tokens": 8, "output_tokens": 3 }
    }))
    .expect("response should parse");

    assert!(
        matches!(&response.content[0], ChatContent::Text(text) if text == "{\"title\":\"structured\"}")
    );
    assert_eq!(response.stop, StopReason::EndTurn);
}

#[tokio::test]
async fn streams_anthropic_schema_tool_as_a_completed_structured_response() {
    let (events, _receiver) = mpsc::channel(4);
    let mut accumulator = AnthropicAccumulator::default();
    for event in [
        json!({
            "type": "message_start",
            "message": { "usage": { "input_tokens": 8 } }
        }),
        json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": {
                "type": "tool_use",
                "id": "toolu_schema",
                "name": "response"
            }
        }),
        json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {
                "type": "input_json_delta",
                "partial_json": "{\"title\":\"structured\"}"
            }
        }),
        json!({
            "type": "message_delta",
            "delta": { "stop_reason": "tool_use" },
            "usage": { "output_tokens": 3 }
        }),
    ] {
        accumulator
            .ingest(&event, &events)
            .await
            .expect("stream event should parse");
    }
    let response = accumulator.finish().expect("stream should finish");
    assert_eq!(response.stop, StopReason::EndTurn);
    assert!(
        matches!(&response.content[0], ChatContent::Text(text) if text == "{\"title\":\"structured\"}")
    );
}

#[tokio::test]
async fn responses_stream_treats_incomplete_as_terminal() {
    for (reason, expected) in [
        ("max_output_tokens", StopReason::MaxTokens),
        ("content_filter", StopReason::Refusal),
    ] {
        let terminal = json!({
            "status": "incomplete",
            "incomplete_details": { "reason": reason },
            "output": [{
                "type": "message",
                "content": [{ "type": "output_text", "text": "partial" }]
            }],
            "usage": { "input_tokens": 10, "output_tokens": 5 }
        });
        let direct = parse_responses_response(terminal.clone(), false, WebSearchBilling::Unknown)
            .expect("direct incomplete should parse");
        assert_eq!(direct.stop, expected);
        let (events, _receiver) = mpsc::channel(4);
        let mut accumulator =
            HttpStreamAccumulator::new(ApiFlavor::Responses, false, WebSearchBilling::Unknown)
                .expect("responses accumulator should build");
        let streamed = accumulator
            .ingest(
                json!({ "type": "response.incomplete", "response": terminal }),
                &events,
            )
            .await
            .expect("incomplete should ingest")
            .expect("incomplete is a terminal response");
        assert_eq!(streamed.stop, direct.stop);
        assert_eq!(streamed.usage.input, 10);
        assert_eq!(streamed.usage.output, 5);
        assert_eq!(streamed.content.len(), direct.content.len());
    }
}

#[tokio::test]
async fn responses_stream_rejects_unknown_incomplete_and_missing_terminal() {
    let terminal = |reason: &str| {
        json!({
            "status": "incomplete",
            "incomplete_details": { "reason": reason },
            "output": [{
                "type": "message",
                "content": [{ "type": "output_text", "text": "partial" }]
            }],
            "usage": { "input_tokens": 1, "output_tokens": 1 }
        })
    };
    let (events, _receiver) = mpsc::channel(4);
    // Unknown incomplete reasons stay rejected, even on the stream path.
    let mut accumulator =
        HttpStreamAccumulator::new(ApiFlavor::Responses, false, WebSearchBilling::Unknown)
            .expect("responses accumulator should build");
    assert!(
        accumulator
            .ingest(
                json!({ "type": "response.incomplete", "response": terminal("max_messages") }),
                &events,
            )
            .await
            .is_err(),
        "unknown incomplete reason must fail"
    );
    // A terminal event without its response payload stays rejected.
    let mut accumulator =
        HttpStreamAccumulator::new(ApiFlavor::Responses, false, WebSearchBilling::Unknown)
            .expect("responses accumulator should build");
    let error = accumulator
        .ingest(json!({ "type": "response.incomplete" }), &events)
        .await
        .expect_err("missing response payload must fail");
    assert!(
        error.to_string().contains("did not include response"),
        "{error}"
    );
    // Failed events are never terminal: ignored, then finish reports the
    // missing terminal response.
    let mut accumulator =
        HttpStreamAccumulator::new(ApiFlavor::Responses, false, WebSearchBilling::Unknown)
            .expect("responses accumulator should build");
    assert!(
        accumulator
            .ingest(
                json!({ "type": "response.failed", "response": terminal("max_output_tokens") }),
                &events
            )
            .await
            .expect("failed must not error at ingest")
            .is_none(),
        "failed must not complete"
    );
    let error = accumulator
        .finish()
        .expect_err("missing terminal must fail");
    assert!(error.to_string().contains("terminal response"), "{error}");
}

#[test]
fn parses_responses_reasoning_only_incomplete_preserves_usage() {
    // Documented terminal with no visible output: reasoning consumed the
    // budget before any text or call was produced, while input and
    // reasoning costs were still incurred.
    for output in [
        json!([{ "type": "reasoning", "encrypted_content": "opaque" }]),
        json!([]),
    ] {
        let response = parse_responses_response(
            json!({
                "status": "incomplete",
                "incomplete_details": { "reason": "max_output_tokens" },
                "output": output,
                "usage": {
                    "input_tokens": 10,
                    "output_tokens": 5,
                    "output_tokens_details": { "reasoning_tokens": 5 }
                }
            }),
            false,
            WebSearchBilling::Unknown,
        )
        .expect("reasoning-only exhaustion should parse");
        assert!(response.content.is_empty());
        assert_eq!(response.stop, StopReason::MaxTokens);
        assert_eq!(response.usage.input, 10);
        assert_eq!(response.usage.output, 5);
        assert_eq!(response.usage.reasoning, 5);
    }
    // The allowance is narrow: contentless completed and unknown statuses
    // stay rejected even with usage present.
    for terminal in [
        json!({
            "status": "completed",
            "output": [],
            "usage": { "input_tokens": 10, "output_tokens": 5 }
        }),
        json!({
            "status": "incomplete",
            "incomplete_details": { "reason": "max_messages" },
            "output": [],
            "usage": { "input_tokens": 10, "output_tokens": 5 }
        }),
    ] {
        assert!(
            parse_responses_response(terminal, false, WebSearchBilling::Unknown).is_err(),
            "contentless responses outside max_output_tokens exhaustion must fail"
        );
    }
}

#[tokio::test]
async fn responses_stream_preserves_reasoning_only_incomplete_usage() {
    let terminal = json!({
        "status": "incomplete",
        "incomplete_details": { "reason": "max_output_tokens" },
        "output": [{ "type": "reasoning", "encrypted_content": "opaque" }],
        "usage": {
            "input_tokens": 10,
            "output_tokens": 5,
            "output_tokens_details": { "reasoning_tokens": 5 }
        }
    });
    let direct = parse_responses_response(terminal.clone(), false, WebSearchBilling::Unknown)
        .expect("direct reasoning-only exhaustion should parse");
    let (events, _receiver) = mpsc::channel(4);
    let mut accumulator =
        HttpStreamAccumulator::new(ApiFlavor::Responses, false, WebSearchBilling::Unknown)
            .expect("responses accumulator should build");
    let streamed = accumulator
        .ingest(
            json!({ "type": "response.incomplete", "response": terminal }),
            &events,
        )
        .await
        .expect("reasoning-only incomplete should ingest")
        .expect("reasoning-only incomplete is a terminal response");
    assert!(streamed.content.is_empty());
    assert_eq!(streamed.stop, StopReason::MaxTokens);
    assert_eq!(streamed.stop, direct.stop);
    assert_eq!(streamed.usage.input, 10);
    assert_eq!(streamed.usage.output, 5);
    assert_eq!(streamed.usage.reasoning, 5);
}

#[test]
fn interpolates_environment_placeholders() {
    if env_process::isolated() {
        return;
    }
    // SAFETY: environment mutation is serialized with ENV_LOCK.
    let _guard = super::ENV_LOCK.blocking_lock();
    // SAFETY: lock held; unique variable name.
    unsafe { std::env::set_var("LLM_INTERP_TEST", "resolved") };
    let resolved =
        interpolate_env("https://host/{LLM_INTERP_TEST}/v1").expect("placeholder should resolve");
    assert_eq!(resolved, "https://host/resolved/v1");
    let error = interpolate_env("https://host/{LLM_MISSING_VARIABLE_XYZ}/v1").unwrap_err();
    assert!(error.contains("LLM_MISSING_VARIABLE_XYZ"), "{error}");
    let error = interpolate_env("https://host/{not-an-env}/v1").unwrap_err();
    assert!(error.contains("invalid environment placeholder"), "{error}");
}

fn spec_with_base_url(id: &str, base_url: &str) -> ProviderSpec {
    let capabilities = Capabilities {
        temperature: true,
        ..Capabilities::default()
    };
    ProviderSpec {
        web_search_billing: None,
        id: id.into(),
        api: ApiFlavor::ChatCompletions,
        api_version: None,
        sampling_removed_api_version: None,
        base_url: Some(base_url.into()),
        base_url_env: None,
        api_key_env: None,
        api_key_file_env: None,
        auth_header: None,
        capabilities,
        models: Vec::new(),
        models_discovery: None,
        catalog_id: None,
        path_template: None,
        query: BTreeMap::new(),
        timeout_seconds: None,
        retry_attempts: None,
        retry_policy: Default::default(),
        retry_base_backoff_ms: None,
        stream_retry_attempts: None,
        retry_rate_limit_floor_ms: None,
        retry_backoff_exponent_cap: None,
        chat_token_limit_field: None,
        prompt_cache_field: None,
        prompt_cache_retention: None,
        prompt_cache_explicit_mode: false,
        decision_input_wrapper: DecisionInputWrapper::None,
        decision_model_in_body: true,
        decision_response_wrapper: DecisionResponseWrapper::Auto,
        response_body_limit_bytes: None,
        max_concurrency: None,
        requests_per_minute: None,
        circuit_breaker_failures: None,
        circuit_breaker_cooldown_seconds: None,
    }
}

#[test]
fn endpoint_uses_flavor_default_path() {
    let provider = HttpProvider::from_spec(spec_with_base_url("x", "http://host/v1/"));
    assert_eq!(
        provider
            .endpoint_for("m")
            .expect("endpoint should be valid")
            .as_str(),
        "http://host/v1/chat/completions"
    );
}

#[test]
fn endpoint_supports_path_template_and_query_interpolation() {
    if env_process::isolated() {
        return;
    }
    let mut spec = spec_with_base_url("azure", "https://resource.example");
    spec.path_template = Some("openai/deployments/{model}/chat/completions".into());
    spec.query
        .insert("api-version".into(), "2024-10-21&unexpected=true".into());
    // SAFETY: environment mutation is serialized with ENV_LOCK; unique variable name.
    let _guard = super::ENV_LOCK.blocking_lock();
    // SAFETY: lock held.
    unsafe { std::env::remove_var("LLM_AZURE_VERSION_TEST") };

    let provider = HttpProvider::from_spec(spec);

    assert_eq!(
        provider
            .endpoint_for("deploy-1")
            .expect("endpoint should be valid")
            .as_str(),
        "https://resource.example/openai/deployments/deploy-1/chat/completions?api-version=2024-10-21%26unexpected%3Dtrue"
    );
}

#[test]
fn endpoint_expands_model_as_path_segments() {
    let mut spec = spec_with_base_url("x", "https://resource.example/v1");
    spec.path_template = Some("deployments/{model}/chat".into());
    let provider = HttpProvider::from_spec(spec);

    // `{model}` expands as segments so namespaced models such as
    // `typesafe/jev` address `.../run/typesafe/jev`. Delimiters that would
    // escape the path (`?`) stay encoded; empty, `.`, and `..` pieces fail.
    assert_eq!(
        provider
            .endpoint_for("deployment/with?delimiters")
            .expect("endpoint should be valid")
            .as_str(),
        "https://resource.example/v1/deployments/deployment/with%3Fdelimiters/chat"
    );
    assert_eq!(
        provider
            .endpoint_for("typesafe/jev")
            .expect("endpoint should be valid")
            .as_str(),
        "https://resource.example/v1/deployments/typesafe/jev/chat"
    );
    for unsafe_model in ["", "a//b", "a/./b", "a/../b", "/leading", "trailing/"] {
        assert!(
            provider.endpoint_for(unsafe_model).is_err(),
            "unsafe model `{unsafe_model}` must fail"
        );
    }
}

#[test]
fn provider_spec_debug_hides_configured_endpoint_and_query_values() {
    let mut spec = spec_with_base_url("debug", "https://api.example.test/private-base-path");
    spec.path_template = Some("private-path/{model}/chat".into());
    spec.query
        .insert("tenant".into(), "private-tenant-canary".into());
    spec.validate()
        .expect("generic static query values are valid provider settings");

    let debug = format!("{spec:?}");
    for private_value in [
        "api.example.test",
        "private-base-path",
        "private-path",
        "private-tenant-canary",
    ] {
        assert!(!debug.contains(private_value), "{debug}");
    }
    assert!(
        debug.contains("tenant"),
        "query names remain useful: {debug}"
    );
    assert_eq!(
        spec.base_url.as_deref(),
        Some("https://api.example.test/private-base-path")
    );
    assert_eq!(
        spec.path_template.as_deref(),
        Some("private-path/{model}/chat")
    );
    assert_eq!(spec.query["tenant"], "private-tenant-canary");
}

#[test]
fn query_rejects_credential_environment_placeholders() {
    for value in [
        "{PROVIDER_API_KEY_XYZ}",
        "{PROVIDER_KEY_XYZ}",
        "prefix-{PROVIDER_TOKEN_XYZ}",
        "{PROVIDER_SECRET_XYZ}",
        "{PROVIDER_PASSWORD_XYZ}",
        "{PROVIDER_AUTH_XYZ}",
        "{PROVIDER_CREDENTIAL_XYZ}",
    ] {
        let mut spec = spec_with_base_url("query-secret", "https://example.test/v1");
        spec.query.insert("version".into(), value.into());
        let error = ProvidersFile {
            default: None,
            provider: vec![spec],
            search_provider: vec![],
            mcp_server: vec![],
            public_mcp_server: None,
            catalog: None,
            operational_limits: None,
            subscription_auth: None,
        }
        .validate()
        .expect_err("credential query interpolation must be rejected");
        assert!(error.contains("must not interpolate credential"), "{error}");
    }

    let mut spec = spec_with_base_url("query-secret", "https://example.test/v1");
    spec.query.insert("api-key".into(), "literal".into());
    let error = spec
        .validate()
        .expect_err("credential-like query names must be rejected");
    assert!(error.contains("must not carry credentials"), "{error}");
}

#[test]
fn query_rejects_the_configured_credential_env_without_name_heuristics() {
    let mut spec = spec_with_base_url("query-secret", "https://example.test/v1");
    spec.api_key_env = Some("LLM_AUTH_XYZ".into());
    spec.query.insert("version".into(), "{LLM_AUTH_XYZ}".into());

    let error = spec
        .validate()
        .expect_err("the configured credential must not be interpolated");
    assert!(error.contains("LLM_AUTH_XYZ"), "{error}");
}

#[test]
fn query_allows_non_credential_environment_placeholders() {
    let mut spec = spec_with_base_url("query-version", "https://example.test/v1");
    spec.query
        .insert("api-version".into(), "{PROVIDER_API_VERSION_XYZ}".into());
    assert!(
        spec.validate().is_ok(),
        "version placeholders are not credentials"
    );
}

#[test]
fn credential_like_environment_names_use_token_boundaries() {
    for name in [
        "PROVIDER_APIKEY_XYZ",
        "PROVIDER_AUTH_XYZ",
        "PROVIDER_KEY_XYZ",
        "PROVIDER_PASSWORD_XYZ",
        "PROVIDER_TOKEN_XYZ",
    ] {
        assert!(
            credential_like_name(name),
            "{name} should be credential-like"
        );
    }
    for name in [
        "PROVIDER_API_VERSION_XYZ",
        "PROVIDER_AUTHORITY_XYZ",
        "PROVIDER_KEYBOARD_XYZ",
        "PROVIDER_PASSWORDLESS_XYZ",
        "PROVIDER_TOKENIZER_XYZ",
    ] {
        assert!(
            !credential_like_name(name),
            "{name} should not be classified as a credential"
        );
    }
}

#[test]
fn base_url_rejects_credential_environment_placeholders() {
    let mut spec = spec_with_base_url(
        "base-secret",
        "https://example.test/v1/{PROVIDER_API_KEY_XYZ}",
    );
    spec.api_key_env = None;
    let error = spec
        .validate()
        .expect_err("base URL must not interpolate credentials");
    assert!(error.contains("must not interpolate credential"), "{error}");
}

#[test]
fn base_url_rejects_userinfo_query_and_fragment() {
    for (base_url, expected) in [
        ("https://user:password@example.test/v1", "userinfo"),
        ("https://example.test/v1?api-version=1", "query"),
        ("https://example.test/v1#fragment", "fragment"),
    ] {
        let mut spec = spec_with_base_url("unsafe", base_url);
        spec.api_key_env = None;
        let provider = HttpProvider::from_spec(spec);
        let error = provider
            .configuration_error_for("unsafe")
            .expect("unsafe base URL should be rejected");
        assert!(error.contains(expected), "{error}");
        assert!(!error.contains("password"), "{error}");
    }
}

#[test]
fn credentialed_http_requires_https_except_for_loopback() {
    if env_process::isolated() {
        return;
    }
    let mut remote = spec_with_base_url("remote", "http://example.test/v1");
    remote.api_key_env = Some("LLM_HTTP_REMOTE_KEY_XYZ".into());
    let provider = HttpProvider::from_spec(remote);
    let error = provider
        .configuration_error_for("remote")
        .expect("remote credentialed HTTP should be rejected");
    assert!(error.contains("loopback"), "{error}");

    // SAFETY: environment mutation is serialized with ENV_LOCK.
    let _guard = super::ENV_LOCK.blocking_lock();
    // SAFETY: lock held; unique variable name.
    unsafe { std::env::set_var("LLM_HTTP_LOOPBACK_KEY_XYZ", "loopback-secret") };
    let mut loopback = spec_with_base_url("loopback", "http://127.0.0.7:8080/v1");
    loopback.api_key_env = Some("LLM_HTTP_LOOPBACK_KEY_XYZ".into());
    let provider = HttpProvider::from_spec(loopback);
    assert!(
        provider.configuration_error_for("loopback").is_none(),
        "loopback HTTP should be allowed"
    );
    // SAFETY: see above; restore the unique test variable.
    unsafe { std::env::remove_var("LLM_HTTP_LOOPBACK_KEY_XYZ") };
}

#[test]
fn credential_env_names_expose_names_without_values() {
    if env_process::isolated() {
        return;
    }
    // SAFETY: environment mutation is serialized with ENV_LOCK.
    let _guard = super::ENV_LOCK.blocking_lock();
    // SAFETY: lock held; unique variable name.
    unsafe { std::env::set_var("LLM_ENV_NAME_ONLY_XYZ", "do-not-expose") };
    let mut spec = spec_with_base_url("keyed", "https://example.test/v1");
    spec.api_key_env = Some("LLM_ENV_NAME_ONLY_XYZ".into());
    let provider = HttpProvider::from_spec(spec);
    assert_eq!(
        provider.credential_env_names(),
        vec!["LLM_ENV_NAME_ONLY_XYZ".to_owned()]
    );
    // SAFETY: see above; restore the unique test variable.
    unsafe { std::env::remove_var("LLM_ENV_NAME_ONLY_XYZ") };
}

#[tokio::test]
async fn redirects_are_not_followed() {
    let (base_url, server) = spawn_http_response(
        302,
        "upstream redirect body must stay private".into(),
        "Location: http://127.0.0.1:1/redirected\r\n".into(),
    );
    let provider = HttpProvider::from_spec(spec_with_base_url("redirect", &base_url));
    let mut request = sample_request();
    request.seed = None;

    let error = provider
        .complete(request)
        .await
        .expect_err("redirect responses must not be followed");
    assert_eq!(error.kind, LlmErrorKind::HttpStatus(302));
    assert!(!error.message.contains("upstream redirect body"));
    server.join().expect("test server should stop");
}

#[tokio::test]
async fn non_success_body_is_not_returned_in_error() {
    let (base_url, server) =
        spawn_http_response(401, "sensitive upstream error details".into(), "".into());
    let provider = HttpProvider::from_spec(spec_with_base_url("status", &base_url));
    let mut request = sample_request();
    request.seed = None;

    let error = provider
        .complete(request)
        .await
        .expect_err("non-success responses must fail");
    assert_eq!(error.kind, LlmErrorKind::HttpStatus(401));
    assert!(!error.message.contains("sensitive upstream error details"));
    server.join().expect("test server should stop");
}

#[tokio::test]
async fn reflected_credential_is_never_returned() {
    if env_process::isolated() {
        return;
    }
    let key = "test<reflected-credential-unique";
    // SAFETY: environment mutation is serialized with ENV_LOCK.
    let _guard = super::ENV_LOCK.lock().await;
    // SAFETY: lock held; unique variable name.
    unsafe { std::env::set_var("LLM_REFLECTION_KEY_XYZ", key) };
    let body = r#"{"choices":[{"message":{"content":"test\u003creflected-credential-unique"}}]}"#
        .to_string();
    let (base_url, server) = spawn_http_response(200, body, "".into());
    let mut spec = spec_with_base_url("reflection", &base_url);
    spec.api_key_env = Some("LLM_REFLECTION_KEY_XYZ".into());
    let provider = HttpProvider::from_spec(spec);
    let mut request = sample_request();
    request.seed = None;

    let error = provider
        .complete(request)
        .await
        .expect_err("a reflected credential must fail closed");
    assert!(!error.message.contains(key));
    assert!(error.message.contains("configured credential"));
    // SAFETY: see above; restore the unique test variable.
    unsafe { std::env::remove_var("LLM_REFLECTION_KEY_XYZ") };
    server.join().expect("test server should stop");
}

#[tokio::test]
async fn oversized_response_body_is_rejected_before_json_parsing() {
    let body = r#"{"oversized":"sensitive upstream body"}"#.to_string();
    let (base_url, server) = spawn_http_response(200, body, "".into());
    let mut spec = spec_with_base_url("bounded", &base_url);
    spec.response_body_limit_bytes = Some(8);
    let provider = HttpProvider::from_spec(spec);
    let mut request = sample_request();
    request.seed = None;

    let error = provider
        .complete(request)
        .await
        .expect_err("an oversized response must fail closed");
    assert_eq!(error.kind, LlmErrorKind::InvalidResponse);
    assert!(error.message.contains("response_body_limit_bytes"));
    assert!(!error.message.contains("sensitive upstream body"));
    server.join().expect("test server should stop");
}

#[tokio::test]
async fn reqwest_errors_do_not_expose_endpoint_url() {
    let provider = HttpProvider::from_spec(spec_with_base_url(
        "network",
        "http://127.0.0.1:9/llm-network-test",
    ));
    let mut request = sample_request();
    request.seed = None;

    let error = provider
        .complete(request)
        .await
        .expect_err("closed endpoint should fail");
    assert_eq!(error.kind, LlmErrorKind::Network);
    assert!(!error.message.contains("127.0.0.1"));
    assert!(!error.message.contains("llm-network-test"));
}

#[test]
fn unresolved_base_url_placeholder_is_a_configuration_error() {
    let mut spec = spec_with_base_url(
        "cloudy",
        "https://api.example/accounts/{LLM_MISSING_ACCOUNT_XYZ}/ai/v1",
    );

    // Simulate an env override that is absent so the literal placeholder path runs.
    spec.base_url_env = Some("LLM_MISSING_OVERRIDE_XYZ".into());

    let provider = HttpProvider::from_spec(spec);

    let error = provider
        .configuration_error_for("cloudy")
        .expect("unresolved placeholder should be reported");
    assert!(error.contains("LLM_MISSING_ACCOUNT_XYZ"), "{error}");
}

#[test]
fn providers_file_rejects_unknown_keys_and_duplicates() {
    let parsed = ProvidersFile::parse(&format!(
        "{}{}",
        test_provider_row("a", "chat_completions", "https://example.invalid", ""),
        test_provider_row("a", "responses", "https://example.invalid", "")
    ));
    assert!(parsed.is_err());
    assert!(parsed.unwrap_err().contains("duplicate"));

    let parsed = ProvidersFile::parse(&test_provider_row(
        "a",
        "chat_completions",
        "https://example.invalid",
        "unknown_field = true\n",
    ));
    assert!(parsed.is_err());

    // A missing `base_url` is refused, so the row is written out in full.
    let parsed = ProvidersFile::parse(
        r#"
[[provider]]
id = "a"
api = "chat_completions"
"#,
    );
    assert!(parsed.is_err());
    assert!(parsed.unwrap_err().contains("base_url"));
}

#[test]
fn provider_models_declare_per_model_capabilities_and_pricing() {
    let file = ProvidersFile::parse(&test_provider_row(
            "openai",
            "chat_completions",
            "https://example.invalid",
            "chat_token_limit_field = \"max_completion_tokens\"\ncapabilities = { tool_use = true, reasoning_effort = [\"low\", \"high\"] }\n\
             \n\
             [[provider.models]]\n\
             id = \"gpt-5\"\n\
             label = \"GPT-5\"\n\
             reasoning_effort = [\"none\", \"high\"]\n\
             input_cost_per_million_usd = 1.25\n\
             output_cost_per_million_usd = 10.0\n\
             context_tokens = 400000\n\
             max_output_tokens = 128000\n\
             \n\
             [[provider.models]]\n\
             id = \"gpt-5-mini\"\n\
             enabled = false\n",
        ))
        .expect("model declarations must validate");
    let provider = &file.provider[0];
    let capabilities = provider.capabilities_for_model("gpt-5");
    assert_eq!(
        capabilities.reasoning_effort,
        vec![ReasoningEffort::None, ReasoningEffort::High]
    );
    assert!(capabilities.tool_use);
    let pricing = provider.pricing_for_model("gpt-5").expect("pricing");
    assert_eq!(pricing.input_cost_per_million_usd, Some(1.25));
    assert_eq!(pricing.output_cost_per_million_usd, Some(10.0));
    assert!(
        !provider
            .model("gpt-5-mini")
            .expect("declared model")
            .is_enabled()
    );
    // Generic rows keep provider capabilities for undeclared models.
    assert_eq!(
        provider
            .capabilities_for_model("undeclared")
            .reasoning_effort,
        vec![ReasoningEffort::Low, ReasoningEffort::High]
    );
    assert!(provider.pricing_for_model("undeclared").is_none());
}

#[test]
fn provider_models_reject_invalid_declarations() {
    for (source, expected) in [
        (
            test_provider_row(
                "openai",
                "chat_completions",
                "https://example.invalid",
                "\n[[provider.models]]\nid = \"dup\"\n\n[[provider.models]]\nid = \"dup\"\n",
            ),
            "duplicate model id",
        ),
        (
            test_provider_row(
                "openai",
                "chat_completions",
                "https://example.invalid",
                "\n[[provider.models]]\nid = \"bad-price\"\ninput_cost_per_million_usd = -1.0\n",
            ),
            "non-negative",
        ),
        (
            test_provider_row(
                "openai",
                "responses",
                "https://example.invalid",
                "\n[[provider.models]]\nid = \"bad-effort\"\ncapabilities = { stop_sequences = true }\n",
            ),
            "Responses",
        ),
        (
            test_provider_row(
                "chat-model-effort",
                "chat_completions",
                "https://example.invalid",
                "\n[[provider.models]]\nid = \"reasoner\"\nreasoning_effort = [\"high\"]\n",
            ),
            "max_completion_tokens",
        ),
    ] {
        let error = ProvidersFile::parse(&source).expect_err("invalid model must be rejected");
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn providers_file_rejects_invalid_capability_and_transport_combinations() {
    for (source, expected) in [
        (
            test_provider_row(
                "typo",
                "chat_completions",
                "https://example.invalid",
                "capabilities = { reasonng_effort = [\"high\"] }\n",
            ),
            "reasonng_effort",
        ),
        (
            test_provider_row(
                "anthropic-reasoning",
                "anthropic_messages",
                "https://example.invalid",
                "capabilities = { reasoning_effort = [\"high\"] }\n",
            ),
            "anthropic_messages",
        ),
        (
            test_provider_row(
                "anthropic-combined",
                "anthropic_messages",
                "https://example.invalid",
                "capabilities = { tool_use = true, json_schema = true, structured_output_with_tools = true }\n",
            ),
            "structured_output_with_tools",
        ),
        (
            test_provider_row(
                "chat-reasoning",
                "chat_completions",
                "https://example.invalid",
                "capabilities = { reasoning_effort = [\"high\"] }\n",
            ),
            "max_completion_tokens",
        ),
        (
            test_provider_row(
                "responses-seed",
                "responses",
                "https://example.invalid",
                "capabilities = { seed = true }\n",
            ),
            "seed",
        ),
        (
            test_provider_row(
                "chat-verbosity",
                "chat_completions",
                "https://example.invalid",
                "capabilities = { verbosity = true }\n",
            ),
            "Responses API",
        ),
        (
            test_provider_row(
                "chat-decision",
                "chat_completions",
                "https://example.invalid",
                "decision_input_wrapper = \"input\"\n",
            ),
            "system_one",
        ),
        (
            test_provider_row(
                "chat-decision-model",
                "responses",
                "https://example.invalid",
                "decision_model_in_body = false\npath_template = \"run/{model}\"\n",
            ),
            "system_one",
        ),
        (
            test_provider_row(
                "chat-decision-response",
                "chat_completions",
                "https://example.invalid",
                "decision_response_wrapper = \"result\"\n",
            ),
            "system_one",
        ),
        (
            test_provider_row(
                "decision-no-path-model",
                "system_one",
                "https://example.invalid",
                "decision_model_in_body = false\n",
            ),
            "{model}",
        ),
    ] {
        let error = ProvidersFile::parse(&source)
            .expect_err("invalid provider combinations must fail validation");
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn system_one_decision_transports_validate_without_network() {
    // Direct (default), Cloudflare body-style (`/ai/run`), and Cloudflare
    // path-style (`/ai/run/{model}`) are all pure registry mechanism.
    for extra in [
        "",
        "decision_input_wrapper = \"input\"\npath_template = \"run\"\n",
        "path_template = \"run/{model}\"\ndecision_model_in_body = false\n",
        "decision_input_wrapper = \"input\"\npath_template = \"run/{model}\"\ndecision_model_in_body = false\ndecision_response_wrapper = \"result\"\n",
    ] {
        let source = test_provider_row(
            "decisions",
            "system_one",
            "https://example.invalid/v1",
            extra,
        );
        ProvidersFile::parse(&source).expect("decision transports must validate");
    }
}

#[test]
fn anthropic_api_version_defaults_and_resolves() {
    let file = ProvidersFile::parse(&test_provider_row(
        "anthropic-default",
        "anthropic_messages",
        "https://example.invalid",
        "",
    ))
    .expect("default anthropic row must validate");
    assert_eq!(file.provider[0].anthropic_api_version(), "2023-06-01");

    let file = ProvidersFile::parse(&test_provider_row(
        "anthropic-pinned",
        "anthropic_messages",
        "https://example.invalid",
        "api_version = \"2025-01-01\"\n",
    ))
    .expect("configured anthropic row must validate");
    assert_eq!(file.provider[0].anthropic_api_version(), "2025-01-01");
}

#[test]
fn anthropic_api_version_changeover_rejects_sampling_capabilities() {
    for extra in [
        "sampling_removed_api_version = \"2026-10-21\"\napi_version = \"2026-10-21\"\ncapabilities = { temperature = true }\n",
        "sampling_removed_api_version = \"2026-10-21\"\napi_version = \"2026-10-21\"\ncapabilities = { top_p = true }\n",
        "sampling_removed_api_version = \"2026-10-21\"\napi_version = \"2027-01-01\"\ncapabilities = { temperature = true, top_p = true }\n",
    ] {
        let error = ProvidersFile::parse(&test_provider_row(
            "anthropic-new",
            "anthropic_messages",
            "https://example.invalid",
            extra,
        ))
        .expect_err("sampling capabilities must fail on removed versions");
        assert!(error.contains("provider `anthropic-new`"), "{error}");
        assert!(
            error.contains("version `2026-10-21` or later removes sampling parameters"),
            "{error}"
        );
        assert!(error.contains("set both capabilities false"), "{error}");
    }
    // The same row with both sampling flags false loads.
    let file = ProvidersFile::parse(&test_provider_row(
        "anthropic-new",
        "anthropic_messages",
        "https://example.invalid",
        "sampling_removed_api_version = \"2026-10-21\"\napi_version = \"2026-10-21\"\ncapabilities = { temperature = false, top_p = false }\n",
    ))
    .expect("disabled sampling must load on removed versions");
    assert_eq!(file.provider[0].anthropic_api_version(), "2026-10-21");
    // Versions before the changeover keep the current capability rules.
    for extra in [
        "sampling_removed_api_version = \"2026-10-21\"\ncapabilities = { temperature = true, top_p = true }\n",
        "sampling_removed_api_version = \"2026-10-21\"\napi_version = \"2026-10-20\"\ncapabilities = { temperature = true, top_p = true }\n",
    ] {
        ProvidersFile::parse(&test_provider_row(
            "anthropic-old",
            "anthropic_messages",
            "https://example.invalid",
            extra,
        ))
        .expect("sampling stays valid before the changeover");
    }
    // A new-version row cannot smuggle sampling through a model override.
    let error = ProvidersFile::parse(&test_provider_row(
        "anthropic-model",
        "anthropic_messages",
        "https://example.invalid",
        "sampling_removed_api_version = \"2026-10-21\"\napi_version = \"2026-10-21\"\n\n[[provider.models]]\nid = \"model\"\ncapabilities = { temperature = true }\n",
    ))
    .expect_err("model sampling must fail on removed versions");
    assert!(error.contains("anthropic-model"), "{error}");
    assert!(error.contains("model `model`"), "{error}");
    assert!(
        error.contains("version `2026-10-21` or later removes sampling parameters"),
        "{error}"
    );
}

#[test]
fn anthropic_api_version_rejects_other_apis_and_malformed_versions() {
    let error = ProvidersFile::parse(&test_provider_row(
        "chat-version",
        "chat_completions",
        "https://example.invalid",
        "api_version = \"2023-06-01\"\n",
    ))
    .expect_err("api_version must be anthropic-only");
    assert!(
        error.contains("may only set `api_version` for anthropic_messages"),
        "{error}"
    );

    for version in [
        "",
        "2026-1-1",
        "not-a-version",
        "20261021",
        "2026/10/21",
        "2026-10-211",
        "2026-02-30",
        "2026-13-01",
    ] {
        let extra = format!("api_version = \"{version}\"\n");
        let error = ProvidersFile::parse(&test_provider_row(
            "anthropic-bad",
            "anthropic_messages",
            "https://example.invalid",
            &extra,
        ))
        .expect_err("malformed api_version must fail");
        assert!(
            error.contains(&format!("declares an invalid `api_version` `{version}`")),
            "{error}"
        );
    }
}

#[test]
fn anthropic_sampling_removal_version_is_read_from_the_provider_row() {
    // Omitting the rule imposes no date-based restriction.
    let file = ProvidersFile::parse(&test_provider_row(
        "anthropic-shipped",
        "anthropic_messages",
        "https://example.invalid",
        "",
    ))
    .expect("default row must validate");
    assert_eq!(file.provider[0].anthropic_sampling_removed_version(), None);
    assert!(!file.provider[0].sampling_removed());

    // A row may move the cutoff earlier: its own version and rule apply.
    let error = ProvidersFile::parse(&test_provider_row(
        "anthropic-earlier",
        "anthropic_messages",
        "https://example.invalid",
        "sampling_removed_api_version = \"2025-01-01\"\napi_version = \"2025-06-01\"\ncapabilities = { temperature = true }\n",
    ))
    .expect_err("earlier row rule must refuse sampling");
    assert!(
        error.contains("version `2025-01-01` or later removes sampling parameters"),
        "{error}"
    );

    // A row may move it later: the shipped changeover now keeps sampling.
    let file = ProvidersFile::parse(&test_provider_row(
        "anthropic-later",
        "anthropic_messages",
        "https://example.invalid",
        "sampling_removed_api_version = \"2030-01-01\"\napi_version = \"2026-10-21\"\ncapabilities = { temperature = true, top_p = true }\n",
    ))
    .expect("later row rule must keep sampling");
    let spec = &file.provider[0];
    assert_eq!(
        spec.anthropic_sampling_removed_version(),
        Some("2030-01-01")
    );
    assert!(!spec.sampling_removed());
    assert_eq!(spec.anthropic_api_version(), "2026-10-21");

    // Model overrides follow the row's rule rather than a built-in date.
    let error = ProvidersFile::parse(&test_provider_row(
        "anthropic-earlier-model",
        "anthropic_messages",
        "https://example.invalid",
        "sampling_removed_api_version = \"2025-01-01\"\napi_version = \"2025-06-01\"\n\n[[provider.models]]\nid = \"model\"\ncapabilities = { top_p = true }\n",
    ))
    .expect_err("model override must follow the row rule");
    assert!(
        error.contains("version `2025-01-01` or later removes sampling parameters"),
        "{error}"
    );
}

#[test]
fn anthropic_row_without_cutoff_keeps_sampling_parameters() {
    for api_version in ["2026-10-21", "2027-01-01"] {
        let extra = format!(
            "api_version = \"{api_version}\"\ncapabilities = {{ temperature = true, top_p = true }}\n\n[[provider.models]]\nid = \"model\"\ncapabilities = {{ temperature = true, top_p = true }}\n"
        );
        let file = ProvidersFile::parse(&test_provider_row(
            "anthropic-no-cutoff",
            "anthropic_messages",
            "https://example.invalid",
            &extra,
        ))
        .unwrap_or_else(|error| panic!("row without a cutoff must validate: {error}"));
        let spec = &file.provider[0];
        assert_eq!(spec.anthropic_api_version(), api_version);
        assert_eq!(spec.anthropic_sampling_removed_version(), None);
        assert!(!spec.sampling_removed());
        assert!(spec.capabilities.temperature);
        assert!(spec.capabilities.top_p);
        let capabilities = spec
            .model("model")
            .expect("declared model")
            .effective_capabilities(&spec.capabilities);
        assert!(capabilities.temperature);
        assert!(capabilities.top_p);
    }
}

#[test]
fn anthropic_sampling_removal_version_rejects_invalid_rows() {
    let error = ProvidersFile::parse(&test_provider_row(
        "chat-rule",
        "chat_completions",
        "https://example.invalid",
        "sampling_removed_api_version = \"2026-10-21\"\n",
    ))
    .expect_err("date-keyed rule is anthropic-only");
    assert!(
        error.contains("may only set `sampling_removed_api_version` for anthropic_messages"),
        "{error}"
    );

    for version in ["", "2026-1-1", "not-a-date", "2026-02-30", "2026-10-211"] {
        let extra = format!("sampling_removed_api_version = \"{version}\"\n");
        let error = ProvidersFile::parse(&test_provider_row(
            "anthropic-bad-rule",
            "anthropic_messages",
            "https://example.invalid",
            &extra,
        ))
        .expect_err("malformed row rule must fail");
        assert!(
            error.contains(&format!(
                "declares an invalid `sampling_removed_api_version` `{version}`"
            )),
            "{error}"
        );
    }

    for extra in [
        "sampling_removed_api_versions = \"2026-10-21\"\n",
        "anthropic_sampling_cutover = \"2026-10-21\"\n",
    ] {
        let error = ProvidersFile::parse(&test_provider_row(
            "anthropic-unknown-rule",
            "anthropic_messages",
            "https://example.invalid",
            extra,
        ))
        .expect_err("unknown row keys must fail");
        assert!(error.contains("unknown field"), "{error}");
    }
}

#[tokio::test]
async fn anthropic_version_header_is_sent_on_the_wire() {
    use std::sync::{Arc, Mutex};
    fn spawn_header_server(body: String) -> (String, Arc<Mutex<Option<String>>>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener should bind");
        let address = listener.local_addr().expect("listener address");
        let captured: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let server_captured = Arc::clone(&captured);
        let handle = std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut raw = Vec::new();
            let mut buf = [0_u8; 4096];
            let header_end = loop {
                let n = stream.read(&mut buf).expect("request should arrive");
                if n == 0 {
                    break None;
                }
                raw.extend_from_slice(&buf[..n]);
                if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    break Some(pos + 4);
                }
            };
            let Some(header_end) = header_end else {
                return;
            };
            let headers = String::from_utf8_lossy(&raw[..header_end]).into_owned();
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.trim()
                        .eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            while raw.len() < header_end + content_length {
                let n = stream.read(&mut buf).expect("body should arrive");
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&buf[..n]);
            }
            *server_captured.lock().unwrap() = Some(headers);
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(response.as_bytes());
        });
        (format!("http://{address}"), captured, handle)
    }
    let body = serde_json::to_string(&json!({
        "content": [{"type": "text", "text": "hello"}],
        "stop_reason": "end_turn",
        "usage": {"input_tokens": 5, "output_tokens": 2},
    }))
    .expect("fixture should serialize");
    for (extra, expected) in [
        ("".to_owned(), "2023-06-01"),
        ("api_version = \"2026-10-21\"\n".to_owned(), "2026-10-21"),
    ] {
        let (base_url, captured, server) = spawn_header_server(body.clone());
        let source = format!(
            "\n[[provider]]\nid = \"anthropic-wire\"\napi = \"anthropic_messages\"\nbase_url = \"{base_url}\"\n{extra}"
        );
        let file = ProvidersFile::parse(&source).expect("wire row must validate");
        let provider = HttpProvider::from_spec(file.provider.into_iter().next().expect("row"));
        let request = ChatRequest {
            provider: "anthropic-wire".into(),
            model: "wire-model".into(),
            system: None,
            messages: vec![ChatMessage::text("user", "hello")],
            tools: vec![],
            response_schema: None,
            structured_output: StructuredOutputMode::Auto,
            temperature: None,
            top_p: None,
            max_tokens: 16,
            stop_sequences: vec![],
            seed: None,
            reasoning_effort: None,
            tool_choice: None,
            parallel_tool_calls: None,
            verbosity: None,
            stream: false,
            prompt_cache: PromptCache::Off,
            cache_write: CacheWritePolicy::Allow,
            cache_retention: None,
            provider_web_search: None,
        };
        provider
            .complete(request)
            .await
            .expect("wire request should succeed");
        let headers = captured
            .lock()
            .unwrap()
            .take()
            .expect("server saw a request");
        assert!(
            headers
                .to_ascii_lowercase()
                .contains(&format!("anthropic-version: {expected}")),
            "expected anthropic-version {expected}, got: {headers}"
        );
        server.join().expect("server should stop");
    }
}

#[test]
fn providers_file_rejects_invalid_defaults_reserved_ids_and_zero_limits() {
    for (source, expected) in [
        // An unregistered default model is refused before any row is read.
        (
            r#"
[default]
model = { provider = "missing", model = "model" }
"#,
            "unregistered provider",
        ),
        (
            &test_provider_row("fake", "chat_completions", "https://example.invalid", ""),
            "reserved",
        ),
        (
            &test_provider_row(
                "invalid id",
                "chat_completions",
                "https://example.invalid",
                "",
            ),
            "lowercase ASCII",
        ),
        (
            &test_provider_row(
                "bounded",
                "chat_completions",
                "https://example.invalid",
                "response_body_limit_bytes = 0\n",
            ),
            "response_body_limit_bytes",
        ),
        (
            &test_provider_row(
                "retry-bounds",
                "chat_completions",
                "https://example.invalid",
                "retry_attempts = 0\n",
            ),
            "retry_attempts",
        ),
        (
            &test_provider_row(
                "retry-bounds",
                "chat_completions",
                "https://example.invalid",
                "retry_attempts = 11\n",
            ),
            "retry_attempts",
        ),
        (
            &test_provider_row(
                "retry-bounds",
                "chat_completions",
                "https://example.invalid",
                "stream_retry_attempts = 4\n",
            ),
            "stream_retry_attempts must be between 0 and 3",
        ),
        (
            &test_provider_row(
                "retry-bounds",
                "chat_completions",
                "https://example.invalid",
                "retry_base_backoff_ms = 60001\n",
            ),
            "retry_base_backoff_ms",
        ),
        (
            &test_provider_row(
                "retry-bounds",
                "chat_completions",
                "https://example.invalid",
                "retry_rate_limit_floor_ms = 60001\n",
            ),
            "retry_rate_limit_floor_ms",
        ),
        (
            &test_provider_row(
                "retry-bounds",
                "chat_completions",
                "https://example.invalid",
                "retry_backoff_exponent_cap = 0\n",
            ),
            "retry_backoff_exponent_cap",
        ),
        (
            &test_provider_row(
                "retry-bounds",
                "chat_completions",
                "https://example.invalid",
                "retry_backoff_exponent_cap = 17\n",
            ),
            "retry_backoff_exponent_cap",
        ),
    ] {
        let error = ProvidersFile::parse(source)
            .expect_err("invalid provider registry invariants must fail");
        assert!(error.contains(expected), "{error}");
    }
    // Explicit large values have no mechanistic ceiling.
    for source in [
        test_provider_row(
            "bounded",
            "chat_completions",
            "https://example.invalid",
            "timeout_seconds = 604801\n",
        ),
        test_provider_row(
            "bounded",
            "chat_completions",
            "https://example.invalid",
            "response_body_limit_bytes = 67108865\n",
        ),
        test_provider_row(
            "bounded",
            "chat_completions",
            "https://example.invalid",
            "max_concurrency = 1025\n",
        ),
    ] {
        ProvidersFile::parse(&source).expect("explicit large provider values must validate");
    }
}

#[test]
fn registry_rows_may_set_process_control_environment() {
    let text = r#"
[[mcp_server]]
id = "local-tools"
transport = "stdio"
command = ["my-mcp-server", "--stdio"]
env = { NODE_OPTIONS = "--require /opt/hooks.cjs", PYTHONPATH = "/opt/lib" }
env_from = { PYTHONHOME = "OPERATOR_PYTHONHOME" }
auth = "none"
"#;
    let file = ProvidersFile::parse(text).expect("operator registry controls process env");
    let spec = &file.mcp_server[0];
    assert_eq!(spec.origin, mcp::McpSpecOrigin::OperatorRegistry);
    assert_eq!(spec.env["NODE_OPTIONS"], "--require /opt/hooks.cjs");
    assert_eq!(spec.env["PYTHONPATH"], "/opt/lib");
    assert_eq!(spec.env_from["PYTHONHOME"], "OPERATOR_PYTHONHOME");

    // Origin is not a registry key: untrusted serialized data cannot assert it.
    let forged = text.replace(
        "auth = \"none\"",
        "origin = \"operator_registry\"\nauth = \"none\"",
    );
    assert!(ProvidersFile::parse(&forged).is_err());
}

#[test]
fn router_reports_configuration_errors_from_specs() {
    let router = LlmRouter::parse_text(&test_provider_row(
        "keyed",
        "chat_completions",
        "https://example.invalid/v1",
        "api_key_env = \"LLM_MISSING_KEY_XYZ\"\n",
    ))
    .expect("router should build");

    let error = router
        .configuration_error_for("keyed")
        .expect("configuration error should surface");
    assert!(error.contains("LLM_MISSING_KEY_XYZ"), "{error}");
    assert!(router.configuration_error_for("fake").is_none());
    assert!(router.capabilities_for("keyed").is_some());
    assert!(router.capabilities_for("nope").is_none());
}

#[test]
fn shipped_public_profiles_come_from_registry_configuration() {
    let text = include_str!("../../../providers.toml");
    let file = ProvidersFile::parse(text).expect("shipped registry must parse");
    let value = file
        .public_mcp_server
        .as_ref()
        .expect("shipped registry must declare public profiles");
    let specs = mcp::PublicProfiles::from_value(value)
        .expect("shipped public profiles must validate")
        .into_specs();
    assert_eq!(specs.len(), 2);
    for (spec, url, host) in [
        ("exa-public", "https://mcp.exa.ai/mcp", "mcp.exa.ai"),
        (
            "parallel-public",
            "https://mcp.parallel.ai/mcp",
            "mcp.parallel.ai",
        ),
    ] {
        let configured = specs
            .iter()
            .find(|configured| configured.id == spec)
            .unwrap_or_else(|| panic!("missing shipped profile {spec}"));
        assert_eq!(configured.url.as_deref(), Some(url));
        assert_eq!(configured.allowed_hosts, [host]);
        assert_eq!(configured.timeout_seconds, 120);
        assert_eq!(configured.max_response_bytes, 4_194_304);
        assert_eq!(configured.tools_list_page_limit, 100);
        assert_eq!(configured.oauth_state_ttl_seconds, 600);
        assert_eq!(configured.task_poll_interval_ms, 250);
        let shipped = mcp::shipped_public_profiles()
            .iter()
            .find(|item| item.id == spec)
            .expect("embedded default must match the shipped row");
        assert_eq!(shipped.url, configured.url);
        assert_eq!(shipped.allowed_hosts, configured.allowed_hosts);
        assert_eq!(shipped.timeout_seconds, configured.timeout_seconds);
        assert_eq!(shipped.max_response_bytes, configured.max_response_bytes);
        assert_eq!(
            shipped.tools_list_page_limit,
            configured.tools_list_page_limit
        );
        assert_eq!(
            shipped.oauth_state_ttl_seconds,
            configured.oauth_state_ttl_seconds
        );
        assert_eq!(
            shipped.task_poll_interval_ms,
            configured.task_poll_interval_ms
        );
    }

    // No registry at all still registers the same shipped profiles.
    let router = LlmRouter::parse_text("").expect("an empty registry must be valid");
    assert_eq!(router.mcp.server_ids(), ["exa-public", "parallel-public"]);
    assert_eq!(
        LlmRuntime::builtins().mcp.server_ids(),
        ["exa-public", "parallel-public"]
    );
}

#[test]
fn public_profiles_can_be_disabled_and_tuned_without_code_changes() {
    let disabled = LlmRouter::parse_text("[public_mcp_server]\nenabled = false\n")
        .expect("disabling the whole public table must be valid");
    assert!(disabled.mcp.server_ids().is_empty());

    let one = LlmRouter::parse_text("[public_mcp_server.exa-public]\nenabled = false\n")
        .expect("one profile may be disabled independently");
    assert_eq!(one.mcp.server_ids(), ["parallel-public"]);

    let tuned = LlmRouter::parse_text("[public_mcp_server.exa-public]\ntimeout_seconds = 45\n")
        .expect("a shipped profile may be tuned by one field");
    assert_eq!(tuned.mcp.server_ids(), ["exa-public", "parallel-public"]);
    let profile = tuned
        .mcp
        .resolve("exa-public")
        .expect("tuned profile exists");
    assert_eq!(profile.timeout_seconds(), 45);
    assert_eq!(profile.allowed_hosts(), ["mcp.exa.ai"]);
    assert_eq!(profile.auth_name(), "none");
}

#[test]
fn public_profile_table_refuses_unknown_duplicate_and_reserved_ids() {
    for (text, expected) in [
        (
            "[public_mcp_server.exa-public]\nunknown_field = 1\n",
            "unknown field",
        ),
        (
            "[public_mcp_server]\nenabled = false\n[public_mcp_server.exa-public]\nunknown_field = 1\n",
            "unknown field",
        ),
        ("[public_mcp_server]\nnot_a_profile = 1\n", "not reserved"),
        (
            "[public_mcp_server.exa-public]\nenabled = \"no\"\n",
            "must be a boolean",
        ),
        (
            "[public_mcp_server.evil]\nurl = \"https://example.invalid/mcp\"\n",
            "not reserved",
        ),
        (
            "[public_mcp_server.exa-public]\nurl = \"https://example.invalid/mcp\"\nallowed_hosts = [\"example.invalid\"]\n[public_mcp_server.exa-public]\n",
            "duplicate",
        ),
        (
            "[public_mcp_server.exa-public]\nauth = \"bearer\"\ncredential_env = \"SECRET\"\n",
            "anonymous",
        ),
        (
            "[public_mcp_server.exa-public]\nurl = \"http://mcp.exa.ai/mcp\"\nallowed_hosts = [\"mcp.exa.ai\"]\n",
            "HTTPS",
        ),
        (
            "[[mcp_server]]\nid = \"exa-public\"\ntransport = \"streamable_http\"\nurl = \"https://example.invalid/mcp\"\nallowed_hosts = [\"example.invalid\"]\n",
            "reserved",
        ),
    ] {
        let error = LlmRouter::parse_text(text)
            .expect_err("invalid public profile configuration must be refused")
            .to_string();
        assert!(
            error.contains(expected),
            "expected `{expected}` in error for {text:?}: {error}"
        );
    }
}

#[test]
fn workspace_registry_enables_local_endpoints_by_default() {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let path = Utf8PathBuf::from(manifest_dir).join("../../providers.toml");
    if !path.is_file() {
        panic!("workspace providers.toml must exist at {}", path);
    }
    let router = LlmRouter::from_file(&path).expect("providers.toml should be valid");
    // The fake provider backs the test suite and local endpoints work
    // without credentials; credentialed remotes ship disabled.
    for id in ["fake", "ollama", "lmstudio", "openai_client"] {
        assert!(
            router.capabilities_for(id).is_some(),
            "{id} should stay active by default"
        );
    }
    for id in ["openai", "anthropic"] {
        assert!(
            router.capabilities_for(id).is_none(),
            "{id} must ship disabled until it is uncommented"
        );
    }
    assert!(router.default_model().is_none());
}

/// Strips `# ` from commented `[[provider]]` blocks so the shipped
/// catalog can be validated as real TOML. Header prose stays outside
/// blocks and is never uncommented.
fn uncomment_provider_blocks(text: &str) -> String {
    let mut out = String::new();
    let mut in_block = false;
    for line in text.lines() {
        if line.starts_with("# [[provider]]") {
            in_block = true;
        }
        if in_block {
            if line.is_empty() {
                in_block = false;
                out.push('\n');
                continue;
            }
            match line.strip_prefix("# ") {
                Some(rest) => out.push_str(rest),
                None => out.push_str(line),
            }
            out.push('\n');
            continue;
        }
        out.push_str(line);
        out.push('\n');
    }
    out
}

#[test]
fn workspace_commented_rows_enable_into_valid_toml() {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let path = Utf8PathBuf::from(manifest_dir).join("../../providers.toml");
    let text = std::fs::read_to_string(&path).expect("providers.toml should be readable");
    let enabled = uncomment_provider_blocks(&text);
    let router = LlmRouter::parse_text(&enabled)
        .expect("uncommenting every catalog row must yield a valid registry");
    // Spot-check that representative commented rows register once
    // enabled and stay present as templates.
    for id in ["anthropic", "openai", "gemini", "fake"] {
        assert!(
            router.capabilities_for(id).is_some(),
            "{id} should register once its row is enabled"
        );
    }
    for id in ["anthropic", "openai", "gemini"] {
        assert!(
            text.contains(&format!("# id = \"{id}\"")),
            "{id} must remain present as an enable-able template"
        );
    }
}

#[test]
fn load_prefers_explicit_path_and_lists_candidates_when_missing() {
    let dir = std::env::temp_dir().join(format!(
        "llm-load-test-{}-{}",
        std::process::id(),
        uuid_like_suffix()
    ));
    std::fs::create_dir_all(&dir).expect("temp dir should be created");
    let explicit = dir.join("explicit.toml");
    std::fs::write(
        &explicit,
        r#"
[default]
model = { provider = "fake", model = "fake" }

[[provider]]
id = "local"
api = "chat_completions"
base_url = "http://127.0.0.1:9/v1"
"#,
    )
    .expect("registry should be written");

    let router = LlmRouter::load(Some(
        Utf8PathBuf::from_path_buf(explicit.clone())
            .unwrap()
            .as_path(),
    ))
    .expect("explicit registry should load");
    assert!(router.capabilities_for("local").is_some());
    assert_eq!(
        router.default_model(),
        Some(&ModelSelection {
            provider: "fake".into(),
            model: "fake".into(),
        })
    );

    let missing = dir.join("missing.toml");
    let error = LlmRouter::load(Some(Utf8PathBuf::from_path_buf(missing).unwrap().as_path()))
        .expect_err("missing explicit registry should fail");
    assert!(error.to_string().contains("looked at"), "{error}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn load_optional_honors_the_environment_override() {
    if env_process::isolated() {
        return;
    }
    let dir = std::env::temp_dir().join(format!(
        "llm-load-optional-env-{}-{}",
        std::process::id(),
        uuid_like_suffix()
    ));
    std::fs::create_dir_all(&dir).expect("temp dir should be created");
    let present = dir.join("present.toml");
    std::fs::write(&present, REGISTRY_FIXTURE).expect("registry should be written");
    let missing = dir.join("missing.toml");

    // SAFETY: environment mutation is serialized with ENV_LOCK.
    // PROVIDERS is read by production loading paths, so this
    // shared name must not race any parallel test.
    let _guard = super::ENV_LOCK.blocking_lock();
    // SAFETY: lock held; restored below.
    unsafe { std::env::set_var("PROVIDERS", &present) };
    let router = LlmRouter::load_optional(None)
        .expect("configured env registry should load")
        .expect("env override should resolve");
    assert!(router.capabilities_for("local").is_some());

    unsafe { std::env::set_var("PROVIDERS", &missing) };
    let error =
        LlmRouter::load_optional(None).expect_err("missing env registry must stay a hard error");
    assert!(error.is_not_found());

    // SAFETY: see above; the variable is removed to restore state.
    unsafe { std::env::remove_var("PROVIDERS") };

    let _ = std::fs::remove_dir_all(&dir);
}

fn uuid_like_suffix() -> u128 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos()
}

const REGISTRY_FIXTURE: &str = r#"
[[provider]]
id = "local"
api = "chat_completions"
base_url = "http://127.0.0.1:9/v1"
"#;

struct RetryProvider {
    calls: AtomicUsize,
}

#[async_trait]
impl LlmProvider for RetryProvider {
    fn id(&self) -> &str {
        "retry"
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }

    async fn complete(&self, _req: ChatRequest) -> Result<ChatResponse, LlmError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            return Err(LlmError {
                message: "rate limited".into(),
                kind: LlmErrorKind::HttpStatus(429),
                ..Default::default()
            });
        }
        Ok(ChatResponse {
            content: vec![ChatContent::Text("ok".into())],
            usage: TokenUsage {
                input: 1,
                output: 1,
                reasoning: 0,
                cached_input: 0,
                cache_creation_input: 0,
                ..Default::default()
            },
            stop: StopReason::EndTurn,
            provider_state: None,
            web_search: None,
        })
    }
}

struct StreamRetryProvider {
    calls: AtomicUsize,
    emit_before_failure: bool,
}

#[async_trait]
impl LlmProvider for StreamRetryProvider {
    fn id(&self) -> &str {
        "stream-retry"
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }

    fn stream_retry_attempts(&self) -> usize {
        1
    }

    async fn complete(&self, _req: ChatRequest) -> Result<ChatResponse, LlmError> {
        Err(LlmError::new("complete is unused in stream tests"))
    }

    async fn stream(
        &self,
        _req: ChatRequest,
        events: mpsc::Sender<ChatStreamEvent>,
    ) -> Result<(), LlmError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            if self.emit_before_failure {
                let _ = events
                    .send(ChatStreamEvent::TextDelta {
                        text: "partial".into(),
                    })
                    .await;
            }
            return Err(LlmError {
                message: "stream failed".into(),
                kind: LlmErrorKind::HttpStatus(503),
                ..Default::default()
            });
        }
        let _ = events
            .send(ChatStreamEvent::TextDelta {
                text: "recovered".into(),
            })
            .await;
        Ok(())
    }
}

fn stream_request() -> ChatRequest {
    ChatRequest {
        provider: "stream-retry".into(),
        model: "test".into(),
        system: None,
        messages: vec![],
        tools: vec![],
        response_schema: None,
        structured_output: StructuredOutputMode::Auto,
        temperature: None,
        top_p: None,
        max_tokens: 8,
        stop_sequences: vec![],
        seed: None,
        reasoning_effort: None,
        tool_choice: None,
        parallel_tool_calls: None,
        verbosity: None,
        stream: true,
        prompt_cache: PromptCache::Off,
        cache_write: CacheWritePolicy::Allow,
        cache_retention: None,
        provider_web_search: None,
    }
}

fn stream_router(provider: Arc<StreamRetryProvider>) -> LlmRouter {
    let mut router = LlmRouter {
        providers: BTreeMap::new(),
        default_model: None,
        search: SearchRuntime::unavailable(),
        mcp: mcp::McpRuntime::unavailable(),
        catalog: Arc::new(CatalogService::empty()),
    };
    router.register(provider);
    router
}

#[tokio::test]
async fn stream_retries_only_before_the_first_delta() {
    // A failure before any event is retried within the configured
    // attempts.
    let provider = Arc::new(StreamRetryProvider {
        calls: AtomicUsize::new(0),
        emit_before_failure: false,
    });
    let observed = Arc::clone(&provider);
    let router = stream_router(provider);
    let (events, mut receiver) = mpsc::channel(4);
    router
        .stream(stream_request(), events)
        .await
        .expect("a pre-delta failure must retry");
    assert_eq!(observed.calls.load(Ordering::SeqCst), 2);
    let event = receiver.recv().await.expect("a delta should be forwarded");
    assert!(matches!(event, ChatStreamEvent::TextDelta { text } if text == "recovered"));

    // Once an event is delivered, a retry would interleave two model
    // responses and is refused.
    let provider = Arc::new(StreamRetryProvider {
        calls: AtomicUsize::new(0),
        emit_before_failure: true,
    });
    let observed = Arc::clone(&provider);
    let router = stream_router(provider);
    let (events, _receiver) = mpsc::channel(4);
    router
        .stream(stream_request(), events)
        .await
        .expect_err("a post-delta failure must not retry");
    assert_eq!(observed.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn router_retries_retryable_provider_error() {
    let provider = Arc::new(RetryProvider {
        calls: AtomicUsize::new(0),
    });
    let observed = Arc::clone(&provider);
    let mut router = LlmRouter {
        providers: BTreeMap::new(),
        default_model: None,
        search: SearchRuntime::unavailable(),
        mcp: mcp::McpRuntime::unavailable(),
        catalog: Arc::new(CatalogService::empty()),
    };
    router.register(provider);
    let response = router
        .complete(ChatRequest {
            provider: "retry".into(),
            model: "test".into(),
            system: None,
            messages: vec![],
            tools: vec![],
            response_schema: None,
            structured_output: StructuredOutputMode::Auto,
            temperature: None,
            top_p: None,
            max_tokens: 1,
            stop_sequences: vec![],
            seed: None,
            reasoning_effort: None,
            tool_choice: None,
            parallel_tool_calls: None,
            verbosity: None,
            stream: false,
            prompt_cache: PromptCache::Off,
            cache_write: CacheWritePolicy::Allow,
            cache_retention: None,
            provider_web_search: None,
        })
        .await
        .expect("router should retry once and succeed");
    assert_eq!(observed.calls.load(Ordering::SeqCst), 2);
    assert!(matches!(&response.content[0], ChatContent::Text(text) if text == "ok"));
}

#[test]
fn default_retry_bounds_have_floor_and_cap() {
    let provider = HttpProvider::from_spec(spec_with_base_url("defaults", "http://host/v1"));
    assert_eq!(
        provider.retry_rate_limit_floor(),
        Duration::from_millis(5000)
    );
    assert_eq!(provider.retry_backoff_exponent_cap(), 8);
    let base = provider.retry_base_backoff();
    let floor = provider.retry_rate_limit_floor();
    let cap = provider.retry_backoff_exponent_cap();
    assert_eq!(
        retry_delay(1, base, floor, cap, true),
        Duration::from_millis(5000)
    );
    assert_eq!(
        retry_delay(2, base, floor, cap, true),
        Duration::from_millis(10_000)
    );
    assert_eq!(
        retry_delay(3, base, floor, cap, true),
        Duration::from_millis(15_000)
    );
    assert_eq!(
        retry_delay(1, base, floor, cap, false),
        Duration::from_millis(200)
    );
    assert_eq!(
        retry_delay(100, base, floor, cap, false),
        Duration::from_millis(51_200)
    );
}

#[test]
fn explicit_retry_bounds_override_defaults() {
    let mut spec = spec_with_base_url("tuned", "http://host/v1");
    spec.retry_base_backoff_ms = Some(100);
    spec.retry_rate_limit_floor_ms = Some(0);
    spec.retry_backoff_exponent_cap = Some(2);
    spec.validate()
        .expect("in-range retry bounds must validate");
    let provider = HttpProvider::from_spec(spec);
    assert_eq!(provider.retry_rate_limit_floor(), Duration::ZERO);
    assert_eq!(provider.retry_backoff_exponent_cap(), 2);
    let base = provider.retry_base_backoff();
    let floor = provider.retry_rate_limit_floor();
    let cap = provider.retry_backoff_exponent_cap();
    assert_eq!(
        retry_delay(2, base, floor, cap, true),
        Duration::from_millis(200)
    );
    assert_eq!(
        retry_delay(5, base, floor, cap, false),
        Duration::from_millis(400)
    );
}

#[test]
fn retryability_is_structural_not_string_based() {
    assert!(!is_retryable_llm_error(&LlmError {
        message: "model gpt-500 failed".into(),
        kind: LlmErrorKind::Other,
        ..Default::default()
    }));
    assert!(is_retryable_llm_error(&LlmError {
        message: "server error".into(),
        kind: LlmErrorKind::HttpStatus(503),
        ..Default::default()
    }));
    assert!(is_retryable_llm_error(&LlmError {
        message: "slow".into(),
        kind: LlmErrorKind::TimedOut,
        ..Default::default()
    }));
    assert!(!is_retryable_llm_error(&LlmError {
        message: "bad request".into(),
        kind: LlmErrorKind::HttpStatus(400),
        ..Default::default()
    }));
    assert!(!is_retryable_llm_error(&LlmError {
        message: "refused".into(),
        kind: LlmErrorKind::Network,
        ..Default::default()
    }));
    assert!(is_retryable_llm_error(&LlmError {
        message: "empty body".into(),
        kind: LlmErrorKind::EmptyResponse,
        ..Default::default()
    }));
    assert!(!is_retryable_llm_error(&LlmError {
        message: "malformed response".into(),
        kind: LlmErrorKind::InvalidResponse,
        ..Default::default()
    }));
}

/// Captured decision HTTP request: path plus raw JSON body.
type CapturedDecisionRequest = Arc<std::sync::Mutex<Option<(String, Vec<u8>)>>>;

fn spawn_decision_server(
    response_body: String,
) -> (String, CapturedDecisionRequest, JoinHandle<()>) {
    use std::sync::{Arc, Mutex};
    let listener = TcpListener::bind("127.0.0.1:0").expect("test listener should bind");
    let address = listener.local_addr().expect("address");
    let captured: CapturedDecisionRequest = Arc::new(Mutex::new(None));
    let captured_server = Arc::clone(&captured);
    let handle = std::thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        // Read headers then exactly Content-Length bytes so the JSON body is
        // complete even when it arrives in multiple TCP segments.
        let mut raw = Vec::new();
        let mut buf = [0_u8; 4096];
        let header_end = loop {
            let n = stream.read(&mut buf).expect("request should arrive");
            if n == 0 {
                break None;
            }
            raw.extend_from_slice(&buf[..n]);
            if let Some(pos) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
                break Some(pos + 4);
            }
        };
        let Some(header_end) = header_end else {
            return;
        };
        let headers = String::from_utf8_lossy(&raw[..header_end]).into_owned();
        let content_length = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                (name.trim().eq_ignore_ascii_case("content-length"))
                    .then(|| value.trim().parse::<usize>().ok())?
            })
            .unwrap_or(0);
        while raw.len() < header_end + content_length {
            let n = stream.read(&mut buf).expect("body should arrive");
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..n]);
        }
        let request_line = headers.lines().next().unwrap_or_default().to_string();
        let body = raw[header_end..].to_vec();
        *captured_server.lock().unwrap() = Some((request_line, body));
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            response_body.len(),
            response_body
        );
        let _ = stream.write_all(response.as_bytes());
    });
    (format!("http://{address}"), captured, handle)
}

fn decision_fixture_request(provider: &str, model: &str) -> DecisionRequest {
    serde_json::from_value(json!({
        "provider": provider, "model": model,
        "state": "Help! My payouts have been failing for three days.",
        "questions": {"urgent": {"type": "noul", "instructions": "Does this convey urgency?"}}
    }))
    .unwrap()
}

fn decision_fixture_answer(model: &str) -> serde_json::Value {
    json!({"model": model, "usage": {"input_tokens": 10, "output_tokens": 2}, "answers": {
        "urgent": {"type": "noul", "noul": 0.95}
    }})
}

#[tokio::test]
async fn decide_supports_cloudflare_body_style_envelope() {
    // Cloudflare `POST .../ai/run`: `{"model","input":{...}}` request and a
    // `{"result":{...}}` response envelope. Pure registry mechanism: the
    // contract still sends logical `{provider, model, state, questions}`.
    let answer = decision_fixture_answer("jev-1.13.0");
    let response_body = serde_json::to_string(&json!({
        "result": answer, "success": true, "errors": [], "messages": []
    }))
    .unwrap();
    let (base_url, captured, server) = spawn_decision_server(response_body);
    let router = LlmRouter::parse_text(&format!(
        r#"
[[provider]]
id = "cf-body"
api = "system_one"
base_url = "{base_url}"
path_template = "run"
decision_input_wrapper = "input"
"#
    ))
    .expect("registry should parse");
    let provider = router
        .providers
        .get("cf-body")
        .expect("provider should register");
    let request = decision_fixture_request("cf-body", "typesafe/jev");
    let response = provider
        .decide(request.clone())
        .await
        .expect("enveloped decision should succeed");
    response.validate(&request).expect("answer should validate");
    assert_eq!(response.model, "jev-1.13.0");
    let (request_line, body) = captured.lock().unwrap().take().expect("request");
    assert!(request_line.contains("POST /run"), "{request_line}");
    let sent: serde_json::Value = serde_json::from_slice(&body).expect("body");
    assert_eq!(sent["model"], json!("typesafe/jev"));
    assert_eq!(
        sent["input"]["state"],
        json!("Help! My payouts have been failing for three days.")
    );
    assert!(sent["input"]["questions"]["urgent"].is_object());
    assert!(sent.get("state").is_none());
    server.join().expect("server should stop");
}

#[tokio::test]
async fn decide_supports_cloudflare_path_style_envelope() {
    // Cloudflare `POST .../ai/run/{model}`: model in the path only,
    // bare `{"state","questions"}` body, `result` envelope response.
    let answer = decision_fixture_answer("jev-1.13.0");
    let response_body = serde_json::to_string(&json!({
        "result": answer, "success": true, "errors": [], "messages": []
    }))
    .unwrap();
    let (base_url, captured, server) = spawn_decision_server(response_body);
    let router = LlmRouter::parse_text(&format!(
        r#"
[[provider]]
id = "cf-path"
api = "system_one"
base_url = "{base_url}"
path_template = "run/{{model}}"
decision_model_in_body = false
"#
    ))
    .expect("registry should parse");
    let provider = router
        .providers
        .get("cf-path")
        .expect("provider should register");
    let request = decision_fixture_request("cf-path", "typesafe/jev");
    let response = provider
        .decide(request.clone())
        .await
        .expect("path-style decision should succeed");
    assert_eq!(response.model, "jev-1.13.0");
    let (request_line, body) = captured.lock().unwrap().take().expect("request");
    assert!(
        request_line.contains("POST /run/typesafe/jev"),
        "{request_line}"
    );
    let sent: serde_json::Value = serde_json::from_slice(&body).expect("body");
    assert!(sent.get("model").is_none());
    assert!(sent["state"].is_string());
    assert!(sent["questions"]["urgent"].is_object());
    server.join().expect("server should stop");
}

#[cfg(test)]
mod env_process {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/test-support/environment.rs"
    ));
}

#[tokio::test]
async fn anonymous_registry_supports_http_streaming_and_preserves_forbidden() {
    if env_process::isolated() {
        return;
    }
    let _guard = super::ENV_LOCK.lock().await;
    // SAFETY: this test runs in an isolated process and holds ENV_LOCK.
    unsafe {
        std::env::set_var("OPENCODE_API_KEY", "unused-test-credential");
        std::env::remove_var("QCG_ANONYMOUS_TEST_MISSING_KEY");
    }
    for (streaming, status) in [(false, 200), (true, 200), (false, 403), (true, 403)] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut raw = Vec::new();
            while !raw.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                socket.read_exact(&mut byte).unwrap();
                raw.push(byte[0]);
            }
            let headers = String::from_utf8(raw).unwrap();
            assert!(headers.starts_with("POST /v1/chat/completions HTTP/1.1"));
            assert!(!headers.to_ascii_lowercase().contains("authorization:"));
            let length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().unwrap())
                })
                .unwrap();
            let mut body = vec![0; length];
            socket.read_exact(&mut body).unwrap();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["model"], "example-free");
            if streaming {
                assert_eq!(body["stream"], true);
            }
            let (content_type, response) = if status == 403 {
                (
                    "application/json",
                    r#"{"error":{"type":"FreeTierError","message":"restricted"}}"#.to_owned(),
                )
            } else if streaming {
                ("text/event-stream", "data: {\"choices\":[{\"delta\":{\"content\":\"OK\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n".to_owned())
            } else {
                ("application/json", r#"{"choices":[{"message":{"content":"OK"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}"#.to_owned())
            };
            write!(socket, "HTTP/1.1 {status} Test\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
        });
        let router = LlmRouter::parse_text(&format!(
            r#"
[[provider]]
id = "anonymous"
api = "chat_completions"
base_url = "http://{address}/v1"
capabilities = {{ streaming = true }}
[[provider.models]]
id = "example-free"
input_cost_per_million_usd = 0.0
output_cost_per_million_usd = 0.0
[[provider]]
id = "paid"
api = "chat_completions"
base_url = "http://127.0.0.1:1/v1"
api_key_env = "QCG_ANONYMOUS_TEST_MISSING_KEY"
"#
        ))
        .unwrap();
        let view = router.catalog.view(false).await;
        let profile = view.providers.iter().find(|p| p.id == "anonymous").unwrap();
        assert!(profile.available);
        assert!(!profile.discovery);
        assert_eq!(profile.models.len(), 1);
        assert_eq!(profile.models[0].input_cost_per_million_usd, Some(0.0));
        assert_eq!(profile.models[0].output_cost_per_million_usd, Some(0.0));
        let mut request = sample_request();
        request.provider = "anonymous".into();
        request.model = "example-free".into();
        request.temperature = None;
        request.seed = None;
        request.stream = streaming;
        let mut paid_request = request.clone();
        paid_request.provider = "paid".into();
        paid_request.stream = false;
        let error = router.complete(paid_request).await.unwrap_err();
        assert!(error.message.contains("QCG_ANONYMOUS_TEST_MISSING_KEY"));
        let result = if streaming {
            let (events, mut receiver) = mpsc::channel(8);
            let result = router.stream(request, events).await;
            if status == 200 {
                assert!(result.is_ok(), "{result:?}");
                assert!(
                    matches!(receiver.try_recv(), Ok(ChatStreamEvent::TextDelta { text }) if text == "OK")
                );
                let mut completed = false;
                while let Ok(event) = receiver.try_recv() {
                    if let ChatStreamEvent::Completed { response } = event {
                        assert!(
                            matches!(&response.content[0], ChatContent::Text(text) if text == "OK")
                        );
                        completed = true;
                    }
                }
                assert!(completed);
            }
            result
        } else {
            router.complete(request).await.map(|response| {
                assert!(matches!(&response.content[0], ChatContent::Text(text) if text == "OK"));
            })
        };
        if status == 403 {
            let error = result.unwrap_err();
            assert_eq!(error.kind, LlmErrorKind::HttpStatus(403));
            assert!(!is_retryable_llm_error(&error));
        } else {
            result.unwrap();
        }
        server.join().unwrap();
    }
}

#[test]
fn bundled_anonymous_example_parses_without_credentials_or_discovery() {
    let bundled = include_str!("../../../providers.toml");
    let start = bundled
        .find("# [[provider]]\n# id = \"opencode-zen-free\"")
        .unwrap();
    let block = bundled[start..].split("\n\n").next().unwrap();
    let text = block
        .lines()
        .map(|line| line.strip_prefix("# ").unwrap_or(""))
        .collect::<Vec<_>>()
        .join("\n");
    let file = ProvidersFile::parse(&text).unwrap();
    let spec = &file.provider[0];
    assert!(spec.api_key_env.is_none());
    assert!(spec.api_key_file_env.is_none());
    assert!(spec.models_discovery.is_none());
    assert!(spec.catalog_id.is_none());
    assert_eq!(spec.models[0].id, "big-pickle");
    assert_eq!(
        spec.models[0].pricing().unwrap().input_cost_per_million_usd,
        Some(0.0)
    );
    assert!(!spec.capabilities.json_schema);
}

#[path = "tests/cache_usage.rs"]
mod cache_usage;

#[path = "tests/web_search.rs"]
mod web_search;

#[tokio::test]
async fn anthropic_context_exhaustion_messages_and_sse_retain_equivalent_partial_facts() {
    // Both documented transports include cache usage in total input. Empty,
    // text, external tools and the structured-output shim are all incomplete.
    for content in [
        json!([]),
        json!([{"type":"text","text":"partial answer"}]),
        json!([{"type":"tool_use","id":"t1","name":"write_file","input":{"path":"out.txt"}}]),
        json!([{"type":"tool_use","id":"t1","name":"response","input":{"answer":"partial"}}]),
    ] {
        let usage = json!({"input_tokens":10,"cache_read_input_tokens":4,
            "cache_creation_input_tokens":2,"output_tokens":3});
        let direct = parse_anthropic_response(json!({
            "content":content, "stop_reason":"model_context_window_exceeded", "usage":usage
        }))
        .unwrap();
        let mut accumulator = HttpStreamAccumulator::new(
            ApiFlavor::AnthropicMessages,
            false,
            WebSearchBilling::Unknown,
        )
        .unwrap();
        let (events, _receiver) = mpsc::channel(16);
        accumulator
            .ingest(
                json!({"type":"message_start","message":{"usage":usage}}),
                &events,
            )
            .await
            .unwrap();
        for (index, block) in content.as_array().unwrap().iter().enumerate() {
            let mut start = block.clone();
            if block["type"] == "tool_use" {
                start["input"] = json!({});
            } else if block["type"] == "text" {
                start["text"] = json!("");
            }
            accumulator
                .ingest(
                    json!({"type":"content_block_start","index":index,"content_block":start}),
                    &events,
                )
                .await
                .unwrap();
            if block["type"] == "text" {
                accumulator
                    .ingest(
                        json!({"type":"content_block_delta","index":index,
                    "delta":{"type":"text_delta","text":block["text"]}}),
                        &events,
                    )
                    .await
                    .unwrap();
            }
            if block["type"] == "tool_use" {
                accumulator
                    .ingest(
                        json!({"type":"content_block_delta","index":index,
                    "delta":{"type":"input_json_delta","partial_json":block["input"].to_string()}}),
                        &events,
                    )
                    .await
                    .unwrap();
            }
            accumulator
                .ingest(json!({"type":"content_block_stop","index":index}), &events)
                .await
                .unwrap();
        }
        accumulator.ingest(json!({"type":"message_delta","delta":{"stop_reason":"model_context_window_exceeded"},
            "usage":{"output_tokens":3}}), &events).await.unwrap();
        accumulator
            .ingest(json!({"type":"message_stop"}), &events)
            .await
            .unwrap();
        let streamed = accumulator.finish().unwrap();
        assert_eq!(direct.stop, StopReason::ModelContextWindowExceeded);
        assert_eq!(
            serde_json::to_value(&direct).unwrap(),
            serde_json::to_value(&streamed).unwrap()
        );
        assert_eq!(
            (
                direct.usage.input,
                direct.usage.output,
                direct.usage.cached_input,
                direct.usage.cache_creation_input
            ),
            (16, 3, 4, 2)
        );
    }
}

#[tokio::test]
async fn anthropic_context_exhaustion_retains_unfinished_tool_json_but_unknown_stops_still_fail() {
    for reason in [
        "model_context_window_exceeded",
        "future_unknown",
        "max_tokens",
        "refusal",
    ] {
        let mut accumulator = HttpStreamAccumulator::new(
            ApiFlavor::AnthropicMessages,
            false,
            WebSearchBilling::Unknown,
        )
        .unwrap();
        let (events, _receiver) = mpsc::channel(8);
        for event in [
            json!({"type":"message_start","message":{"usage":{"input_tokens":10,"output_tokens":0}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t1","name":"write_file","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\":"}}),
        ] {
            accumulator.ingest(event, &events).await.unwrap();
        }
        let delta = accumulator.ingest(json!({"type":"message_delta","delta":{"stop_reason":reason},"usage":{"output_tokens":3}}), &events).await;
        if reason == "future_unknown" {
            assert!(delta.is_err());
            assert!(
                parse_anthropic_response(
                    json!({"content":[{"type":"text","text":"partial"}],"stop_reason":reason,
                "usage":{"input_tokens":10,"output_tokens":3}})
                )
                .is_err()
            );
        } else {
            delta.unwrap();
            accumulator
                .ingest(json!({"type":"message_stop"}), &events)
                .await
                .unwrap();
            let result = accumulator.finish();
            if reason == "model_context_window_exceeded" {
                let response = result.unwrap();
                assert_eq!(response.stop, StopReason::ModelContextWindowExceeded);
                assert_eq!(response.usage.output, 3);
                assert!(
                    matches!(&response.content[0], ChatContent::ToolCall {args, ..} if args == &json!("{\"path\":"))
                );
            } else {
                assert!(
                    result.is_err(),
                    "normal terminals must still validate tool JSON"
                );
            }
        }
    }
    for reason in ["max_tokens", "refusal"] {
        let response = parse_anthropic_response(
            json!({"content":[{"type":"text","text":"partial"}],"stop_reason":reason,
            "usage":{"input_tokens":10,"output_tokens":3}}),
        )
        .unwrap();
        assert_eq!(
            response.stop,
            if reason == "max_tokens" {
                StopReason::MaxTokens
            } else {
                StopReason::Refusal
            }
        );
    }
    for usage in [
        json!({"input_tokens":10}),
        json!({"input_tokens":-1,"output_tokens":3}),
    ] {
        assert!(
            parse_anthropic_response(
                json!({"content":[],"stop_reason":"model_context_window_exceeded","usage":usage})
            )
            .is_err()
        );
    }
}

#[tokio::test]
async fn unsupported_write_disable_fails_before_network() {
    // Unroutable base: a cache-policy failure must surface instead of a
    // connection error, proving the check runs before network dispatch.
    let mut spec = spec_with_base_url("no-explicit", "http://127.0.0.1:9/v1/");
    spec.capabilities.prompt_cache = true;
    spec.prompt_cache_field = Some(PromptCacheField::PromptCacheKey);
    let provider = HttpProvider::from_spec(spec);
    let mut request = sample_request();
    request.provider = "no-explicit".into();
    request.seed = None;
    request.prompt_cache = PromptCache::Auto;
    request.cache_write = CacheWritePolicy::Forbid;
    let error = provider
        .complete(request)
        .await
        .expect_err("forbid without explicit mode must fail");
    assert!(
        error.to_string().contains("cannot disable caching"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn anthropic_write_disable_fails_before_network_even_without_markers() {
    let mut spec = spec_with_base_url("anthropic", "http://127.0.0.1:9/v1/");
    spec.api = ApiFlavor::AnthropicMessages;
    spec.capabilities.prompt_cache = true;
    spec.prompt_cache_field = Some(PromptCacheField::CacheControlAuto);
    let provider = HttpProvider::from_spec(spec);
    for cache in [PromptCache::Off, PromptCache::Auto] {
        let mut request = sample_request();
        request.provider = "anthropic".into();
        request.seed = None;
        request.prompt_cache = cache;
        request.cache_write = CacheWritePolicy::Forbid;
        let error = provider
            .complete(request)
            .await
            .expect_err("Anthropic cannot guarantee writes are disabled");
        assert!(
            error
                .to_string()
                .contains("cannot guarantee no cache writes"),
            "unexpected error: {error}"
        );
    }
}

#[tokio::test]
async fn unsupported_retention_fails_before_network() {
    let mut spec = spec_with_base_url("no-retention", "http://127.0.0.1:9/v1/");
    spec.capabilities.prompt_cache = true;
    spec.prompt_cache_field = Some(PromptCacheField::PromptCacheKey);
    let provider = HttpProvider::from_spec(spec);
    let mut request = sample_request();
    request.provider = "no-retention".into();
    request.seed = None;
    request.prompt_cache = PromptCache::Auto;
    request.cache_write = CacheWritePolicy::Allow;
    request.cache_retention = Some(CacheRetention::Extended);
    let error = provider
        .complete(request)
        .await
        .expect_err("retention without a declared mechanism must fail");
    assert!(
        error
            .to_string()
            .contains("does not declare an extended-retention mechanism"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn retention_requires_auto_and_allow_before_network() {
    let mut spec = spec_with_base_url("retention-combo", "http://127.0.0.1:9/v1/");
    spec.capabilities.prompt_cache = true;
    spec.prompt_cache_field = Some(PromptCacheField::PromptCacheKey);
    spec.prompt_cache_retention = Some(PromptCacheRetention::Retention24h);
    let provider = HttpProvider::from_spec(spec);
    // Extended with Off contradicts the combination rule.
    let mut off = sample_request();
    off.provider = "retention-combo".into();
    off.seed = None;
    off.prompt_cache = PromptCache::Off;
    off.cache_retention = Some(CacheRetention::Extended);
    let error = provider
        .complete(off)
        .await
        .expect_err("retention with cache=off must fail");
    assert!(
        error.to_string().contains("requires cache ="),
        "unexpected error: {error}"
    );
    // Extended with Forbid contradicts the combination rule.
    let mut forbid = sample_request();
    forbid.provider = "retention-combo".into();
    forbid.seed = None;
    forbid.prompt_cache = PromptCache::Auto;
    forbid.cache_write = CacheWritePolicy::Forbid;
    forbid.cache_retention = Some(CacheRetention::Extended);
    let error = provider
        .complete(forbid)
        .await
        .expect_err("retention with forbid must fail");
    assert!(
        error.to_string().contains("requires cache_write_policy"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn system_one_rejects_advanced_cache_before_network() {
    let mut spec = spec_with_base_url("decisions", "http://127.0.0.1:9/v1/");
    spec.api = ApiFlavor::SystemOne;
    spec.capabilities = Capabilities::default();
    let provider = HttpProvider::from_spec(spec);
    for (prompt_cache, cache_write, cache_retention, hint) in [
        (
            PromptCache::Auto,
            CacheWritePolicy::Allow,
            None,
            "cache=auto",
        ),
        (PromptCache::Off, CacheWritePolicy::Forbid, None, "forbid"),
        (
            PromptCache::Auto,
            CacheWritePolicy::Allow,
            Some(CacheRetention::Extended),
            "retention",
        ),
    ] {
        let mut request = sample_request();
        request.provider = "decisions".into();
        request.seed = None;
        request.temperature = None;
        request.prompt_cache = prompt_cache;
        request.cache_write = cache_write;
        request.cache_retention = cache_retention;
        let error = provider
            .complete(request)
            .await
            .expect_err("system_one must reject advanced cache policies");
        assert!(
            error.to_string().contains("system_one"),
            "{hint}: unexpected error: {error}"
        );
    }
}

#[test]
fn fallback_routes_are_revalidated_per_route() {
    // Same advanced request against two rows: the declaring row validates,
    // the row without the mechanism refuses. The gateway runs this check
    // per route before dispatch, so every fallback is revalidated.
    let mut supported = spec_with_base_url("primary", "http://127.0.0.1:9/v1/");
    supported.capabilities.prompt_cache = true;
    supported.prompt_cache_field = Some(PromptCacheField::PromptCacheKey);
    supported.prompt_cache_explicit_mode = true;
    let primary = HttpProvider::from_spec(supported);
    let mut missing = spec_with_base_url("fallback", "http://127.0.0.1:9/v1/");
    missing.capabilities.prompt_cache = true;
    missing.prompt_cache_field = Some(PromptCacheField::PromptCacheKey);
    let fallback = HttpProvider::from_spec(missing);
    let capabilities = Capabilities {
        prompt_cache: true,
        ..Capabilities::default()
    };
    let mut request = sample_request();
    request.prompt_cache = PromptCache::Auto;
    request.cache_write = CacheWritePolicy::Forbid;
    request.model = "model".into();
    assert!(
        primary
            .check_cache_policy(&request, &primary.capabilities_for_model("model"))
            .is_ok(),
        "primary declares explicit mode"
    );
    let _ = &capabilities;
    let error = fallback
        .check_cache_policy(&request, &fallback.capabilities_for_model("model"))
        .expect_err("fallback without explicit mode must fail");
    assert!(
        error.to_string().contains("cannot disable caching"),
        "unexpected error: {error}"
    );
}

#[test]
fn supported_forbid_and_retention_validate_per_route() {
    let mut spec = spec_with_base_url("extended", "http://127.0.0.1:9/v1/");
    spec.capabilities.prompt_cache = true;
    spec.prompt_cache_field = Some(PromptCacheField::PromptCacheKey);
    spec.prompt_cache_retention = Some(PromptCacheRetention::Retention24h);
    spec.prompt_cache_explicit_mode = true;
    let provider = HttpProvider::from_spec(spec);
    let capabilities = provider.capabilities_for_model("model");
    let mut forbid = sample_request();
    forbid.model = "model".into();
    forbid.prompt_cache = PromptCache::Auto;
    forbid.cache_write = CacheWritePolicy::Forbid;
    let (retention, explicit) = provider
        .check_cache_policy(&forbid, &capabilities)
        .expect("declared explicit mode must validate");
    assert_eq!(retention, None);
    assert!(explicit);
    let mut extended = sample_request();
    extended.model = "model".into();
    extended.prompt_cache = PromptCache::Auto;
    extended.cache_write = CacheWritePolicy::Allow;
    extended.cache_retention = Some(CacheRetention::Extended);
    let (retention, explicit) = provider
        .check_cache_policy(&extended, &capabilities)
        .expect("declared retention must validate");
    assert_eq!(retention, Some(PromptCacheRetention::Retention24h));
    assert!(!explicit);
}

#[test]
fn default_cache_controls_are_omitted_from_serialized_requests() {
    let request = sample_request();
    let defaults = serde_json::to_value(&request).expect("request should serialize");
    assert!(defaults.get("cache_write").is_none());
    assert!(defaults.get("cache_retention").is_none());

    let mut explicit = request;
    explicit.cache_write = CacheWritePolicy::Forbid;
    explicit.cache_retention = Some(CacheRetention::Extended);
    let explicit = serde_json::to_value(&explicit).expect("explicit controls should serialize");
    assert_eq!(explicit["cache_write"], "forbid");
    assert_eq!(explicit["cache_retention"], "extended");
}

#[test]
fn subscription_auth_section_is_strict_and_keeps_shipped_defaults() {
    let empty = ProvidersFile::parse("").expect("an empty registry must parse");
    assert_eq!(empty.subscription_auth, None);
    let file = ProvidersFile::parse(
        "[subscription_auth]\nissuer = \"https://issuer.example\"\nresource = \"https://api.example/v1\"\nscopes = [\"custom.read\"]\nclient_id_hint = \"agent\"\n",
    )
    .expect("a configured subscription auth section must parse");
    let config = file.subscription_auth.expect("section must be retained");
    assert_eq!(config.issuer(), "https://issuer.example");
    assert_eq!(config.resource(), "https://api.example/v1");
    assert_eq!(config.scopes(), vec!["custom.read"]);
    assert_eq!(config.client_id_hint(), "agent");
    assert_eq!(
        config.registration_client_id(),
        policy::DEFAULT_REGISTRATION_CLIENT_ID
    );

    for source in [
        "[subscription_auth]\nauthorization_endpoint = \"https://issuer.example/authorize\"\n",
        "[subscription_auth]\nissuer = \"http://issuer.example\"\n",
    ] {
        let error =
            ProvidersFile::parse(source).expect_err("refused section must fail the registry");
        assert!(error.contains("invalid providers registry"), "{error}");
    }
}

#[test]
fn operational_limits_section_is_strict_and_preserves_defaults() {
    let file = ProvidersFile::parse(
        "[operational_limits]\nagent_tool_calls = 4\nretry_backoff_ms = 100\n",
    )
    .expect("a narrowed deployment ceiling must parse");
    let limits = file
        .operational_limits
        .expect("the section must be retained for installation");
    assert_eq!(
        limits,
        policy::OperationalLimits {
            agent_tool_calls: 4,
            retry_backoff_ms: 100,
            ..Default::default()
        }
    );

    for key in ["max_calls", "max_skill_library_files"] {
        let text = format!("[operational_limits]\n{key} = 4\n");
        let unknown = ProvidersFile::parse(&text)
            .expect_err("unknown operational key must refuse the registry");
        assert!(unknown.contains("unknown field"), "{unknown}");
    }

    // The configured values are the effective ceilings: raising above the
    // defaults parses and validates so a deployment can declare an eleventh
    // tool call and a larger skill library.
    let raised = ProvidersFile::parse(
        "[operational_limits]\nagent_tool_calls = 11\nmax_skill_library_entries = 8192\npatch_target_bytes = 16777216\naudit_tool_value_bytes = 65536\ndirect_mcp_tool_value_bytes = 131072\nprovider_request_timeout_seconds = 600\ncatalog_fetch_timeout_seconds = 120\n",
    )
    .expect("a raised deployment ceiling must parse");
    let limits = raised
        .operational_limits
        .expect("the raised section must be retained");
    assert_eq!(limits.agent_tool_calls, 11);
    assert_eq!(limits.max_skill_library_entries, 8192);
    assert_eq!(limits.patch_target_bytes, 16 * 1024 * 1024);
    assert_eq!(limits.audit_tool_value_bytes, 64 * 1024);
    assert_eq!(limits.direct_mcp_tool_value_bytes, 128 * 1024);
    assert_eq!(limits.provider_request_timeout_seconds, 600);
    assert_eq!(limits.catalog_fetch_timeout_seconds, 120);
    assert_eq!(
        policy::effective_provider_timeout_seconds(None, &limits),
        600
    );
    assert_eq!(
        policy::catalog_fetch_timeout(&limits),
        Duration::from_secs(120)
    );
    limits
        .validate()
        .expect("raising above the defaults must validate");

    let tightened = ProvidersFile::parse(
        "[operational_limits]\nprovider_request_timeout_seconds = 45\ncatalog_fetch_timeout_seconds = 5\n",
    )
    .expect("a tightened timeout must parse");
    let limits = tightened
        .operational_limits
        .expect("the tightened section must be retained");
    assert_eq!(
        policy::effective_provider_timeout_seconds(None, &limits),
        45
    );
    assert_eq!(
        policy::catalog_fetch_timeout(&limits),
        Duration::from_secs(5)
    );
    // Row-level values still win over the deployment default.
    assert_eq!(
        policy::effective_provider_timeout_seconds(Some(3), &limits),
        3
    );

    for key in [
        "provider_request_timeout_seconds",
        "catalog_fetch_timeout_seconds",
        "audit_tool_value_bytes",
        "agent_tool_calls",
        "max_skill_library_entries",
        "output_artifact_limit",
    ] {
        let text = format!("[operational_limits]\n{key} = 0\n");
        let error = ProvidersFile::parse(&text).expect_err("a zero bound must refuse the registry");
        assert!(error.contains(key), "{error}");
    }
    for key in [
        "provider_request_timeout_seconds",
        "catalog_fetch_timeout_seconds",
    ] {
        let text = format!("[operational_limits]\n{key}_typo = 30\n");
        let error = ProvidersFile::parse(&text)
            .expect_err("an unknown timeout key must refuse the registry");
        assert!(error.contains("unknown field"), "{error}");
    }
}

#[test]
fn operational_limits_section_accepts_output_bounds() {
    let file = ProvidersFile::parse(
        r#"
[operational_limits]
file_count_limit = 64
output_file_limit_bytes = 4096
output_total_limit_bytes = 16384
output_artifact_limit = 16
"#,
    )
    .expect("nonzero output bounds must parse");
    assert_eq!(
        file.operational_limits,
        Some(policy::OperationalLimits {
            file_count_limit: Some(64),
            output_file_limit_bytes: Some(4096),
            output_total_limit_bytes: Some(16384),
            output_artifact_limit: Some(16),
            ..Default::default()
        })
    );
}

#[path = "tests/retry_policy.rs"]
mod retry_policy;
