use model::{ProviderSearchAction, ProviderSearchEvent, UrlCitation};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use tokio::sync::mpsc;

use crate::parse::{
    is_web_search_call, parse_message_citations, parse_responses_response, parse_web_search_event,
};
use crate::provider::{ApiFlavor, WebSearchBilling};
use crate::types::{ChatContent, ChatResponse, ChatStreamEvent, LlmError, StopReason, TokenUsage};

/// Emits one ingest delta without ever blocking. The gate path drains only
/// between ingest calls, so a blocking send would deadlock the stream loop
/// on a fan-out chunk (many tool-call deltas in one SSE value) instead of
/// failing. A full channel fails closed with a loud error; a closed
/// receiver keeps its existing error.
fn send_text_delta(events: &mpsc::Sender<ChatStreamEvent>, text: &str) -> Result<(), LlmError> {
    use tokio::sync::mpsc::error::TrySendError;
    events
        .try_send(ChatStreamEvent::TextDelta {
            text: text.to_string(),
        })
        .map_err(|error| match error {
            TrySendError::Closed(_) => LlmError::new("LLM stream receiver closed"),
            TrySendError::Full(_) => {
                LlmError::new("LLM provider stream fan-out exceeded the ingest channel capacity")
            }
        })
}

pub(crate) enum HttpStreamAccumulator {
    Chat(ChatCompletionAccumulator),
    Responses(ResponsesAccumulator),
    Anthropic(AnthropicAccumulator),
}

impl HttpStreamAccumulator {
    pub(crate) fn new(
        api: ApiFlavor,
        provider_web_search: bool,
        billing: WebSearchBilling,
    ) -> Result<Self, LlmError> {
        Ok(match api {
            ApiFlavor::SystemOne => {
                return Err(LlmError::new("system_one does not support streaming"));
            }
            ApiFlavor::ChatCompletions => Self::Chat(ChatCompletionAccumulator::default()),
            ApiFlavor::Responses => Self::Responses(ResponsesAccumulator {
                provider_web_search,
                billing,
                ..ResponsesAccumulator::default()
            }),
            ApiFlavor::AnthropicMessages => Self::Anthropic(AnthropicAccumulator {
                opted_in: provider_web_search,
                billing,
                ..Default::default()
            }),
        })
    }

    pub(crate) async fn ingest(
        &mut self,
        value: Value,
        events: &mpsc::Sender<ChatStreamEvent>,
    ) -> Result<Option<ChatResponse>, LlmError> {
        match self {
            Self::Chat(accumulator) => {
                accumulator.ingest(&value, events).await?;
                Ok(None)
            }
            Self::Responses(accumulator) => accumulator.ingest(value, events).await,
            Self::Anthropic(accumulator) => {
                accumulator.ingest(&value, events).await?;
                Ok(None)
            }
        }
    }

    /// A validated snapshot, not a sum of the provider's cumulative updates.
    pub(crate) fn reported_usage(&self) -> Option<TokenUsage> {
        match self {
            Self::Chat(accumulator) if !accumulator.usage_invalid => accumulator.usage.clone(),
            Self::Anthropic(accumulator) if !accumulator.usage_invalid => Some(TokenUsage {
                output: accumulator.output_tokens?,
                ..accumulator.input_usage.clone()?
            }),
            // Responses supplies usage only in the terminal response.
            _ => None,
        }
    }

    pub(crate) fn finish(self) -> Result<ChatResponse, LlmError> {
        match self {
            Self::Chat(accumulator) => accumulator.finish(),
            Self::Responses(_) => Err(LlmError::invalid_response(
                "Responses API stream ended without terminal response",
            )),
            Self::Anthropic(accumulator) => accumulator.finish(),
        }
    }
}

#[derive(Default)]
struct PartialToolCall {
    id: String,
    name: String,
    arguments: String,
}

impl PartialToolCall {
    fn finish(self, api: &str, allow_partial: bool) -> Result<(String, String, Value), LlmError> {
        if self.id.is_empty() || self.name.is_empty() {
            return Err(LlmError::invalid_response(format!(
                "{api} stream returned an incomplete tool call"
            )));
        }
        let args = serde_json::from_str(&self.arguments)
            .or_else(|error| {
                if allow_partial {
                    Ok(Value::String(self.arguments)) // Retain partial arguments, never executable.
                } else {
                    Err(error)
                }
            })
            .map_err(|_| {
                LlmError::invalid_response(format!("{api} stream returned invalid tool arguments"))
            })?;
        Ok((self.id, self.name, args))
    }
}

fn block_index(value: &Value) -> usize {
    value
        .get("index")
        .and_then(Value::as_u64)
        .unwrap_or_default() as usize
}

fn required_block_index(value: &Value) -> Result<usize, LlmError> {
    value["index"]
        .as_u64()
        .and_then(|index| usize::try_from(index).ok())
        .ok_or_else(|| LlmError::invalid_response("Anthropic stream block omitted a valid index"))
}

#[derive(Default)]
pub(crate) struct ChatCompletionAccumulator {
    text: String,
    tool_calls: BTreeMap<usize, PartialToolCall>,
    usage: Option<TokenUsage>,
    usage_invalid: bool,
    stop: Option<StopReason>,
    refused: bool,
}

impl ChatCompletionAccumulator {
    pub(crate) async fn ingest(
        &mut self,
        value: &Value,
        events: &mpsc::Sender<ChatStreamEvent>,
    ) -> Result<(), LlmError> {
        if let Some(usage) = value.get("usage").filter(|usage| !usage.is_null()) {
            match crate::usage::openai_usage(usage, true) {
                Ok(usage) => self.usage = Some(usage),
                Err(_) => self.usage_invalid = true,
            }
        }
        let Some(choice) = value
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|choices| choices.first())
        else {
            return Ok(());
        };
        let delta = choice.get("delta").unwrap_or(&Value::Null);
        // Refusal deltas join the text stream but keep their classification:
        // like the direct parser, any nonempty refusal wins as Refusal at
        // finish regardless of finish_reason.
        for (field, is_refusal) in [("content", false), ("refusal", true)] {
            if let Some(text) = delta.get(field).and_then(Value::as_str)
                && !text.is_empty()
            {
                self.text.push_str(text);
                self.refused |= is_refusal;
                send_text_delta(events, text)?;
            }
        }
        for call in delta
            .get("tool_calls")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let index = block_index(call);
            let partial = self.tool_calls.entry(index).or_default();
            if let Some(id) = call.get("id").and_then(Value::as_str) {
                partial.id.push_str(id);
            }
            if let Some(function) = call.get("function") {
                if let Some(name) = function.get("name").and_then(Value::as_str) {
                    partial.name.push_str(name);
                }
                if let Some(arguments) = function.get("arguments").and_then(Value::as_str) {
                    partial.arguments.push_str(arguments);
                }
            }
        }
        if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
            self.stop = Some(parse_openai_stop_reason(reason)?);
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<ChatResponse, LlmError> {
        let mut content = Vec::new();
        if !self.text.is_empty() {
            content.push(ChatContent::Text(self.text));
        }
        for (_, call) in self.tool_calls {
            let (id, name, args) = call.finish("OpenAI-compatible", false)?;
            content.push(ChatContent::ToolCall { id, name, args });
        }
        if content.is_empty() {
            return Err(LlmError::invalid_response(
                "OpenAI-compatible stream did not include text or tool calls",
            ));
        }
        let stop = self.stop.ok_or_else(|| {
            LlmError::invalid_response("OpenAI-compatible stream did not include finish_reason")
        })?;
        // Direct-parser parity: a nonempty refusal classifies as Refusal even
        // when finish_reason says otherwise.
        let stop = if self.refused {
            StopReason::Refusal
        } else {
            stop
        };
        if self.usage_invalid {
            return Err(LlmError::invalid_response(
                "OpenAI-compatible stream returned invalid usage",
            ));
        }
        Ok(ChatResponse::new(
            content,
            self.usage.ok_or_else(|| {
                LlmError::invalid_response("OpenAI-compatible stream did not include usage")
            })?,
            stop,
        ))
    }
}

fn parse_openai_stop_reason(reason: &str) -> Result<StopReason, LlmError> {
    match reason {
        "stop" => Ok(StopReason::EndTurn),
        "tool_calls" => Ok(StopReason::ToolUse),
        "length" => Ok(StopReason::MaxTokens),
        "content_filter" => Ok(StopReason::Refusal),
        _ => Err(LlmError::invalid_response(
            "OpenAI-compatible stream returned an unknown finish_reason",
        )),
    }
}

/// Retains streamed hosted-search actions and citations when terminal output is
/// absent. Only OpenAI billing may derive calls from observed search actions;
/// other modes need provider usage even when action events are available.
#[derive(Default)]
pub(crate) struct ResponsesAccumulator {
    provider_web_search: bool,
    billing: WebSearchBilling,
    events: Vec<ProviderSearchEvent>,
    citations: Vec<UrlCitation>,
    calls: Option<u64>,
}

impl ResponsesAccumulator {
    async fn ingest(
        &mut self,
        value: Value,
        events: &mpsc::Sender<ChatStreamEvent>,
    ) -> Result<Option<ChatResponse>, LlmError> {
        match value.get("type").and_then(Value::as_str) {
            Some("response.output_text.delta") | Some("response.refusal.delta") => {
                if let Some(text) = value.get("delta").and_then(Value::as_str)
                    && !text.is_empty()
                {
                    send_text_delta(events, text)?;
                }
                Ok(None)
            }
            Some("response.output_item.done") => {
                self.ingest_output_item(&value)?;
                Ok(None)
            }
            Some("response.completed") | Some("response.incomplete") => {
                let kind = value
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("response.completed");
                let has_output = value
                    .pointer("/response/output")
                    .is_some_and(Value::is_array);
                let response = value
                    .get("response")
                    .cloned()
                    .ok_or_else(|| {
                        LlmError::invalid_response(format!("{kind} did not include response"))
                    })
                    .and_then(|response| {
                        parse_responses_response(response, self.provider_web_search, self.billing)
                    })?;
                Ok(Some(self.merge(response, has_output)))
            }
            _ => Ok(None),
        }
    }

    /// Reads one finished output item. The items are the same ones the
    /// terminal response carries, so the outcome does not depend on which
    /// of the two the provider sent.
    fn ingest_output_item(&mut self, value: &Value) -> Result<(), LlmError> {
        if !self.provider_web_search {
            return Ok(());
        }
        let Some(item) = value.get("item") else {
            return Ok(());
        };
        if is_web_search_call(item) {
            let event = parse_web_search_event(item)?;
            if self.billing == WebSearchBilling::OpenaiSearchActions
                && event.action == ProviderSearchAction::Search
            {
                self.calls = Some(self.calls.unwrap_or_default().saturating_add(1));
            }
            self.events.push(event);
        }
        if item.get("type").and_then(Value::as_str) == Some("message") {
            self.citations.extend(parse_message_citations(item)?);
        }
        Ok(())
    }

    /// The terminal response is authoritative when it carries the output
    /// array. Without one, the items the stream reported are the outcome.
    fn merge(&self, mut response: ChatResponse, has_output: bool) -> ChatResponse {
        if let Some(outcome) = response.web_search.as_mut()
            && !has_output
        {
            if self.billing == WebSearchBilling::OpenaiSearchActions {
                outcome.calls = self.calls;
            }
            outcome.events = self.events.clone();
            outcome.citations = self.citations.clone();
        }
        response
    }
}

#[derive(Default)]
pub(crate) struct AnthropicAccumulator {
    opted_in: bool,
    billing: WebSearchBilling,
    blocks: BTreeMap<usize, AnthropicBlock>,
    input_usage: Option<TokenUsage>,
    usage_invalid: bool,
    output_tokens: Option<u64>,
    search_requests: Option<u64>,
    stop: Option<String>,
    message_complete: bool,
}

#[derive(Default)]
struct AnthropicBlock {
    value: Value,
    partial_json: String,
    closed: bool,
}

fn append_string(field: &mut Value, suffix: &str) -> Result<(), LlmError> {
    match field {
        Value::String(text) => text.push_str(suffix),
        Value::Null => *field = Value::String(suffix.into()),
        _ => {
            return Err(LlmError::invalid_response(
                "Anthropic stream delta had an invalid destination",
            ));
        }
    }
    Ok(())
}

impl AnthropicAccumulator {
    pub(crate) async fn ingest(
        &mut self,
        value: &Value,
        events: &mpsc::Sender<ChatStreamEvent>,
    ) -> Result<(), LlmError> {
        let invalid = |message| LlmError::invalid_response(message);
        match value["type"].as_str() {
            Some("message_start") => {
                let usage = &value["message"]["usage"];
                match crate::usage::anthropic_input(usage) {
                    Ok(usage) => self.input_usage = Some(usage),
                    Err(_) => self.usage_invalid = true,
                }
                if usage.get("output_tokens").is_some() {
                    self.update_output(usage);
                }
                self.search_requests = crate::anthropic::search_requests(usage, self.billing);
            }
            Some("content_block_start") => {
                let index = if self.opted_in {
                    required_block_index(value)?
                } else {
                    block_index(value)
                };
                let block = &value["content_block"];
                if !block.is_object()
                    || self
                        .blocks
                        .insert(
                            index,
                            AnthropicBlock {
                                value: block.clone(),
                                ..Default::default()
                            },
                        )
                        .is_some()
                {
                    return Err(invalid(
                        "Anthropic stream started an invalid or duplicate block",
                    ));
                }
                if let Some(text) = block["text"].as_str().filter(|text| !text.is_empty()) {
                    send_text_delta(events, text)?;
                }
            }
            Some("content_block_delta") => {
                let delta = &value["delta"];
                let index = if self.opted_in {
                    required_block_index(value)?
                } else {
                    block_index(value)
                };
                let block = if self.opted_in {
                    self.blocks
                        .get_mut(&index)
                        .filter(|block| !block.closed)
                        .ok_or_else(|| {
                            invalid("Anthropic stream sent a delta outside a content block")
                        })?
                } else {
                    self.blocks.entry(index).or_insert_with(|| AnthropicBlock {
                        value: json!({"type":"text"}),
                        ..Default::default()
                    })
                };
                match delta["type"].as_str() {
                    Some("text_delta" | "refusal_delta") => {
                        if let Some(text) = delta["text"].as_str() {
                            append_string(&mut block.value["text"], text)?;
                            send_text_delta(events, text)?;
                        }
                    }
                    Some("input_json_delta") => {
                        if let Some(json) = delta["partial_json"].as_str() {
                            block.partial_json.push_str(json);
                        }
                    }
                    Some("thinking_delta" | "signature_delta") => {
                        let field = if delta["type"] == "thinking_delta" {
                            "thinking"
                        } else {
                            "signature"
                        };
                        if let Some(text) = delta[field].as_str() {
                            append_string(&mut block.value[field], text)?;
                        }
                    }
                    Some("citations_delta") => {
                        let citations = &mut block.value["citations"];
                        if citations.is_null() {
                            *citations = json!([]);
                        }
                        let citation = delta
                            .get("citation")
                            .filter(|citation| citation.is_object())
                            .ok_or_else(|| invalid("Anthropic stream sent an invalid citation"))?;
                        citations
                            .as_array_mut()
                            .ok_or_else(|| invalid("Anthropic stream had invalid citations"))?
                            .push(citation.clone());
                    }
                    _ => {}
                }
            }
            Some("content_block_stop") => {
                let index = if self.opted_in {
                    required_block_index(value)?
                } else {
                    block_index(value)
                };
                if self.opted_in {
                    let block = self
                        .blocks
                        .get_mut(&index)
                        .filter(|block| !block.closed)
                        .ok_or_else(|| invalid("Anthropic stream stopped an unknown block"))?;
                    block.closed = true;
                } else if let Some(block) = self.blocks.get_mut(&index) {
                    block.closed = true;
                }
            }
            Some("message_delta") => {
                let usage = &value["usage"];
                if let Some(previous) = &self.input_usage {
                    match crate::usage::anthropic_update(usage, previous) {
                        Ok(usage) => self.input_usage = Some(usage),
                        Err(_) => self.usage_invalid = true,
                    }
                }
                self.update_output(usage);
                if usage.get("server_tool_use").is_some() {
                    self.search_requests = crate::anthropic::search_requests(usage, self.billing);
                }
                if let Some(stop) = value.pointer("/delta/stop_reason").and_then(Value::as_str) {
                    crate::anthropic::parse_stop_reason(stop)?;
                    self.stop = Some(stop.to_owned());
                }
            }
            Some("message_stop") => self.message_complete = true,
            _ => {}
        }
        Ok(())
    }

    fn update_output(&mut self, usage: &Value) {
        match crate::usage::count(usage, "output_tokens", true) {
            Ok(output) => self.output_tokens = Some(output),
            Err(_) => self.usage_invalid = true,
        }
    }

    pub(crate) fn finish(self) -> Result<ChatResponse, LlmError> {
        let invalid = |message| LlmError::invalid_response(message);
        if self.usage_invalid {
            return Err(invalid("Anthropic stream included invalid usage"));
        }
        let stop = self
            .stop
            .ok_or_else(|| invalid("Anthropic stream did not include stop_reason"))?;
        if self.opted_in
            && (!self.message_complete || self.blocks.values().any(|block| !block.closed))
        {
            return Err(invalid(
                "Anthropic hosted search stream ended before its message or blocks completed",
            ));
        }
        let mut blocks = Vec::with_capacity(self.blocks.len());
        for mut block in self.blocks.into_values() {
            if !block.partial_json.is_empty() {
                block.value["input"] = serde_json::from_str(&block.partial_json)
                    .or_else(|error| {
                        if stop == "model_context_window_exceeded" {
                            Ok(Value::String(block.partial_json)) // Retain, never execute.
                        } else {
                            Err(error)
                        }
                    })
                    .map_err(|_| invalid("Anthropic stream returned invalid tool input JSON"))?;
            }
            blocks.push(block.value);
        }
        crate::anthropic::parse_blocks(
            Value::Array(blocks),
            &stop,
            TokenUsage {
                output: self
                    .output_tokens
                    .ok_or_else(|| invalid("Anthropic stream did not include output usage"))?,
                ..self
                    .input_usage
                    .ok_or_else(|| invalid("Anthropic stream did not include input usage"))?
            },
            self.opted_in,
            self.search_requests,
        )
    }
}
