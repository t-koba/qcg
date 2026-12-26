//! Anthropic Messages web search (`web_search_20250305`) and continuation state.
use std::collections::{BTreeMap, BTreeSet};

use model::{ProviderSearchEvent, ProviderWebSearch, ProviderWebSearchOutcome, UrlCitation};
use serde::Serialize;
use serde_json::{Value, json};

use crate::provider::{ApiFlavor, WebSearchBilling};
use crate::{
    ChatContent, ChatMessage, ChatRequest, ChatResponse, LlmError, StopReason, TokenUsage,
};

const STATE_TYPE: &str = "qcg.anthropic_messages";

#[derive(Serialize)]
struct State<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    provider: &'a str,
    model: &'a str,
    paused: bool,
    turn_open: bool,
    blocks: Vec<Value>,
}

fn envelope(items: &[Value]) -> Option<&Value> {
    items.first().filter(|item| item["type"] == STATE_TYPE)
}

pub(crate) fn validate_state(req: &ChatRequest, api: ApiFlavor) -> Result<(), LlmError> {
    for message in &req.messages {
        let Some(items) = &message.provider_state else {
            continue;
        };
        match (api, envelope(items)) {
            (ApiFlavor::AnthropicMessages, Some(value)) => {
                if items.len() != 1
                    || value["provider"] != req.provider
                    || value["model"] != req.model
                    || value["paused"].as_bool().is_none()
                    || value["turn_open"].as_bool().is_none()
                    || (value["paused"] == true && value["turn_open"] != true)
                    || value["blocks"].as_array().is_none_or(Vec::is_empty)
                {
                    return Err(LlmError::new(
                        "Anthropic assistant state must be replayed on its original provider and model",
                    ));
                }
            }
            (ApiFlavor::Responses, None) => {}
            _ => return Err(LlmError::new("provider state is not valid for this API")),
        }
    }
    if api == ApiFlavor::AnthropicMessages && req.provider_web_search.is_none() {
        let history = history(req)?;
        if history
            .calls
            .iter()
            .any(|id| !history.results.contains_key(*id))
        {
            return Err(LlmError::new(
                "Anthropic server search continuation requires provider web search opt-in",
            ));
        }
    }
    Ok(())
}

pub(crate) fn state_blocks(message: &ChatMessage) -> Option<&Vec<Value>> {
    envelope(message.provider_state.as_deref()?)?["blocks"].as_array()
}

pub(crate) fn tool(search: &ProviderWebSearch, max_uses: u32) -> Value {
    let mut tool = json!({"type":"web_search_20250305", "name":"web_search", "max_uses":max_uses});
    if !search.allowed_domains.is_empty() {
        tool["allowed_domains"] = json!(search.allowed_domains);
    }
    if !search.blocked_domains.is_empty() {
        tool["blocked_domains"] = json!(search.blocked_domains);
    }
    if let Some(location) = &search.user_location {
        let mut value = json!({"type":"approximate"});
        for (name, field) in [
            ("country", &location.country),
            ("region", &location.region),
            ("city", &location.city),
            ("timezone", &location.timezone),
        ] {
            if let Some(field) = field {
                value[name] = json!(field);
            }
        }
        tool["user_location"] = value;
    }
    tool
}

fn search_use(block: &Value) -> bool {
    block["type"] == "server_tool_use" && block["name"] == "web_search"
}

// Count attempts against the turn cap, never for billing. A provider-rejected
// max_uses_exceeded attempt consumes no billable search, but still uses local
// continuation allowance so repeated denials cannot extend the turn.
#[derive(Default)]
struct Searches<'a> {
    calls: BTreeSet<&'a str>,
    results: BTreeMap<&'a str, Option<&'a str>>,
}

impl<'a> Searches<'a> {
    fn record(&mut self, block: &'a Value) -> Result<(), LlmError> {
        let invalid = |message| LlmError::invalid_response(message);
        if search_use(block) {
            let id = block["id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| invalid("Anthropic web search use is missing its id"))?;
            if !self.calls.insert(id) {
                return Err(invalid("Anthropic repeated a web search tool use id"));
            }
        } else if block["type"] == "web_search_tool_result" {
            let id = block["tool_use_id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| invalid("Anthropic web search result is missing its tool use id"))?;
            let result = &block["content"];
            let code = if result.is_array() {
                None
            } else if result["type"] == "web_search_tool_result_error" {
                let code = result["error_code"]
                    .as_str()
                    .filter(|code| !code.is_empty())
                    .ok_or_else(|| {
                        invalid("Anthropic web search result error is missing its code")
                    })?;
                if crate::retry::sanitize_provider_error_code(code).as_deref() != Some(code) {
                    return Err(invalid(
                        "Anthropic web search result error has an invalid code",
                    ));
                }
                Some(code)
            } else {
                return Err(invalid("Anthropic web search result has invalid content"));
            };
            if !self.calls.contains(id) || self.results.insert(id, code).is_some() {
                return Err(invalid(
                    "Anthropic web search result does not match a pending use",
                ));
            }
        }
        Ok(())
    }
}

fn history(req: &ChatRequest) -> Result<Searches<'_>, LlmError> {
    let mut history = Searches::default();
    // Anthropic keeps one turn open across both pause_turn and client-tool
    // results. Count only state in that trailing turn, not earlier turns in
    // the transcript.
    let turn_open = req.messages.last().is_some_and(|message| {
        message.role == "tool"
            || message
                .provider_state
                .as_deref()
                .and_then(envelope)
                .is_some_and(|state| state["turn_open"] == true)
    });
    let mut segments = Vec::new();
    for message in req.messages.iter().rev() {
        if !turn_open {
            break;
        }
        if message.role == "tool" {
            continue;
        }
        let Some(state) = message.provider_state.as_deref().and_then(envelope) else {
            break;
        };
        if state["turn_open"] != true {
            break;
        }
        segments.push(state);
    }
    // Walk back to find this turn's boundary, then replay its blocks in wire
    // order: a later segment may contain the result for an earlier search use.
    for state in segments.into_iter().rev() {
        for block in state["blocks"].as_array().into_iter().flatten() {
            history.record(block)?;
        }
    }
    Ok(history)
}

#[cfg(test)]
pub(crate) fn remaining_uses(
    req: &ChatRequest,
    search: &ProviderWebSearch,
) -> Result<u32, LlmError> {
    Ok(remaining(search, history(req)?.calls.len()))
}

// Keep Anthropic's total turn cap unchanged across continuations. Its server
// tracks earlier requests; pending server calls still need their tool declared.
pub(crate) fn tool_max_uses(
    req: &ChatRequest,
    search: &ProviderWebSearch,
) -> Result<Option<u32>, LlmError> {
    let history = history(req)?;
    let pending = history
        .calls
        .iter()
        .any(|id| !history.results.contains_key(*id));
    Ok((pending || remaining(search, history.calls.len()) > 0).then_some(search.max_calls))
}

fn remaining(search: &ProviderWebSearch, attempted: usize) -> u32 {
    search
        .max_calls
        .saturating_sub(u32::try_from(attempted).unwrap_or(u32::MAX))
}

#[cfg(test)]
pub(crate) fn parse_anthropic_response(mut value: Value) -> Result<ChatResponse, LlmError> {
    parse_response(&mut value, false, WebSearchBilling::Unknown)
}

pub(crate) fn response_usage(value: &Value) -> Result<TokenUsage, LlmError> {
    let mut usage = crate::usage::anthropic_input(value)?;
    usage.output = crate::usage::count(value, "output_tokens")?;
    Ok(usage)
}

pub(crate) fn parse_response(
    value: &mut Value,
    opted_in: bool,
    billing: WebSearchBilling,
) -> Result<ChatResponse, LlmError> {
    let usage = response_usage(&value["usage"])?;
    let blocks = value
        .as_object_mut()
        .and_then(|message| message.remove("content"))
        .unwrap_or_default();
    parse_blocks(
        blocks,
        value["stop_reason"].as_str().unwrap_or("missing"),
        usage,
        opted_in,
        search_requests(&value["usage"], billing),
    )
}

pub(crate) fn search_requests(usage: &Value, billing: WebSearchBilling) -> Option<u64> {
    if billing != WebSearchBilling::AnthropicWebSearchRequests {
        return None;
    }
    usage
        .pointer("/server_tool_use/web_search_requests")
        .and_then(Value::as_u64)
}

pub(crate) fn parse_blocks(
    blocks: Value,
    reason: &str,
    usage: TokenUsage,
    opted_in: bool,
    calls: Option<u64>,
) -> Result<ChatResponse, LlmError> {
    let stop = parse_stop_reason(reason)?;
    let blocks_ref = blocks.as_array().ok_or_else(|| {
        LlmError::invalid_response("Anthropic response did not include content array")
    })?;
    let mut content = Vec::new();
    let mut structured = None;
    let mut web_search = opted_in.then(|| ProviderWebSearchOutcome {
        calls,
        ..Default::default()
    });
    for block in blocks_ref {
        match block["type"].as_str() {
            Some("text") => {
                if let Some(text) = block["text"].as_str().filter(|text| !text.is_empty()) {
                    content.push(ChatContent::Text(text.to_owned()));
                }
                if let Some(outcome) = web_search.as_mut() {
                    for cite in block["citations"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|cite| cite["type"] == "web_search_result_location")
                    {
                        let url = cite["url"]
                            .as_str()
                            .filter(|url| !url.is_empty())
                            .ok_or_else(|| {
                                LlmError::invalid_response(
                                    "Anthropic web search citation did not include a URL",
                                )
                            })?;
                        outcome.citations.push(UrlCitation {
                            url: url.into(),
                            title: cite["title"].as_str().map(str::to_owned),
                            ..Default::default()
                        });
                    }
                }
            }
            Some("tool_use") => {
                let id = block["id"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| {
                        LlmError::invalid_response("Anthropic tool_use did not include id")
                    })?;
                let name = block["name"].as_str().ok_or_else(|| {
                    LlmError::invalid_response("Anthropic tool_use did not include name")
                })?;
                if name == "response" && stop != StopReason::ModelContextWindowExceeded {
                    let input = block
                        .get("input")
                        .filter(|input| input.is_object())
                        .ok_or_else(|| {
                            LlmError::invalid_response(
                                "Anthropic response tool requires an input object",
                            )
                        })?;
                    if structured.replace(input).is_some() {
                        return Err(LlmError::invalid_response(
                            "Anthropic returned multiple response tool calls",
                        ));
                    }
                } else if name == "response" {
                    content.push(ChatContent::Text(block["input"].to_string()));
                } else {
                    let args = block.get("input").cloned().unwrap_or_else(|| json!({}));
                    content.push(ChatContent::ToolCall {
                        id: id.into(),
                        name: name.into(),
                        args,
                    });
                }
            }
            Some("web_search_tool_result") if !opted_in => {
                return Err(LlmError::invalid_response(
                    "Anthropic returned unsolicited web search results",
                ));
            }
            _ if search_use(block) && !opted_in => {
                return Err(LlmError::invalid_response(
                    "Anthropic returned unsolicited web search use",
                ));
            }
            _ => {}
        }
    }
    let local_call = content
        .iter()
        .any(|item| matches!(item, ChatContent::ToolCall { .. }));
    // The reserved tool is the final answer, not another text fragment.
    // Commentary before it must not win JSON extraction or replace its input.
    if let Some(input) = structured {
        if stop != StopReason::ToolUse || local_call || opted_in {
            return Err(LlmError::invalid_response(
                "Anthropic response tool requires tool_use stop_reason and no other tools",
            ));
        }
        return Ok(ChatResponse::new(
            vec![ChatContent::Text(input.to_string())],
            usage,
            StopReason::EndTurn,
        ));
    }
    if opted_in && stop == StopReason::ToolUse && !local_call {
        return Err(LlmError::invalid_response(
            "Anthropic tool_use stop_reason requires a client tool call",
        ));
    }
    if stop == StopReason::PauseTurn && (!opted_in || local_call) {
        return Err(LlmError::invalid_response(
            "Anthropic pause_turn is only supported for hosted search without client tool calls",
        ));
    }
    if content.is_empty() && stop != StopReason::ModelContextWindowExceeded && !opted_in {
        return Err(LlmError::invalid_response(
            "Anthropic response did not include text or tool calls",
        ));
    }
    let mut response = ChatResponse::new(content, usage, stop);
    response.web_search = web_search;
    if opted_in {
        response.provider_state = Some(blocks);
    }
    Ok(response)
}

/// Validate the provider's progress and seal the lossless wire blocks to the
/// route that produced them. Do not echo the already supplied assistant state.
pub(crate) fn seal_response(
    req: &ChatRequest,
    mut response: ChatResponse,
) -> Result<ChatResponse, LlmError> {
    let (Some(search), Some(outcome), Some(Value::Array(blocks))) = (
        &req.provider_web_search,
        &mut response.web_search,
        response.provider_state.take(),
    ) else {
        return Ok(response);
    };
    let mut history = history(req)?;
    let previous = history.calls.clone();
    let pending = previous
        .iter()
        .filter(|id| !history.results.contains_key(*id))
        .copied()
        .collect::<Vec<_>>();
    for block in &blocks {
        history.record(block)?;
    }
    // The provider reports a refused attempt as a result, but it still counts
    // against the turn's total cap on later continuations.
    let uses = history
        .calls
        .difference(&previous)
        .filter(|id| history.results.get(*id) != Some(&Some("max_uses_exceeded")))
        .count();
    let paused = response.stop == StopReason::PauseTurn;
    let turn_open = matches!(response.stop, StopReason::PauseTurn | StopReason::ToolUse);
    if !turn_open
        && history
            .calls
            .iter()
            .any(|id| !history.results.contains_key(*id))
    {
        return Err(LlmError::invalid_response(
            "Anthropic ended the turn with an unresolved hosted search call",
        ));
    }
    if response.content.is_empty()
        && matches!(response.stop, StopReason::EndTurn | StopReason::ToolUse)
        && history.calls.is_empty()
        && outcome.citations.is_empty()
    {
        return Err(LlmError::invalid_response(
            "Anthropic response did not include text, tool calls, or search evidence",
        ));
    }
    if uses > remaining(search, previous.len()) as usize {
        return Err(LlmError::invalid_response(
            "Anthropic exceeded the hosted search max_calls for this turn",
        ));
    }
    if paused
        && uses == 0
        && !pending
            .into_iter()
            .any(|id| history.results.contains_key(id))
    {
        return Err(LlmError::invalid_response(
            "Anthropic paused without advancing hosted search",
        ));
    }
    // A provider may emit a result for a use in an earlier segment. Publish
    // errors with that same ID without pretending another search was made.
    for block in &blocks {
        if search_use(block) {
            let id = block["id"].as_str().unwrap(); // checked by record
            outcome.events.push(ProviderSearchEvent {
                id: Some(id.into()),
                queries: block
                    .pointer("/input/query")
                    .and_then(Value::as_str)
                    .map(|query| vec![query.into()])
                    .unwrap_or_default(),
                error_code: history
                    .results
                    .get(id)
                    .copied()
                    .flatten()
                    .map(str::to_owned),
                ..Default::default()
            });
        } else if block["type"] == "web_search_tool_result" {
            let id = block["tool_use_id"].as_str().unwrap();
            if previous.contains(id)
                && let Some(code) = history.results[id]
            {
                outcome.events.push(ProviderSearchEvent {
                    id: Some(id.into()),
                    error_code: Some(code.into()),
                    ..Default::default()
                });
            }
        }
    }
    if !blocks.is_empty() && (paused || !history.calls.is_empty() || !outcome.citations.is_empty())
    {
        response.provider_state = Some(json!([State {
            kind: STATE_TYPE,
            provider: &req.provider,
            model: &req.model,
            paused,
            turn_open,
            blocks
        }]));
    }
    Ok(response)
}
pub(crate) fn parse_stop_reason(reason: &str) -> Result<StopReason, LlmError> {
    match reason {
        "end_turn" | "stop_sequence" => Ok(StopReason::EndTurn),
        "pause_turn" => Ok(StopReason::PauseTurn),
        "tool_use" => Ok(StopReason::ToolUse),
        "max_tokens" => Ok(StopReason::MaxTokens),
        "model_context_window_exceeded" => Ok(StopReason::ModelContextWindowExceeded),
        "refusal" => Ok(StopReason::Refusal),
        _ => Err(LlmError::invalid_response(
            "Anthropic response returned an unknown stop_reason",
        )),
    }
}

impl ChatResponse {
    /// The pinned route for a paused Anthropic turn, also retained in memos.
    pub fn paused_anthropic_route(&self) -> Option<(&str, &str, &[Value])> {
        if self.stop != StopReason::PauseTurn {
            return None;
        }
        let items = self.provider_state.as_ref()?.as_array()?;
        let state = envelope(items)?;
        Some((state["provider"].as_str()?, state["model"].as_str()?, items))
    }

    /// Merge already-metered Messages segments for the caller, without
    /// sending accumulated usage or converted citations back to Anthropic.
    pub fn append_anthropic_segment(&mut self, mut next: Self) -> Result<(), LlmError> {
        self.usage = self.usage.checked_add(&next.usage)?;
        self.stop = next.stop;
        self.content.append(&mut next.content);
        if let (Some(left), Some(mut right)) = (&mut self.web_search, next.web_search) {
            left.calls = match (left.calls, right.calls) {
                (Some(left), Some(right)) => Some(left.checked_add(right).ok_or_else(|| {
                    LlmError::invalid_response("Anthropic search usage overflowed")
                })?),
                _ => None,
            };
            left.events.append(&mut right.events);
            left.citations.append(&mut right.citations);
        }
        if let Some(items) = self.provider_state.as_mut().and_then(Value::as_array_mut)
            && let Some(state) = items.first_mut()
        {
            if let Some(mut next_items) = next
                .provider_state
                .and_then(|value| value.as_array().cloned())
                && let Some(next_state) = next_items.first_mut()
                && let Some(next_blocks) = next_state["blocks"].as_array_mut()
                && let Some(blocks) = state["blocks"].as_array_mut()
            {
                blocks.append(next_blocks);
            }
            state["paused"] = json!(self.stop == StopReason::PauseTurn);
            state["turn_open"] = json!(matches!(
                self.stop,
                StopReason::PauseTurn | StopReason::ToolUse
            ));
        }
        Ok(())
    }
}

impl ChatMessage {
    pub fn has_anthropic_state(&self) -> bool {
        self.provider_state.as_deref().and_then(envelope).is_some()
    }

    pub fn has_open_anthropic_turn(&self) -> bool {
        self.provider_state
            .as_deref()
            .and_then(envelope)
            .is_some_and(|state| state["turn_open"] == true)
    }
}
