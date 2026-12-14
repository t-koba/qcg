//! Provider usage normalization. OpenAI reports total input with read/write
//! subsets; Anthropic reports disjoint ordinary/read/creation input counters.
//!
//! Absence is representable on every chat wire protocol below: a missing
//! cache split means the provider did not attribute that portion of `input`,
//! not that the portion is zero. Parsers therefore mark absent splits
//! omitted (the zero counter is unattributed residual) and keep present
//! splits — including explicit zeros — as reported. Protocols without cache
//! counters on the wire (typed decisions, synthetic providers) keep zero
//! semantics by construction: they never set the omitted flags.
use serde_json::Value;

use crate::{LlmError, TokenUsage};

pub(crate) fn count(value: &Value, field: &str, required: bool) -> Result<u64, LlmError> {
    match value.get(field) {
        None if !required => Ok(0),
        Some(value) if value.as_u64().is_some() => Ok(value.as_u64().unwrap()),
        _ => Err(LlmError::invalid_response(format!(
            "provider usage requires unsigned integer `{field}`"
        ))),
    }
}

/// Read one cache split inside an OpenAI details object, tracking whether
/// the provider attributed it. A missing details object leaves both splits
/// omitted; a present object with a missing counter leaves only that split
/// omitted. Present counters — including explicit zeros — are reported.
fn detail(value: &Value, field: &str, counter: &str) -> Result<(u64, bool), LlmError> {
    let Some(details) = value.get(field) else {
        return Ok((0, true));
    };
    if !details.is_object() {
        return Err(LlmError::invalid_response(format!(
            "provider usage requires object `{field}`"
        )));
    }
    if details.get(counter).is_none() {
        return Ok((0, true));
    }
    count(details, counter, false).map(|count| (count, false))
}

pub(crate) fn openai_usage(value: &Value, chat: bool) -> Result<TokenUsage, LlmError> {
    let (input, output, input_details, output_details) = if chat {
        (
            "prompt_tokens",
            "completion_tokens",
            "prompt_tokens_details",
            "completion_tokens_details",
        )
    } else {
        (
            "input_tokens",
            "output_tokens",
            "input_tokens_details",
            "output_tokens_details",
        )
    };
    let (cached_input, cached_input_omitted) = detail(value, input_details, "cached_tokens")?;
    let (cache_creation_input, cache_creation_input_omitted) =
        detail(value, input_details, "cache_write_tokens")?;
    let usage = TokenUsage {
        input: count(value, input, true)?,
        output: count(value, output, true)?,
        reasoning: detail(value, output_details, "reasoning_tokens")?.0,
        cached_input,
        cache_creation_input,
        cached_input_omitted,
        cache_creation_input_omitted,
    };
    usage.ordinary_input()?;
    Ok(usage)
}

/// Read one Anthropic cache split, tracking whether the provider attributed
/// it. Anthropic omits zero counters and unchanged streaming categories, so
/// only a present counter — including an explicit zero — is reported.
fn anthropic_counter(value: &Value, field: &str) -> Result<(u64, bool), LlmError> {
    if value.get(field).is_none() {
        return Ok((0, true));
    }
    count(value, field, true).map(|count| (count, false))
}

pub(crate) fn anthropic_input(value: &Value) -> Result<TokenUsage, LlmError> {
    let ordinary = count(value, "input_tokens", true)?;
    let (cached_input, cached_input_omitted) = anthropic_counter(value, "cache_read_input_tokens")?;
    let (cache_creation_input, cache_creation_input_omitted) =
        anthropic_counter(value, "cache_creation_input_tokens")?;
    let input = ordinary
        .checked_add(cached_input)
        .and_then(|total| total.checked_add(cache_creation_input))
        .ok_or_else(|| LlmError::invalid_response("Anthropic input usage overflowed"))?;
    Ok(TokenUsage {
        input,
        cached_input,
        cache_creation_input,
        cached_input_omitted,
        cache_creation_input_omitted,
        ..Default::default()
    })
}

/// Anthropic message deltas may update cumulative counters; omitted input
/// categories retain the message-start values, never get added a second time.
/// Omission follows the delta, not the carried-forward value: a category the
/// delta leaves out keeps the previous response's provenance, while a
/// category the delta reports becomes reported even when the previous
/// response had omitted it.
pub(crate) fn anthropic_update(
    value: &Value,
    previous: &TokenUsage,
) -> Result<TokenUsage, LlmError> {
    let mut counters = serde_json::json!({
        "input_tokens": previous.ordinary_input()?,
        "cache_read_input_tokens": previous.cached_input,
        "cache_creation_input_tokens": previous.cache_creation_input,
    });
    for field in [
        "input_tokens",
        "cache_read_input_tokens",
        "cache_creation_input_tokens",
    ] {
        if value.get(field).is_some() {
            counters[field] = count(value, field, true)?.into();
        }
    }
    let mut usage = anthropic_input(&counters)?;
    if value.get("cache_read_input_tokens").is_none() {
        usage.cached_input_omitted = previous.cached_input_omitted;
    }
    if value.get("cache_creation_input_tokens").is_none() {
        usage.cache_creation_input_omitted = previous.cache_creation_input_omitted;
    }
    Ok(usage)
}
