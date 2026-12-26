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

pub(crate) fn count(value: &Value, field: &str) -> Result<u64, LlmError> {
    value.get(field).and_then(Value::as_u64).ok_or_else(|| {
        LlmError::invalid_response(format!(
            "provider usage requires unsigned integer `{field}`"
        ))
    })
}

/// Track omitted counters separately from reported zero. A present counter
/// must be an unsigned integer, even in an optional breakdown.
fn optional_counter(value: &Value, field: &str) -> Result<(u64, bool), LlmError> {
    if value.get(field).is_none() {
        return Ok((0, true));
    }
    count(value, field).map(|count| (count, false))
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
    // Some Chat servers serialize unavailable optional breakdowns as null.
    // Responses allows omission here but still rejects an explicit null.
    let details = |field: &str| match value.get(field) {
        None => Ok(&Value::Null),
        Some(v) if v.is_object() || (chat && v.is_null()) => Ok(v),
        _ => Err(LlmError::invalid_response(format!(
            "provider usage requires object `{field}`"
        ))),
    };
    let prompt = details(input_details)?;
    let (cached_input, cached_input_omitted) = optional_counter(prompt, "cached_tokens")?;
    let (cache_creation_input, cache_creation_input_omitted) =
        optional_counter(prompt, "cache_write_tokens")?;
    let usage = TokenUsage {
        input: count(value, input)?,
        output: count(value, output)?,
        reasoning: optional_counter(details(output_details)?, "reasoning_tokens")?.0,
        cached_input,
        cache_creation_input,
        cached_input_omitted,
        cache_creation_input_omitted,
    };
    usage.ordinary_input()?;
    Ok(usage)
}

pub(crate) fn anthropic_input(value: &Value) -> Result<TokenUsage, LlmError> {
    let ordinary = count(value, "input_tokens")?;
    let (cached_input, cached_input_omitted) = optional_counter(value, "cache_read_input_tokens")?;
    let (cache_creation_input, cache_creation_input_omitted) =
        optional_counter(value, "cache_creation_input_tokens")?;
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
            counters[field] = count(value, field)?.into();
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
