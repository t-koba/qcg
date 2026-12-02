//! Shared OTLP JSON projection for route-level inference (GenAI conventions: Development).
use model::LlmErrorKind;
use serde::Deserialize;
use serde_json::{Value, json};
use std::borrow::Cow;

use super::{LlmInferenceEventData, LlmInferenceOperation, RunEventData};

/// OTLP timestamps are unsigned fixed-width Unix nanoseconds.
pub fn otlp_unix_nano(timestamp: &str) -> Option<u64> {
    let time = chrono::DateTime::parse_from_rfc3339(timestamp).ok()?;
    u64::try_from(time.timestamp())
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(u64::from(time.timestamp_subsec_nanos()))
}

pub fn is_llm_route_event(kind: &str) -> bool {
    matches!(kind, "llm_call" | "llm_route_failed")
}

/// Only allowlisted route data can become span attributes. Absent or unusable
/// timing leaves a generic event span, without inventing a provider call.
pub struct LlmRouteSpan<'a> {
    provider: &'a str,
    model: &'a str,
    inference: Cow<'a, LlmInferenceEventData>,
    input: Option<u64>,
    output: Option<u64>,
    reasoning: Option<u64>,
    cached_input: Option<u64>,
    cache_creation_input: Option<u64>,
    failure: Option<LlmErrorKind>,
}

impl<'a> LlmRouteSpan<'a> {
    pub fn from_flat(kind: &str, event: &'a Value) -> Option<Self> {
        let failure = match kind {
            "llm_call" => None,
            "llm_route_failed" => Some(LlmErrorKind::deserialize(event.get("kind")?).ok()?),
            _ => return None,
        };
        let tokens = if failure.is_none() {
            &event["tokens"]
        } else {
            &Value::Null
        };
        Some(Self {
            provider: event.get("provider")?.as_str()?,
            model: event.get("model")?.as_str()?,
            inference: Cow::Owned(
                LlmInferenceEventData::deserialize(event.get("inference")?).ok()?,
            ),
            input: tokens["input"].as_u64(),
            output: tokens["output"].as_u64(),
            reasoning: tokens["reasoning"].as_u64(),
            cached_input: tokens["cached_input"].as_u64(),
            cache_creation_input: tokens["cache_creation_input"].as_u64(),
            failure,
        })
    }

    pub fn from_typed(data: &'a RunEventData) -> Option<Self> {
        match data {
            RunEventData::LlmCall(call) => Some(Self {
                provider: &call.provider,
                model: &call.model,
                inference: Cow::Borrowed(call.inference.as_ref()?),
                input: Some(call.tokens.input),
                output: Some(call.tokens.output),
                reasoning: Some(call.tokens.reasoning),
                cached_input: Some(call.tokens.cached_input),
                cache_creation_input: Some(call.tokens.cache_creation_input),
                failure: None,
            }),
            RunEventData::LlmRouteFailed(failure) => Some(Self {
                provider: &failure.provider,
                model: &failure.model,
                inference: Cow::Borrowed(failure.inference.as_ref()?),
                input: None,
                output: None,
                reasoning: None,
                cached_input: None,
                cache_creation_input: None,
                failure: Some(failure.kind),
            }),
            _ => None,
        }
    }

    /// Upgrade a generic event span, preserving its identity.
    pub fn apply(self, span: &mut Value) {
        let Some((start, end)) = self.time_range() else {
            return;
        };
        let [(_, operation), _, (_, model)] = self.attributes();
        span["name"] = json!(format!("{operation} {model}"));
        span["kind"] = json!(3); // SPAN_KIND_CLIENT
        span["startTimeUnixNano"] = json!(start.to_string());
        span["endTimeUnixNano"] = json!(end.to_string());
        span["status"] = json!({"code": if self.failure.is_some() { 2 } else { 0 }});
        if let Some(attributes) = span["attributes"].as_array_mut() {
            attributes.retain(|attribute| attribute["key"] != "error.type");
            for (key, value) in self.attributes() {
                attributes.push(string_attribute(key, value));
            }
            for (name, count) in self.token_usage() {
                if let Ok(count) = i64::try_from(count) {
                    attributes.push(json!({"key": format!("gen_ai.usage.{name}"), "value": {"intValue": count.to_string()}}));
                }
            }
            if let Some(failure) = self.error_type() {
                attributes.push(string_attribute("error.type", &failure));
            }
        }
    }

    pub fn attributes(&self) -> [(&'static str, &'a str); 3] {
        let operation = match self.inference.operation {
            LlmInferenceOperation::Chat => "chat",
            // `llm.decide` is distinct from chat; no predefined operation describes it.
            LlmInferenceOperation::Decision => "decision",
        };
        [
            ("gen_ai.operation.name", operation),
            // The configured provider identity, not a vendor guess.
            ("gen_ai.provider.name", self.provider),
            ("gen_ai.request.model", self.model),
        ]
    }

    pub fn error_type(&self) -> Option<String> {
        self.failure.map(error_type)
    }

    /// Instrument suffixes and observed usage; only totals can be explicitly zero.
    pub fn token_usage(&self) -> impl Iterator<Item = (&'static str, u64)> + use<> {
        [
            ("input_tokens", self.input),
            ("output_tokens", self.output),
            ("reasoning.output_tokens", self.reasoning.filter(|n| *n > 0)),
            (
                "cache_read.input_tokens",
                self.cached_input.filter(|n| *n > 0),
            ),
            (
                "cache_write.input_tokens",
                self.cache_creation_input.filter(|n| *n > 0),
            ),
        ]
        .into_iter()
        .filter_map(|(name, count)| Some((name, count?)))
    }

    pub fn time_range(&self) -> Option<(u64, u64)> {
        let start = otlp_unix_nano(&self.inference.started_at)?;
        Some((start, start.checked_add(self.inference.duration_ns?)?))
    }
}

fn string_attribute(key: &str, value: &str) -> Value {
    json!({"key": key, "value": {"stringValue": value}})
}

fn error_type(kind: LlmErrorKind) -> String {
    match kind {
        LlmErrorKind::HttpStatus(status) => return status.to_string(),
        LlmErrorKind::TimedOut => "timed_out",
        LlmErrorKind::Network => "network",
        LlmErrorKind::EmptyResponse => "empty_response",
        LlmErrorKind::InvalidResponse => "invalid_response",
        LlmErrorKind::PartialStream => "partial_stream",
        LlmErrorKind::Canceled => "canceled",
        LlmErrorKind::CircuitOpen => "circuit_open",
        LlmErrorKind::Other => "other",
    }
    .to_owned()
}
