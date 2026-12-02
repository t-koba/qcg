//! Shared OTLP JSON projection for route-level inference (GenAI conventions: Development).
use model::LlmErrorKind;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{LlmInferenceOperation, RunEventData};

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
    operation: LlmInferenceOperation,
    started_at: Option<&'a str>,
    duration_ns: Option<u64>,
    input: Option<u64>,
    output: Option<u64>,
    reasoning: Option<u64>,
    cached_input: Option<u64>,
    cache_creation_input: Option<u64>,
    failure: Option<LlmErrorKind>,
}

impl<'a> LlmRouteSpan<'a> {
    /// Project an event already validated by the reader, independently of route timing.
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
        let inference = event.get("inference")?;
        Some(Self {
            provider: event.get("provider")?.as_str()?,
            model: event.get("model")?.as_str()?,
            operation: LlmInferenceOperation::deserialize(inference.get("operation")?).ok()?,
            started_at: inference["started_at"].as_str(),
            duration_ns: inference["duration_ns"].as_u64(),
            input: tokens["input"].as_u64(),
            output: tokens["output"].as_u64(),
            reasoning: tokens["reasoning"].as_u64(),
            cached_input: tokens["cached_input"].as_u64(),
            cache_creation_input: tokens["cache_creation_input"].as_u64(),
            failure,
        })
    }

    pub fn from_typed(data: &'a RunEventData) -> Option<Self> {
        let (provider, model, inference, tokens, failure) = match data {
            RunEventData::LlmCall(call) => (
                &call.provider,
                &call.model,
                call.inference.as_ref()?,
                Some(&call.tokens),
                None,
            ),
            RunEventData::LlmRouteFailed(failure) => (
                &failure.provider,
                &failure.model,
                failure.inference.as_ref()?,
                None,
                Some(failure.kind),
            ),
            _ => return None,
        };
        Some(Self {
            provider,
            model,
            operation: inference.operation,
            started_at: Some(&inference.started_at),
            duration_ns: inference.duration_ns,
            input: tokens.map(|t| t.input),
            output: tokens.map(|t| t.output),
            reasoning: tokens.map(|t| t.reasoning),
            cached_input: tokens.map(|t| t.cached_input),
            cache_creation_input: tokens.map(|t| t.cache_creation_input),
            failure,
        })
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
        let operation = match self.operation {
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
        let start = otlp_unix_nano(self.started_at?)?;
        Some((start, start.checked_add(self.duration_ns?)?))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_timing_preserves_usage_but_cannot_upgrade_a_trace() {
        for inference in [
            json!({"operation": "decision", "duration_ns": 500}),
            json!({"operation": "decision", "started_at": "2026-01-01T00:00:00Z", "duration_ns": "500"}),
        ] {
            let event = json!({
                "provider": "alias", "model": "test", "inference": inference,
                "tokens": {"input": 11, "output": 2, "cached_input": 3},
            });
            let route = LlmRouteSpan::from_flat("llm_call", &event).unwrap();
            assert_eq!(
                route.attributes(),
                [
                    ("gen_ai.operation.name", "decision"),
                    ("gen_ai.provider.name", "alias"),
                    ("gen_ai.request.model", "test"),
                ]
            );
            assert_eq!(
                route.token_usage().collect::<Vec<_>>(),
                [
                    ("input_tokens", 11),
                    ("output_tokens", 2),
                    ("cache_read.input_tokens", 3),
                ]
            );
            assert_eq!(route.time_range(), None);
            let generic = json!({"name": "llm_call", "kind": 1, "attributes": []});
            let mut span = generic.clone();
            route.apply(&mut span);
            assert_eq!(span, generic);
        }
    }
}
