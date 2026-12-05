use serde_json::{Value, json};

pub const RUN: &str = "inference-trace";

pub fn records() -> Vec<Value> {
    let retry = |kind, dispatch, action, attempt| {
        json!({
            "kind": kind, "facts": {"phase": "response", "dispatch": dispatch},
            "attempt": attempt, "stream": false, "requested": action, "action": action,
            "source": "default", "guard": null, "provider_code": "private-retry-code"
        })
    };
    let primary_failure = json!({
        "t": "llm_route_failed", "provider": "primary-alias", "model": "v1", "attempt": 1,
        "kind": {"http_status": 503}, "fallback_taken": true,
        "retry_decisions": [retry(json!({"http_status": 503}), "sent", "next_route", 1)],
        "tokens": {"input": 11, "output": 0},
        "inference": {"operation": "chat", "started_at": "2026-01-01T00:00:00.1Z", "duration_ns": 123}
    });
    let success = json!({
        "t": "llm_call", "provider": "fallback-alias", "model": "v2", "max_tokens": 40,
        "tokens": {"input": 19, "output": 0, "reasoning": 4,
            "cached_input": 5, "cache_creation_input": 2}, "cost_microusd": 12,
        "retry_decisions": [retry(json!("timed_out"), "unknown", "retry", 1)],
        "inference": {"operation": "chat", "started_at": "2026-01-01T00:00:01.2Z", "duration_ns": 456},
        "stop_sequences": ["private-prompt"],
        "web_search": {"calls": 1, "citations": [{"url": "https://example.test/private-citation"}]}
    });
    let mut legacy = success.clone();
    legacy.as_object_mut().unwrap().remove("inference");
    let mut untimed = primary_failure.clone();
    untimed.as_object_mut().unwrap().remove("tokens");
    untimed["inference"]
        .as_object_mut()
        .unwrap()
        .remove("duration_ns");
    let mut out_of_range = success.clone();
    out_of_range["inference"]["duration_ns"] = json!(u64::MAX);
    let records = [
        primary_failure,
        success,
        json!({"t": "llm_call", "provider": "configured-decision", "model": "v2", "max_tokens": 1,
            "tokens": {"input": 1, "output": 0, "reasoning": 0,
                "cached_input": 0, "cache_creation_input": 0}, "cost_microusd": 0,
            "inference": {"operation": "decision", "started_at": "2026-01-01T00:00:02Z", "duration_ns": 0}}),
        legacy,
        untimed,
        json!({"t": "llm_route_failed", "provider": "local", "model": "v1", "attempt": 1,
            "kind": "circuit_open", "retry_decisions": [retry(json!("circuit_open"), "not_sent", "fail_fast", 1)]}),
        json!({"t": "llm_delta", "provider": "fallback-alias", "model": "v2", "index": 0,
            "text": "private-completion"}),
        json!({"t": "unknown_fixture_kind", "prompt": "private-prompt", "body": "private-raw-body",
            "credentials": "private-credentials"}),
        out_of_range,
    ];
    records
        .into_iter()
        .enumerate()
        .map(|(index, mut record)| {
            let seq = index + 1;
            record["seq"] = json!(seq);
            record["ts"] = json!(format!("2026-01-01T00:00:{seq:02}Z"));
            record["node"] = json!("build");
            record["run_id"] = json!(RUN);
            record["trace_id"] = json!("ab".repeat(16));
            record["span_id"] = json!(format!("{seq:016x}"));
            record["parent_span_id"] = json!(api::span_id_for_scope(RUN, "step:build"));
            record
        })
        .collect()
}

pub fn assert_trace(payload: &Value, records: &[Value]) {
    let spans = payload["resourceSpans"][0]["scopeSpans"][0]["spans"]
        .as_array()
        .unwrap();
    assert_eq!(spans.iter().filter(|span| span["kind"] == 3).count(), 3);
    for (i, record) in records.iter().enumerate() {
        let span = spans
            .iter()
            .find(|span| span["spanId"] == record["span_id"])
            .unwrap();
        assert_eq!(span["traceId"], record["trace_id"]);
        assert_eq!(span["parentSpanId"], record["parent_span_id"]);
        let attr = |key| {
            span["attributes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|attr| attr["key"] == key)
                .map(|attr| &attr["value"])
        };
        let failed = record["t"] == "llm_route_failed";
        assert_eq!(
            span["status"]["code"],
            if failed {
                2
            } else if i < 3 {
                0
            } else {
                1
            }
        );
        assert!(span["status"].get("message").is_none());
        if i < 3 {
            let (start, end) = [
                (1767225600100000000_u64, 1767225600100000123_u64),
                (1767225601200000000, 1767225601200000456),
                (1767225602000000000, 1767225602000000000),
            ][i];
            assert_eq!(span["kind"], 3);
            let operation = record["inference"]["operation"].as_str().unwrap();
            assert_eq!(
                span["name"],
                format!("{} {}", operation, record["model"].as_str().unwrap())
            );
            assert_eq!(span["startTimeUnixNano"], start.to_string());
            assert_eq!(span["endTimeUnixNano"], end.to_string());
            assert_eq!(
                attr("gen_ai.operation.name").unwrap()["stringValue"],
                operation
            );
            assert_eq!(
                attr("gen_ai.provider.name").unwrap()["stringValue"],
                record["provider"]
            );
            assert_eq!(
                attr("gen_ai.request.model").unwrap()["stringValue"],
                record["model"]
            );
            if failed {
                assert_eq!(attr("error.type").unwrap()["stringValue"], "503");
                assert_eq!(attr("gen_ai.usage.input_tokens").unwrap()["intValue"], "11");
                assert_eq!(attr("gen_ai.usage.output_tokens").unwrap()["intValue"], "0");
            } else {
                assert!(attr("error.type").is_none());
                assert_eq!(
                    attr("gen_ai.usage.input_tokens").unwrap()["intValue"],
                    record["tokens"]["input"].to_string()
                );
                assert_eq!(attr("gen_ai.usage.output_tokens").unwrap()["intValue"], "0");
                if i == 1 {
                    assert_eq!(
                        attr("gen_ai.usage.reasoning.output_tokens").unwrap()["intValue"],
                        "4"
                    );
                    assert_eq!(
                        attr("gen_ai.usage.cache_read.input_tokens").unwrap()["intValue"],
                        "5"
                    );
                    assert_eq!(
                        attr("gen_ai.usage.cache_write.input_tokens").unwrap()["intValue"],
                        "2"
                    );
                } else {
                    assert!(attr("gen_ai.usage.reasoning.output_tokens").is_none());
                    assert!(attr("gen_ai.usage.cache_read.input_tokens").is_none());
                    assert!(attr("gen_ai.usage.cache_write.input_tokens").is_none());
                }
            }
        } else {
            assert_eq!(span["kind"], 1);
            assert_eq!(
                span["name"],
                format!("event {}", record["t"].as_str().unwrap())
            );
            assert!(attr("gen_ai.operation.name").is_none());
        }
    }
    assert!(!payload.to_string().contains("private-"));
}
