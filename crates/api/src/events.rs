mod attempts;
mod completion;
mod core;
mod envelope;
mod guardrails;
mod interaction;
mod llm;
mod resources;
mod run;
mod steps;
mod tools;
mod trace;

pub use attempts::*;
pub use completion::*;
pub use core::*;
pub use envelope::*;
pub use guardrails::*;
pub use interaction::*;
pub use llm::*;
pub use resources::*;
pub use run::*;
pub use steps::*;
pub use tools::*;
pub use trace::*;

#[cfg(test)]
mod tests {
    use super::*;
    use model::NodePath;
    use serde_json::{Value, json};

    #[test]
    fn traceparent_uses_the_existing_run_and_step_identifiers() {
        let run_id = "run-1";
        let scope = "step:node";
        let traceparent = traceparent_for_scope(run_id, scope);
        let fields = traceparent.split('-').collect::<Vec<_>>();
        assert_eq!(fields.len(), 4);
        assert_eq!(fields[0], "00");
        assert_eq!(fields[1], trace_id_for_run(run_id));
        assert_eq!(fields[2], span_id_for_scope(run_id, scope));
        assert_eq!(fields[3], "01");
        assert_eq!(fields[1].len(), 32);
        assert_eq!(fields[2].len(), 16);
        assert!(fields[1].bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert!(fields[2].bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert_ne!(fields[1], "00000000000000000000000000000000");
        assert_ne!(fields[2], "0000000000000000");
    }

    #[test]
    fn run_event_decodes_flat_step_finished_with_node_path_and_output() {
        let value = json!({
            "t": "step_finished",
            "seq": 7,
            "ts": "2026-07-05T00:00:00Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-7",
            "node": "write_config",
            "status": "success",
            "files": [],
            "output": { "ok": true },
            "output_name": "write_config"
        });
        let event = RunEvent::from_flat(&value).expect("event should decode");

        assert_eq!(
            event.path.as_ref().map(NodePath::as_str),
            Some("write_config")
        );
        match event.data {
            RunEventData::StepFinished(data) => {
                assert_eq!(data.status, StepStatus::Success);
                assert_eq!(data.output, Some(json!({ "ok": true })));
            }
            other => panic!("expected typed step_finished, got {other:?}"),
        }
    }

    #[test]
    fn agent_file_changes_event_is_typed_and_node_scoped() {
        let event = RunEvent::from_flat(&json!({
            "t": "agent_file_changes",
            "seq": 1,
            "ts": "2026-07-05T00:00:00Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-1",
            "node": "agent",
            "removed_files": ["out/old.txt"],
            "written_files": ["out/new.txt"]
        }))
        .expect("file changes should decode");
        assert_eq!(event.path.as_ref().map(NodePath::as_str), Some("agent"));
        let RunEventData::AgentFileChanges(data) = event.data else {
            panic!("expected typed agent_file_changes event");
        };
        assert_eq!(
            data.removed_files.first().map(String::as_str),
            Some("out/old.txt")
        );
        assert_eq!(
            data.written_files.first().map(String::as_str),
            Some("out/new.txt")
        );
    }

    #[test]
    fn known_event_data_rejects_unknown_fields() {
        let value = json!({
            "t": "step_skipped",
            "seq": 1,
            "ts": "2026-07-05T00:00:00Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-1",
            "node": "skip",
            "reason": {
                "code": "when_false",
                "message": "condition was false"
            },
            "unexpected": true
        });
        let error = RunEvent::from_flat(&value).expect_err("known event data must be closed");
        assert!(
            error.starts_with("invalid `step_skipped` event data: unknown field `unexpected`"),
            "{error}"
        );
    }

    #[test]
    fn step_and_confirmation_file_pins_decode_as_typed_pins() {
        let step = json!({
            "t": "step_finished",
            "seq": 8,
            "ts": "2026-07-05T00:00:00Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-8",
            "node": "write_config",
            "status": "needs_user",
            "files": [{"path": "out.txt", "sha256": "abc"}]
        });
        let event = RunEvent::from_flat(&step).expect("step should decode");
        match event.data {
            RunEventData::StepFinished(data) => {
                assert_eq!(data.files.len(), 1);
                assert_eq!(data.files[0].path, "out.txt");
                assert_eq!(data.files[0].sha256, "abc");
            }
            other => panic!("expected typed step_finished, got {other:?}"),
        }
        let confirmation = json!({
            "t": "confirm_request",
            "seq": 9,
            "ts": "2026-07-05T00:00:00Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-9",
            "node": "publish",
            "confirm": {
                "id": "c1",
                "title": "publish",
                "kind": "publish",
                "target": "artifact",
                "dry_run": false,
                "operation_digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "scope": "invocation"
            },
            "files": [{"path": "artifact.txt", "sha256": "def"}]
        });
        let event = RunEvent::from_flat(&confirmation).expect("confirmation should decode");
        match event.data {
            RunEventData::ConfirmRequest(data) => {
                assert_eq!(data.files.len(), 1);
                assert_eq!(data.files[0].path, "artifact.txt");
                assert_eq!(data.files[0].sha256, "def");
            }
            other => panic!("expected typed confirm_request, got {other:?}"),
        }
    }

    #[test]
    fn file_pins_are_closed_and_the_published_schema_says_so() {
        // The pin is the one nested event-data object, so it must be closed
        // like every other one: a pin carrying an unknown field is refused
        // instead of silently dropping it.
        let value = json!({
            "t": "step_finished",
            "seq": 8,
            "ts": "2026-07-05T00:00:00Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-8",
            "node": "write_config",
            "status": "success",
            "files": [{"path": "out.txt", "sha256": "abc", "extra": true}]
        });
        let error =
            RunEvent::from_flat(&value).expect_err("a pin with an unknown field must be refused");
        assert!(
            error.starts_with("invalid `step_finished` event data:"),
            "{error}"
        );
        assert!(error.contains("unknown field `extra`"), "{error}");

        let document = crate::openapi_document("test");
        let pin = &document["components"]["schemas"]["FilePinEventData"];
        assert_eq!(pin["additionalProperties"], Value::Bool(false));
        assert_eq!(pin["required"], json!(["path", "sha256"]));
        assert!(
            pin["description"]
                .as_str()
                .is_some_and(|text| !text.is_empty()),
            "the published pin schema must say what a pin is"
        );
    }

    #[test]
    fn command_resource_events_decode_as_a_typed_source() {
        let value = json!({
            "t": "resource",
            "seq": 2,
            "ts": "2026-09-01T00:00:00Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-2",
            "name": "generated",
            "type": "exec",
            "source": { "kind": "command", "command": ["printf", "hello"] },
            "sha256": "00",
            "bytes": 5,
            "cache": "not_applicable",
            "trust": "untrusted",
            "llm_visible": true
        });
        let event = RunEvent::from_flat(&value).expect("command resource event should decode");
        assert!(matches!(
            event.data,
            RunEventData::Resource(ResourceEventData {
                source: ResourceSource::Command { command },
                ..
            }) if command == ["printf", "hello"]
        ));
    }

    #[test]
    fn resource_events_decode_skill_diagnostics() {
        let value = json!({
            "t": "resource",
            "seq": 3,
            "ts": "2026-09-01T00:00:00Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-3",
            "name": "skills",
            "type": "skill",
            "source": { "kind": "path", "path": "resources/skills/demo" },
            "sha256": "00",
            "bytes": 12,
            "cache": "not_applicable",
            "trust": "trusted",
            "llm_visible": true,
            "diagnostics": ["skill name `Demo` does not match its directory `demo`"]
        });
        let event = RunEvent::from_flat(&value).expect("resource diagnostics should decode");
        let RunEventData::Resource(resource) = event.data else {
            panic!("resource event data should decode as a resource");
        };
        assert_eq!(
            resource.diagnostics,
            vec!["skill name `Demo` does not match its directory `demo`".to_string()]
        );
    }

    #[test]
    fn specialist_events_attribute_the_delegated_agent() {
        let delegated = json!({
            "t": "agent_delegated",
            "seq": 1,
            "ts": "2026-08-31T00:00:00Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-1",
            "node": "research",
            "agent": "parallel_researcher",
            "tool_call_id": "call-delegate-1",
            "tools": ["parallel_search"],
            "max_calls": 2,
            "max_iterations": 4,
            "max_tokens_total": 10000,
            "max_tool_calls_total": 3
        });
        let event = RunEvent::from_flat(&delegated).expect("delegated event should decode");
        assert_eq!(event.path.as_ref().map(NodePath::as_str), Some("research"));
        match event.data {
            RunEventData::AgentDelegated(data) => assert_eq!(data.agent, "parallel_researcher"),
            other => panic!("expected typed agent_delegated, got {other:?}"),
        }

        // The specialist's own LLM calls carry the same agent attribution.
        let llm_call = json!({
            "t": "llm_call",
            "seq": 2,
            "ts": "2026-08-31T00:00:01Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-2",
            "node": "research",
            "provider": "fake",
            "model": "fake",
            "max_tokens": 128,
            "agent": "parallel_researcher",
            "tokens": { "input": 10, "output": 2 },
            "cost_microusd": 0
        });
        let event = RunEvent::from_flat(&llm_call).expect("specialist LLM event should decode");
        match event.data {
            RunEventData::LlmCall(data) => {
                assert_eq!(data.agent.as_deref(), Some("parallel_researcher"));
            }
            other => panic!("expected typed llm_call, got {other:?}"),
        }
    }
    #[test]
    fn llm_call_cache_policy_fields_are_typed_and_optional() {
        let mut value = json!({
            "t": "llm_call",
            "seq": 2,
            "ts": "2026-08-31T00:00:01Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-2",
            "node": "research",
            "provider": "fake",
            "model": "fake",
            "max_tokens": 128,
            "tokens": { "input": 10, "output": 2 },
            "cost_microusd": 0
        });
        let event = RunEvent::from_flat(&value).expect("plain llm_call should decode");
        let RunEventData::LlmCall(data) = event.data else {
            panic!("expected typed llm_call");
        };
        assert!(data.cache_write_policy.is_none());
        assert!(data.cache_retention.is_none());

        value["cache_write_policy"] = json!("forbid");
        value["cache_retention"] = json!("extended");
        let event = RunEvent::from_flat(&value).expect("cache-policy llm_call should decode");
        let RunEventData::LlmCall(data) = event.data else {
            panic!("expected typed llm_call");
        };
        assert_eq!(
            data.cache_write_policy,
            Some(contract::CacheWritePolicy::Forbid)
        );
        assert_eq!(
            data.cache_retention,
            Some(contract::CacheRetention::Extended)
        );
    }
    #[test]
    fn tool_call_events_decode_typed_status_phase_and_sources() {
        let failed = json!({
            "t": "tool_call",
            "seq": 3,
            "ts": "2026-08-31T00:00:02Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-3",
            "node": "research",
            "tool": "parallel_search",
            "id": "call-1",
            "status": "failed",
            "phase": "execution",
            "agent": "parallel_researcher",
            "error": { "code": "execution_failed", "message": "transport failed" },
            "duration_ms": 7,
            "arguments": { "objective": "research" },
            "result": null,
            "sources": [],
            "truncated": false
        });
        let event = RunEvent::from_flat(&failed).expect("typed tool failure should decode");
        match event.data {
            RunEventData::ToolCall(data) => {
                assert_eq!(data.status, ToolCallStatus::Failed);
                assert_eq!(data.phase, ToolCallPhase::Execution);
                assert_eq!(
                    data.error.expect("error details").code,
                    ToolCallErrorCode::ExecutionFailed
                );
            }
            other => panic!("expected typed tool_call, got {other:?}"),
        }

        // A successful call keeps its arguments, result and sources in the journal.
        let succeeded = json!({
            "t": "tool_call",
            "seq": 4,
            "ts": "2026-08-31T00:00:04Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-4",
            "node": "research",
            "tool": "search_docs",
            "id": "call-2",
            "status": "succeeded",
            "phase": "completed",
            "duration_ms": 5,
            "arguments": { "query": "docs" },
            "result": { "text": "found" },
            "sources": [{ "url": "https://example.com/docs" }],
            "truncated": false
        });
        let event = RunEvent::from_flat(&succeeded).expect("typed tool success should decode");
        match event.data {
            RunEventData::ToolCall(data) => {
                assert_eq!(data.status, ToolCallStatus::Succeeded);
                assert_eq!(data.phase, ToolCallPhase::Completed);
                assert_eq!(data.arguments, json!({ "query": "docs" }));
                assert_eq!(data.result, json!({ "text": "found" }));
                assert_eq!(data.sources[0].url, "https://example.com/docs");
            }
            other => panic!("expected typed tool_call, got {other:?}"),
        }
    }
    #[test]
    fn context_compaction_events_decode_each_scope_and_reject_unknown_fields() {
        let prompt = json!({
            "t": "context_compacted",
            "seq": 4,
            "ts": "2026-08-31T00:00:03Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-4",
            "node": "generate",
            "policy": "truncate_tail",
            "original_bytes": 4096,
            "final_bytes": 1024,
            "limit_bytes": 1024
        });
        let event = RunEvent::from_flat(&prompt).expect("prompt compaction should decode");
        assert!(matches!(
            event.data,
            RunEventData::ContextCompacted(ContextCompactedEventData::Prompt(data))
                if data.policy == ContextCompactionPolicy::TruncateTail
                    && data.original_bytes == 4096
        ));

        let transcript = json!({
            "t": "context_compacted",
            "seq": 5,
            "ts": "2026-08-31T00:00:04Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-5",
            "node": "research",
            "scope": "agent_transcript",
            "policy": "truncate_head",
            "original_bytes": 8192,
            "final_bytes": 2048,
            "limit_bytes": 2048,
            "compacted_tool_results": 3,
            "compacted_messages": 1
        });
        let event = RunEvent::from_flat(&transcript).expect("transcript compaction should decode");
        assert!(matches!(
            event.data,
            RunEventData::ContextCompacted(ContextCompactedEventData::RequestOrTranscript(data))
                if data.scope == ContextCompactionScope::AgentTranscript
                    && data.compacted_tool_results == 3
                    && data.compacted_messages == 1
        ));

        let request = json!({
            "t": "context_compacted",
            "seq": 6,
            "ts": "2026-08-31T00:00:05Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-6",
            "node": "research",
            "scope": "request",
            "policy": "truncate_tail",
            "original_bytes": 16384,
            "final_bytes": 4096,
            "limit_bytes": 4096,
            "compacted_tool_results": 2,
            "compacted_messages": 0
        });
        let event = RunEvent::from_flat(&request).expect("request compaction should decode");
        assert!(matches!(
            event.data,
            RunEventData::ContextCompacted(ContextCompactedEventData::RequestOrTranscript(data))
                if data.scope == ContextCompactionScope::Request
                    && data.compacted_tool_results == 2
        ));

        let mut invalid = transcript;
        invalid["unexpected"] = json!(true);
        let error = RunEvent::from_flat(&invalid)
            .expect_err("closed context compaction payload should reject unknown fields");
        // The untagged payload cannot name the offending field, but the
        // rejection must still be attributed to the event kind.
        assert!(
            error.starts_with("invalid `context_compacted` event data:"),
            "{error}"
        );
    }

    #[test]
    fn agent_handoff_event_decodes_typed_agent_and_tool_call() {
        let handoff = json!({
            "t": "agent_handoff",
            "seq": 6,
            "ts": "2026-08-31T00:00:05Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-6",
            "node": "research",
            "agent": "parallel_researcher",
            "tool_call_id": "call-handoff-1"
        });
        let event = RunEvent::from_flat(&handoff).expect("agent handoff should decode");
        assert!(matches!(
            event.data,
            RunEventData::AgentHandoff(AgentHandoffEventData { agent, tool_call_id })
                if agent == "parallel_researcher" && tool_call_id == "call-handoff-1"
        ));
    }

    #[test]
    fn llm_route_failure_event_is_closed_with_typed_kind_and_null_search_liability() {
        let route_failed = json!({
            "t": "llm_route_failed",
            "seq": 7,
            "ts": "2026-08-31T00:00:06Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-7",
            "node": "research",
            "provider": "openai",
            "model": "gpt-5",
            "attempt": 1,
            "kind": { "http_status": 503 }
        });
        let event = RunEvent::from_flat(&route_failed).expect("route failure should decode");
        assert!(matches!(
            event.data,
            RunEventData::LlmRouteFailed(LlmRouteFailedEventData {
                kind: LlmRouteFailureKind::HttpStatus(503),
                tokens: None,
                ..
            })
        ));

        // An unresolved hosted-search liability is journaled as null units and
        // must never grow response metadata.
        let mut liability = route_failed.clone();
        liability["web_search"] = json!({"calls": null, "cost_microusd": null});
        let parsed = RunEvent::from_flat(&liability).expect("search liability should decode");
        let RunEventData::LlmRouteFailed(data) = parsed.data else {
            panic!("route failure expected")
        };
        assert_eq!(
            serde_json::to_value(data.web_search).unwrap(),
            json!({"calls": null, "cost_microusd": null})
        );
        liability["web_search"]["events"] = json!([]);
        let error = RunEvent::from_flat(&liability)
            .expect_err("liability must not carry response metadata");
        assert!(
            error.starts_with("invalid `llm_route_failed` event data:"),
            "{error}"
        );
        assert!(error.contains("unknown field `events`"), "{error}");

        let mut invalid = route_failed;
        invalid["unexpected"] = json!(true);
        let error = RunEvent::from_flat(&invalid)
            .expect_err("closed route failure payload should reject unknown fields");
        assert!(
            error.starts_with("invalid `llm_route_failed` event data: unknown field `unexpected`"),
            "{error}"
        );
    }
    #[test]
    fn agent_failed_event_carries_optional_tool_id_and_exhaustion() {
        let delegated_failure = |seq: u64, exhaustion: bool| {
            let mut payload = json!({
                "t": "agent_failed",
                "seq": seq,
                "ts": format!("2026-08-31T00:00:0{}Z", seq - 1),
                "run_id": "run-1",
                "trace_id": "trace-1",
                "span_id": format!("span-{seq}"),
                "node": "research",
                "agent": "parallel_researcher",
                "tool_call_id": "call-1",
                "code": "iteration_budget_exceeded",
                "action": "fail",
                "message": "specialist reached max_iterations 3"
            });
            if exhaustion {
                payload["resource_exhaustion"] =
                    json!({ "resource": "iterations", "used": 3, "allowed": 3 });
            }
            payload
        };
        let cases = [
            (
                "delegated generic failure",
                delegated_failure(1, false),
                Some("call-1"),
                None,
            ),
            (
                "delegated exhausted failure",
                delegated_failure(2, true),
                Some("call-1"),
                Some(("iterations", 3_u64, 3_u64)),
            ),
            (
                "top-level exhausted failure",
                json!({
                    "t": "agent_failed",
                    "seq": 3,
                    "ts": "2026-08-31T00:00:02Z",
                    "run_id": "run-1",
                    "trace_id": "trace-1",
                    "span_id": "span-3",
                    "node": "agent",
                    "agent": "agent",
                    "code": "iteration_budget_exceeded",
                    "action": "fail",
                    "message": "llm.agent reached max_iterations 3",
                    "resource_exhaustion": { "resource": "iterations", "used": 3, "allowed": 3 }
                }),
                None,
                Some(("iterations", 3_u64, 3_u64)),
            ),
        ];
        for (case, payload, expected_tool_call_id, expected_exhaustion) in cases {
            let event =
                RunEvent::from_flat(&payload).unwrap_or_else(|error| panic!("{case}: {error}"));
            let expected_path = payload["node"].as_str().expect("node");
            assert_eq!(
                event.path.as_ref().map(NodePath::as_str),
                Some(expected_path),
                "{case}"
            );
            match event.data {
                RunEventData::AgentFailed(data) => {
                    assert_eq!(
                        data.tool_call_id.as_deref(),
                        expected_tool_call_id,
                        "{case}"
                    );
                    assert_eq!(
                        data.resource_exhaustion.as_ref().map(|exhaustion| (
                            exhaustion.resource.as_str(),
                            exhaustion.used,
                            exhaustion.allowed
                        )),
                        expected_exhaustion,
                        "{case}"
                    );
                }
                other => panic!("{case}: expected typed agent_failed, got {other:?}"),
            }
        }
    }

    #[test]
    fn unknown_event_kind_preserves_data() {
        let value = json!({
            "t": "third_party.progress",
            "seq": 3,
            "ts": "2026-07-05T00:00:00Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-3",
            "percent": 50
        });
        let event = RunEvent::from_flat(&value).expect("unknown event should decode");
        match event.data {
            RunEventData::Unknown(data) => assert_eq!(data, json!({ "percent": 50 })),
            other => panic!("expected unknown event data, got {other:?}"),
        }
    }

    #[test]
    fn registered_event_kinds_reference_published_schemas() {
        // Connected systems build clients from the published schemas, so every
        // kind the registry can emit must name a real component.
        let components = crate::openapi_components();
        for (kind, schema) in run_event_data_schemas() {
            assert!(
                components["schemas"]
                    .get(schema.as_str())
                    .is_some_and(|value| value.is_object()),
                "event `{kind}` must reference a published schema `{schema}`"
            );
        }
    }

    #[test]
    fn every_terminal_event_kind_is_a_registered_typed_event() {
        let registered = run_event_data_schemas();
        for kind in TERMINAL_EVENT_KINDS {
            assert!(
                registered.iter().any(|(registered, _)| registered == kind),
                "terminal kind `{kind}` must be a registered typed event"
            );
        }
    }

    #[test]
    fn flat_event_requires_complete_trace_identity() {
        let base = json!({
            "t": "third_party.progress",
            "seq": 1,
            "ts": "2026-07-05T00:00:00Z",
            "run_id": "run-1",
            "trace_id": "trace-1",
            "span_id": "span-1"
        });
        for (field, expected) in [
            ("run_id", "run event run_id is required"),
            ("trace_id", "run event trace_id is required"),
            ("span_id", "run event span_id is required"),
        ] {
            let mut value = base.clone();
            value.as_object_mut().expect("object").remove(field);
            let error = RunEvent::from_flat(&value).expect_err(expected);
            assert_eq!(error, expected, "{field}");
        }
    }

    #[test]
    fn run_error_preserves_exact_elapsed_components_and_legacy_absence() {
        for (case, nanos) in [
            ("legacy absence", None),
            ("subsecond component", Some(123_456_789_u32)),
        ] {
            let mut value = json!({
                "t":"run_error", "seq":1, "ts":"2026-01-01T00:00:00Z",
                "run_id":"elapsed", "trace_id":"trace", "span_id":"span",
                "error":"elapsed budget expired",
                "reason": {
                    "code":"elapsed_exceeded", "message":"elapsed budget expired",
                    "exhaustion":{"resource":"elapsed_seconds", "used":125, "allowed":60}
                }
            });
            if let Some(nanos) = nanos {
                value["reason"]["exhaustion"]["used_subsec_nanoseconds"] = json!(nanos);
            }
            let event =
                RunEvent::from_flat(&value).unwrap_or_else(|error| panic!("{case}: {error}"));
            let encoded = serde_json::to_value(event).expect("event serializes");
            assert_eq!(
                encoded["data"]["reason"]["exhaustion"], value["reason"]["exhaustion"],
                "{case}"
            );
        }
    }

    #[test]
    fn run_error_preserves_bounded_run_reference_context() {
        let value = json!({
            "t":"run_error", "seq":1, "ts":"2026-01-01T00:00:00Z",
            "run_id":"run_ref", "trace_id":"trace", "span_id":"span",
            "error":"run reference resolution failed; refusing execution",
            "run_reference": {
                "resource":"prev", "selector_kind":"latest_success",
                "selector_value":"no-such-generator"
            }
        });
        let event = RunEvent::from_flat(&value).expect("run_ref error should decode");
        let encoded = serde_json::to_value(event).expect("event serializes");
        assert_eq!(encoded["data"]["run_reference"], value["run_reference"]);
    }

    #[test]
    fn failure_kind_set_pins_audited_decisions_and_exclusions() {
        // Durable events that record a failed operation must stay classified as
        // failures, including the kinds added from audit evidence. Downstream
        // exporter tests iterate this list, so only an explicit assertion here
        // catches an accidental removal.
        let cases = [
            ("audited failure", "audit_degraded", true),
            ("audited failure", "llm_cost_unresolved", true),
            ("audited failure", "elapsed_exceeded", true),
            ("audited failure", "run_error", true),
            ("audited failure", "run_canceled", true),
            ("audited failure", "run_interrupted", true),
            ("audited failure", "hook_failed", true),
            ("audited failure", "step_interrupted", true),
            ("audited failure", "step_timeout", true),
            // `stream_error` is a transport-only SSE marker that is never journaled,
            // and `foreach_budget_exhausted` is an observation followed by the
            // foreach node's own `step_finished`; neither records an unhandled
            // failed operation. Terminal kind markers carry outcomes in their
            // status field, not in the kind, so they must not enter this set.
            // Tool-call events are observations or settled facts: `tool_call` is
            // observation-only (its durable carrier is elsewhere), and
            // `mcp_cleanup_settled` records a cleanup failure that is deliberately
            // settled under policy while preserving the execution status. Neither
            // is an unhandled failed operation, so neither exports as ERROR.
            ("transport marker", STREAM_ERROR_KIND, false),
            ("observation", "foreach_budget_exhausted", false),
            ("observation", "tool_call", false),
            ("settled cleanup", "mcp_cleanup_settled", false),
            ("outcome in status", "run_finished", false),
            ("outcome in status", "step_finished", false),
            ("neutral event", "step_started", false),
            ("neutral event", "budget_charged", false),
        ];
        for (case, kind, expected) in cases {
            assert_eq!(
                is_failure_event_kind(kind),
                expected,
                "{case}: `{kind}` failure classification"
            );
        }
    }

    #[test]
    fn failed_operation_attempt_is_payload_driven_and_fails_closed() {
        // A mixed-outcome kind stays out of FAILURE_EVENT_KINDS: a successful
        // attempt is not a failure, so its own payload decides the mapping.
        assert!(!is_failure_event_kind("operation_finished"));
        for (case, kind, data, expected) in [
            (
                "successful attempt",
                "operation_finished",
                json!({ "status": "success" }),
                false,
            ),
            (
                "clean failed attempt",
                "operation_finished",
                json!({ "status": "clean" }),
                true,
            ),
            (
                "indeterminate failed attempt",
                "operation_finished",
                json!({ "status": "indeterminate" }),
                true,
            ),
            (
                "unknown status fails closed",
                "operation_finished",
                json!({ "status": "unknown" }),
                true,
            ),
            (
                "missing status fails closed",
                "operation_finished",
                json!({ "reason": "no status" }),
                true,
            ),
            (
                "other kind ignored",
                "step_finished",
                json!({ "status": "clean" }),
                false,
            ),
        ] {
            assert_eq!(
                failed_operation_attempt(kind, &data),
                expected,
                "{case}: `{kind}`"
            );
        }
    }

    #[test]
    fn error_type_prefers_reason_code_and_falls_back_to_kind() {
        assert_eq!(
            error_type_for("audit_degraded", &json!({})),
            "audit_degraded"
        );
        assert_eq!(
            error_type_for(
                "run_error",
                &json!({ "reason": { "code": "execution_failed" } })
            ),
            "execution_failed"
        );
        // A reason without a structured code still falls back to the kind.
        assert_eq!(
            error_type_for("hook_failed", &json!({ "reason": { "message": "boom" } })),
            "hook_failed"
        );
    }
}
