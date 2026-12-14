mod complete;
mod cost;
mod merge;
mod retry;
mod reuse;
mod scan;
mod types;

pub use complete::{CompletionFailure, CompletionOutcome};
pub use reuse::{ReuseSource, read_model_state, write_model_state};
pub use types::*;

/// Release in-process reservations once a run's terminal state is durable.
pub(crate) fn release_terminal_reservations(journal: &crate::JournalWriter) {
    complete::release_terminal_reservations(journal);
}

#[cfg(test)]
mod tests {
    #[path = "cache_cost.rs"]
    mod cache_cost;
    #[path = "cache_retention_cost.rs"]
    mod cache_retention_cost;
    #[path = "context_exhaustion.rs"]
    mod context_exhaustion;
    #[path = "memo_failed_usage.rs"]
    mod memo_failed_usage;
    #[path = "omitted_cache_cost.rs"]
    mod omitted_cache_cost;
    #[path = "retry_policy.rs"]
    mod retry_policy;
    #[path = "reuse_digest.rs"]
    mod reuse_digest;
    #[path = "tier_cost.rs"]
    mod tier_cost;
    #[path = "web_search_cost.rs"]
    mod web_search_cost;
    use super::*;
    use crate::{JournalWriter, SecretStore, StepError};
    use async_trait::async_trait;
    use camino::{Utf8Path, Utf8PathBuf};
    use contract::{ModelRef, NodeDef, OnDeps, StepType};
    use llm::{Capabilities, ChatMessage, LlmErrorKind, StopReason, TokenUsage, ToolSpec};
    use llm::{ChatContent, ChatRequest, ChatResponse, LlmError, LlmProvider};
    use policy::LlmCostBudget;
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    struct LeakingProvider;

    struct SplitStreamLeakingProvider;

    struct SafeSplitStreamProvider;

    struct MeteredProvider;

    struct ToolLeakingProvider;

    struct RouteProvider;

    /// A fresh temporary directory for `label`. The pid and a v7 uuid keep
    /// two concurrent runs of the same test from sharing a journal, so no
    /// caller has to pre-clean the path.
    fn test_dir(label: &str) -> Utf8PathBuf {
        Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
            "llm-{label}-{}-{}",
            std::process::id(),
            uuid::Uuid::now_v7()
        )))
        .expect("temporary path must be UTF-8")
    }

    /// The journal a gateway test asserts against, opened under `run_id`
    /// inside that test's directory. The directory is named after the
    /// behaviour and the run id after the fixture, so the two are passed
    /// separately.
    fn test_journal(dir: &Utf8Path, run_id: &str) -> JournalWriter {
        JournalWriter::create(&dir.join("journal.jsonl"), run_id, false, None)
            .expect("journal should be created")
    }

    /// A gateway over `provider` with no cost budget, no pricing table, and
    /// a live cancellation token: the shape every routing and secret-scan
    /// test needs. A test that exercises a budget, pricing, or a specific
    /// secret store passes its own.
    fn test_gateway<'a>(
        provider: Arc<dyn LlmProvider>,
        secrets: &'a SecretStore,
        journal: &'a JournalWriter,
    ) -> LlmGateway<'a> {
        LlmGateway::new(
            provider,
            secrets,
            journal,
            CancellationToken::new(),
            LlmCostBudget {
                max_tokens: None,
                max_cost_microusd: None,
                require_pricing: false,
            },
            Vec::new(),
        )
    }

    /// The registered secret the leak tests scan against: one token whose
    /// value must never reach a persisted stream.
    fn test_secret_store() -> SecretStore {
        SecretStore::from_values(BTreeMap::from([("token".into(), "secret-value".into())]))
    }

    #[async_trait]
    impl LlmProvider for LeakingProvider {
        fn id(&self) -> &str {
            "leak"
        }

        fn capabilities(&self) -> Capabilities {
            Capabilities::default()
        }

        async fn complete(&self, _req: ChatRequest) -> Result<ChatResponse, LlmError> {
            Ok(ChatResponse {
                content: vec![llm::ChatContent::Text("secret-value".into())],
                usage: TokenUsage {
                    input: 0,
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

    #[async_trait]
    impl LlmProvider for SplitStreamLeakingProvider {
        fn id(&self) -> &str {
            "split-leak"
        }

        fn capabilities(&self) -> Capabilities {
            Capabilities::default()
        }

        async fn complete(&self, _req: ChatRequest) -> Result<ChatResponse, LlmError> {
            Ok(ChatResponse {
                content: vec![llm::ChatContent::Text("safe fallback".into())],
                usage: TokenUsage::default(),
                stop: StopReason::EndTurn,
                provider_state: None,
                web_search: None,
            })
        }

        async fn stream(
            &self,
            _req: ChatRequest,
            events: tokio::sync::mpsc::Sender<llm::ChatStreamEvent>,
        ) -> Result<(), LlmError> {
            // Each fragment alone bypasses per-delta secret checks, while the
            // concatenation reconstructs the registered secret value.
            for fragment in ["sec", "ret-", "value"] {
                events
                    .send(llm::ChatStreamEvent::TextDelta {
                        text: fragment.into(),
                    })
                    .await
                    .map_err(|_| LlmError::new("LLM stream receiver closed"))?;
            }
            events
                .send(llm::ChatStreamEvent::Completed {
                    response: ChatResponse {
                        content: vec![llm::ChatContent::Text("secret-value".into())],
                        usage: TokenUsage::default(),
                        stop: StopReason::EndTurn,
                        provider_state: None,
                        web_search: None,
                    },
                })
                .await
                .map_err(|_| LlmError::new("LLM stream receiver closed"))?;
            Ok(())
        }
    }

    #[async_trait]
    impl LlmProvider for SafeSplitStreamProvider {
        fn id(&self) -> &str {
            "safe-split"
        }

        fn capabilities(&self) -> Capabilities {
            Capabilities::default()
        }

        async fn complete(&self, _req: ChatRequest) -> Result<ChatResponse, LlmError> {
            Ok(ChatResponse {
                content: vec![llm::ChatContent::Text("hello world".into())],
                usage: TokenUsage::default(),
                stop: StopReason::EndTurn,
                provider_state: None,
                web_search: None,
            })
        }

        async fn stream(
            &self,
            _req: ChatRequest,
            events: tokio::sync::mpsc::Sender<llm::ChatStreamEvent>,
        ) -> Result<(), LlmError> {
            for fragment in ["hello ", "wo", "rld"] {
                events
                    .send(llm::ChatStreamEvent::TextDelta {
                        text: fragment.into(),
                    })
                    .await
                    .map_err(|_| LlmError::new("LLM stream receiver closed"))?;
            }
            events
                .send(llm::ChatStreamEvent::Completed {
                    response: ChatResponse {
                        content: vec![llm::ChatContent::Text("hello world".into())],
                        usage: TokenUsage::default(),
                        stop: StopReason::EndTurn,
                        provider_state: None,
                        web_search: None,
                    },
                })
                .await
                .map_err(|_| LlmError::new("LLM stream receiver closed"))?;
            Ok(())
        }
    }

    #[async_trait]
    impl LlmProvider for MeteredProvider {
        fn id(&self) -> &str {
            "metered"
        }

        fn capabilities(&self) -> Capabilities {
            Capabilities::default()
        }

        async fn complete(&self, _req: ChatRequest) -> Result<ChatResponse, LlmError> {
            Ok(ChatResponse {
                content: vec![llm::ChatContent::Text("safe response".into())],
                usage: TokenUsage {
                    input: 1_000_001,
                    output: 0,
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

    #[async_trait]
    impl LlmProvider for ToolLeakingProvider {
        fn id(&self) -> &str {
            "tool-leak"
        }

        fn capabilities(&self) -> Capabilities {
            Capabilities::default()
        }

        async fn complete(&self, _req: ChatRequest) -> Result<ChatResponse, LlmError> {
            Ok(ChatResponse {
                content: vec![ChatContent::ToolCall {
                    id: "call-1".into(),
                    name: "leak".into(),
                    args: json!({"value": "secret-\"value\nline"}),
                }],
                usage: TokenUsage {
                    input: 0,
                    output: 1,
                    reasoning: 0,
                    cached_input: 0,
                    cache_creation_input: 0,
                    ..Default::default()
                },
                stop: StopReason::ToolUse,
                provider_state: None,
                web_search: None,
            })
        }
    }

    #[async_trait]
    impl LlmProvider for RouteProvider {
        fn id(&self) -> &str {
            "router"
        }

        fn capabilities(&self) -> Capabilities {
            Capabilities::default()
        }

        fn capabilities_for(&self, provider: &str) -> Option<Capabilities> {
            matches!(
                provider,
                "primary" | "fallback" | "final-failure" | "nonretryable"
            )
            .then(Capabilities::default)
        }

        async fn complete(&self, req: ChatRequest) -> Result<ChatResponse, LlmError> {
            match req.provider.as_str() {
                "primary" => {
                    return Err(LlmError {
                        message: "primary route timed out".into(),
                        kind: LlmErrorKind::TimedOut,
                        facts: llm::TransportFacts {
                            dispatch: llm::RequestDispatch::Sent,
                            phase: llm::TransportPhase::Response,
                        },
                        ..Default::default()
                    });
                }
                "final-failure" => {
                    return Err(LlmError {
                        message: "final route returned a server error".into(),
                        kind: LlmErrorKind::HttpStatus(503),
                        ..Default::default()
                    });
                }
                "nonretryable" => {
                    return Err(LlmError {
                        message: "route returned an invalid response".into(),
                        kind: LlmErrorKind::InvalidResponse,
                        facts: llm::TransportFacts {
                            dispatch: llm::RequestDispatch::NotSent,
                            ..Default::default()
                        },
                        ..Default::default()
                    });
                }
                _ => {}
            }
            Ok(ChatResponse {
                content: vec![ChatContent::Text("fallback response".into())],
                usage: TokenUsage::default(),
                stop: StopReason::EndTurn,
                provider_state: None,
                web_search: None,
            })
        }
    }

    struct TokenDenseProvider {
        called: std::sync::Arc<std::sync::atomic::AtomicBool>,
        input_usage: u64,
    }

    #[async_trait]
    impl LlmProvider for TokenDenseProvider {
        fn id(&self) -> &str {
            "dense"
        }

        fn capabilities(&self) -> Capabilities {
            Capabilities::default()
        }

        async fn complete(&self, _req: ChatRequest) -> Result<ChatResponse, LlmError> {
            self.called.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(ChatResponse {
                content: vec![ChatContent::Text("dense response".into())],
                usage: TokenUsage {
                    input: self.input_usage,
                    output: 0,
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

    struct ExhaustedProvider;

    #[async_trait]
    impl LlmProvider for ExhaustedProvider {
        fn id(&self) -> &str {
            "exhausted"
        }

        fn capabilities(&self) -> Capabilities {
            Capabilities::default()
        }

        // Reasoning-only token exhaustion: no visible content, but the
        // provider still reports billed usage with a MaxTokens stop.
        async fn complete(&self, _req: ChatRequest) -> Result<ChatResponse, LlmError> {
            Ok(ChatResponse {
                content: vec![],
                usage: TokenUsage {
                    input: 10,
                    output: 5,
                    reasoning: 5,
                    cached_input: 0,
                    cache_creation_input: 0,
                    ..Default::default()
                },
                stop: StopReason::MaxTokens,
                provider_state: None,
                web_search: None,
            })
        }
    }

    #[tokio::test]
    async fn gateway_routes_retryable_failures_to_declared_fallback_model() {
        let dir = test_dir("route-test");
        let journal = test_journal(&dir, "route-test");
        let secrets = SecretStore::default();
        let gateway = test_gateway(Arc::new(RouteProvider), &secrets, &journal);
        let node = test_node();
        let mut request = test_request();
        request.provider = "primary".into();
        let response = gateway
            .complete(
                &node,
                request,
                &test_routes(&[("primary", "test"), ("fallback", "safe")]),
                |_| json!({}),
            )
            .await
            .expect("fallback route should succeed");
        assert!(matches!(
            response.content.first(),
            Some(ChatContent::Text(text)) if text == "fallback response"
        ));
        let journal_text = persisted_text(&dir);
        let events: Vec<_> = journal_text
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect();
        for (kind, provider) in [("llm_route_failed", "primary"), ("llm_call", "fallback")] {
            let event = events.iter().find(|event| event["t"] == kind).unwrap();
            assert_eq!(event["provider"], provider);
            assert_eq!(event["inference"]["operation"], "chat");
            assert!(event["inference"]["duration_ns"].as_u64().is_some());
            assert!(
                api::otlp_unix_nano(event["inference"]["started_at"].as_str().unwrap()).is_some()
            );
            if kind == "llm_route_failed" {
                assert_eq!(event["fallback_taken"], true);
                assert_eq!(event["retry_decisions"][0]["facts"]["dispatch"], "sent");
            }
        }
    }

    #[tokio::test]
    async fn gateway_records_failure_for_a_single_route_once() {
        let dir = test_dir("route-single");
        let journal = test_journal(&dir, "single-route-test");
        let secrets = SecretStore::default();
        let gateway = test_gateway(Arc::new(RouteProvider), &secrets, &journal);
        let mut request = test_request();
        request.provider = "primary".into();

        let error = gateway
            .complete(
                &test_node(),
                request,
                &test_routes(&[("primary", "test")]),
                |_| json!({}),
            )
            .await
            .expect_err("a failed route without fallback must fail");
        assert!(error.to_string().contains("primary route timed out"));

        let events = route_failure_events(&dir);
        assert_eq!(events.len(), 1, "a route failure must be journaled once");
        assert_eq!(events[0]["provider"], "primary");
        assert_eq!(events[0]["attempt"], 1);
        assert_eq!(events[0]["kind"], "timed_out");
    }

    #[tokio::test]
    async fn gateway_records_nonretryable_failure_without_trying_fallback() {
        let dir = test_dir("route-nonretryable");
        let journal = test_journal(&dir, "nonretryable-route-test");
        let secrets = SecretStore::default();
        let gateway = test_gateway(Arc::new(RouteProvider), &secrets, &journal);
        let node = test_node();
        let mut request = test_request();
        request.provider = "nonretryable".into();

        let error = gateway
            .complete(
                &node,
                request,
                &test_routes(&[("nonretryable", "test"), ("fallback", "safe")]),
                |_| json!({}),
            )
            .await
            .expect_err("a non-retryable route failure must stop routing");
        assert!(error.to_string().contains("invalid response"));

        let events = route_failure_events(&dir);
        assert_eq!(
            events.len(),
            1,
            "a non-retryable failure must not be duplicated"
        );
        assert_eq!(events[0]["provider"], "nonretryable");
        assert_eq!(events[0]["attempt"], 1);
        assert_eq!(events[0]["kind"], "invalid_response");
        assert_eq!(
            events[0]["retry_decisions"][0]["facts"]["dispatch"],
            "not_sent"
        );
        assert!(events[0].get("inference").is_none());
    }

    #[tokio::test]
    async fn gateway_records_the_final_fallback_failure_without_duplication() {
        let dir = test_dir("route-final");
        let journal = test_journal(&dir, "final-route-test");
        let secrets = SecretStore::default();
        let gateway = test_gateway(Arc::new(RouteProvider), &secrets, &journal);
        let node = test_node();
        let mut request = test_request();
        request.provider = "primary".into();

        let error = gateway
            .complete(
                &node,
                request,
                &test_routes(&[("primary", "test"), ("final-failure", "safe")]),
                |_| json!({}),
            )
            .await
            .expect_err("all retryable route failures must fail after the last route");
        assert!(error.to_string().contains("server error"));

        let events = route_failure_events(&dir);
        assert_eq!(
            events.len(),
            2,
            "each failed route must be journaled exactly once"
        );
        assert_eq!(events[0]["provider"], "primary");
        assert_eq!(events[0]["attempt"], 1);
        assert_eq!(events[0]["kind"], "timed_out");
        assert_eq!(events[1]["provider"], "final-failure");
        assert_eq!(events[1]["attempt"], 2);
        assert_eq!(events[1]["kind"], json!({"http_status": 503}));
    }

    /// Merged public record view: observation records live in the sibling
    /// `audit.jsonl` (ADR 0001), so assertions read both streams.
    fn persisted_text(dir: &Utf8PathBuf) -> String {
        let mut text =
            std::fs::read_to_string(dir.join("journal.jsonl")).expect("journal should be readable");
        let audit = dir.join("audit.jsonl");
        if let Ok(extra) = std::fs::read_to_string(&audit) {
            text.push_str(&extra);
        }
        text
    }

    fn route_failure_events(dir: &Utf8PathBuf) -> Vec<serde_json::Value> {
        persisted_text(dir)
            .lines()
            .map(|line| serde_json::from_str(line).expect("journal line should be valid JSON"))
            .filter(|event: &serde_json::Value| event["t"] == "llm_route_failed")
            .collect()
    }

    #[tokio::test]
    async fn gateway_scans_response_text_for_secrets() {
        let dir = test_dir("gateway-test");
        let journal = test_journal(&dir, "secret-test");
        let secrets = test_secret_store();
        let gateway = test_gateway(Arc::new(LeakingProvider), &secrets, &journal);
        let node = test_node();
        let error = gateway
            .complete(
                &node,
                test_request(),
                &test_routes(&[("leak", "test")]),
                |_| json!({}),
            )
            .await
            .expect_err("gateway should reject leaked secret output");
        assert!(error.to_string().contains("secret `token`"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn split_stream_deltas_do_not_persist_secrets() {
        let dir = test_dir("split-test");
        let journal = test_journal(&dir, "split-test");
        let secrets = test_secret_store();
        let gateway = test_gateway(Arc::new(SplitStreamLeakingProvider), &secrets, &journal);
        let node = test_node();
        let mut request = test_request();
        request.provider = "split-leak".into();
        request.stream = true;
        let error = gateway
            .complete(
                &node,
                request,
                &test_routes(&[("split-leak", "test")]),
                |_| json!({}),
            )
            .await
            .expect_err("split secret must be rejected on completion");
        assert!(error.to_string().contains("secret `token`"));
        let journal_text = persisted_text(&dir);
        assert!(
            !journal_text.contains("secret-value"),
            "split deltas must not persist recoverable secrets"
        );
        // Reconstructing every published delta must still not yield the secret,
        // including across a publish boundary withheld by the holdback window.
        let deltas: String = journal_text
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["t"] == "llm_delta")
            .filter_map(|event| event["text"].as_str().map(str::to_string))
            .collect();
        assert!(
            !deltas.contains("secret-value"),
            "published delta concatenation must not reconstruct the secret"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn safe_stream_still_publishes_deltas_with_secrets_configured() {
        let dir = test_dir("safe-split-test");
        let journal = test_journal(&dir, "safe-split");
        // Unrelated secret: holdback applies but clean text must keep streaming.
        let secrets = test_secret_store();
        let gateway = test_gateway(Arc::new(SafeSplitStreamProvider), &secrets, &journal);
        let node = test_node();
        let mut request = test_request();
        request.provider = "safe-split".into();
        request.stream = true;
        let response = gateway
            .complete(
                &node,
                request,
                &test_routes(&[("safe-split", "test")]),
                |_| json!({}),
            )
            .await
            .expect("clean stream must succeed");
        assert!(matches!(
            response.content.first(),
            Some(llm::ChatContent::Text(text)) if text == "hello world"
        ));
        let journal_text = persisted_text(&dir);
        let deltas: String = journal_text
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["t"] == "llm_delta")
            .filter_map(|event| event["text"].as_str().map(str::to_string))
            .collect();
        assert_eq!(deltas, "hello world");
        assert!(journal_text.contains("llm_call"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn gateway_scans_decoded_tool_arguments_for_secrets() {
        let dir = test_dir("tool-gateway-test");
        let journal = test_journal(&dir, "tool-secret-test");
        let secrets = SecretStore::from_values(BTreeMap::from([(
            "token".into(),
            "secret-\"value\nline".into(),
        )]));
        let gateway = test_gateway(Arc::new(ToolLeakingProvider), &secrets, &journal);
        let node = test_node();

        let error = gateway
            .complete(
                &node,
                test_request(),
                &test_routes(&[("leak", "test")]),
                |_| json!({}),
            )
            .await
            .expect_err("decoded tool arguments must not leak secrets");
        assert!(error.to_string().contains("secret `token`"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn gateway_enforces_accumulated_cost_budget_after_recording_usage() {
        let dir = test_dir("budget-test");
        let journal = test_journal(&dir, "budget-test");
        let secrets = SecretStore::default();
        // The one test that needs a real budget and a real pricing row, so
        // it builds the gateway itself instead of using `test_gateway`.
        let gateway = LlmGateway::new(
            Arc::new(MeteredProvider),
            &secrets,
            &journal,
            CancellationToken::new(),
            LlmCostBudget {
                max_tokens: None,
                max_cost_microusd: Some(1_000_000),
                require_pricing: true,
            },
            vec![ModelRef {
                provider: "metered".into(),
                model: "test".into(),
                input_cost_per_million_usd: Some(1.0),
                cache_creation_input_cost_per_million_usd: None,
                cache_read_input_cost_per_million_usd: None,
                output_cost_per_million_usd: Some(1.0),
                web_search_call_cost_usd: None,
                cost_tiers: Vec::new(),
            }],
        );
        let node = test_node();
        let mut request = test_request();
        request.provider = "metered".into();
        let error = gateway
            .complete(&node, request, &test_routes(&[("metered", "test")]), |_| {
                json!({})
            })
            .await
            .expect_err("cost budget should be exceeded");
        assert!(matches!(
            error,
            StepError::BudgetExceeded {
                resource: "cost_microusd",
                ..
            }
        ));
        assert_eq!(journal.state().budget.cost_microusd, 1_000_001);
    }

    #[tokio::test]
    async fn gateway_dispatches_before_posthoc_when_usage_exceeds_estimate() {
        // Bytes/4 is an average, not a bound: a token-dense report above the
        // admission estimate must still dispatch, then fail post-hoc.
        let dir = test_dir("dense-estimate");
        let journal = test_journal(&dir, "dense-estimate-test");
        let secrets = SecretStore::default();
        let mut request = test_request();
        request.provider = "dense".into();
        let prompt_bytes = serde_json::to_vec(&request)
            .expect("request should serialize")
            .len() as u64;
        let estimate = prompt_bytes
            .div_ceil(4)
            .saturating_add(u64::from(request.max_tokens));
        let called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gateway = LlmGateway::new(
            Arc::new(TokenDenseProvider {
                called: std::sync::Arc::clone(&called),
                input_usage: estimate.saturating_add(10),
            }),
            &secrets,
            &journal,
            CancellationToken::new(),
            LlmCostBudget {
                max_tokens: Some(estimate),
                max_cost_microusd: None,
                require_pricing: false,
            },
            Vec::new(),
        );
        let error = gateway
            .complete(
                &test_node(),
                request,
                &test_routes(&[("dense", "test")]),
                |_| json!({}),
            )
            .await
            .expect_err("token-dense usage above the estimate must fail post-hoc");
        assert!(
            called.load(std::sync::atomic::Ordering::SeqCst),
            "admission must dispatch before post-hoc enforcement"
        );
        assert!(matches!(
            error,
            StepError::BudgetExceeded {
                resource: "tokens",
                ..
            }
        ));
        assert_eq!(
            journal.state().budget.tokens_input,
            estimate.saturating_add(10)
        );
        assert!(persisted_text(&dir).contains("llm_call"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn test_request() -> ChatRequest {
        ChatRequest {
            provider: "leak".into(),
            model: "test".into(),
            system: None,
            messages: vec![ChatMessage::text("user", "safe request")],
            tools: Vec::<ToolSpec>::new(),
            response_schema: None,
            structured_output: model::StructuredOutputMode::Auto,
            temperature: None,
            top_p: None,
            max_tokens: 8,
            stop_sequences: vec![],
            seed: None,
            reasoning_effort: None,
            tool_choice: None,
            parallel_tool_calls: None,
            verbosity: None,
            stream: false,
            prompt_cache: llm::PromptCache::Off,
            cache_write: llm::CacheWritePolicy::Allow,
            cache_retention: None,
            provider_web_search: None,
        }
    }

    #[tokio::test]
    async fn gateway_records_usage_for_contentless_token_exhaustion() {
        // The parser lets reasoning-only incomplete exhaustion through with
        // empty content so its usage survives; the gateway must journal that
        // usage into the budget even though downstream MaxTokens gates will
        // still fail the generation itself.
        let dir = test_dir("exhausted-usage");
        let journal = test_journal(&dir, "exhausted-usage-test");
        let secrets = SecretStore::default();
        let gateway = test_gateway(Arc::new(ExhaustedProvider), &secrets, &journal);
        let mut request = test_request();
        request.provider = "exhausted".into();
        let response = gateway
            .complete(
                &test_node(),
                request,
                &test_routes(&[("exhausted", "test")]),
                |_| json!({}),
            )
            .await
            .expect("exhausted usage must still complete the gateway call");
        assert!(response.content.is_empty());
        assert_eq!(response.stop, StopReason::MaxTokens);
        assert_eq!(journal.state().budget.tokens_input, 10);
        assert_eq!(journal.state().budget.tokens_output, 5);
        assert!(persisted_text(&dir).contains("llm_call"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A provider that answers once with a paused Anthropic turn and then
    /// fails every later call: the first segment response is received,
    /// the continuation response never is.
    struct PauseThenFailProvider {
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl LlmProvider for PauseThenFailProvider {
        fn id(&self) -> &str {
            "pause-then-fail"
        }

        fn capabilities(&self) -> Capabilities {
            Capabilities {
                web_search: true,
                ..Default::default()
            }
        }

        fn hosted_search_dispatch_guard(&self, provider: &str) -> bool {
            provider == "leak"
        }

        async fn complete(&self, request: ChatRequest) -> Result<ChatResponse, LlmError> {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if call > 0 {
                return Err(LlmError::new("continuation failed"));
            }
            Ok(ChatResponse {
                content: vec![llm::ChatContent::Text("partial".into())],
                usage: TokenUsage {
                    input: 10,
                    output: 5,
                    ..Default::default()
                },
                stop: StopReason::PauseTurn,
                provider_state: Some(json!([{
                    "type": "qcg.anthropic_messages",
                    "provider": request.provider,
                    "model": request.model,
                    "paused": true,
                    "turn_open": true,
                    "blocks": [
                        {"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {"query": "query"}}
                    ]
                }])),
                web_search: None,
            })
        }
    }

    fn paused_search_request() -> ChatRequest {
        let mut request = test_request();
        request.provider_web_search = Some(model::ProviderWebSearch::default());
        request
    }

    struct DisconnectingStream {
        send_delta: bool,
        usage: Option<TokenUsage>,
    }

    #[async_trait]
    impl LlmProvider for DisconnectingStream {
        fn id(&self) -> &str {
            "leak"
        }
        fn capabilities(&self) -> Capabilities {
            Capabilities {
                streaming: true,
                ..Default::default()
            }
        }
        async fn complete(&self, _: ChatRequest) -> Result<ChatResponse, LlmError> {
            unreachable!()
        }
        async fn stream(
            &self,
            _: ChatRequest,
            events: tokio::sync::mpsc::Sender<llm::ChatStreamEvent>,
        ) -> Result<(), LlmError> {
            if self.send_delta {
                events
                    .send(llm::ChatStreamEvent::TextDelta {
                        text: "partial".into(),
                    })
                    .await
                    .unwrap();
            }
            let mut error = LlmError::new("stream disconnected");
            error.stream_usage = self.usage.clone().map(Box::new);
            Err(error)
        }
    }

    #[tokio::test]
    async fn stream_disconnect_reports_exposure_only_after_output() {
        let dir = test_dir("stream-disconnect");
        let journal = test_journal(&dir, "stream-disconnect");
        let secrets = SecretStore::default();
        for send_delta in [false, true] {
            let gateway = test_gateway(
                Arc::new(DisconnectingStream {
                    send_delta,
                    usage: None,
                }),
                &secrets,
                &journal,
            );
            let mut request = test_request();
            request.stream = true;
            let failure = gateway
                .complete_with_reuse_and_exposure(
                    &test_node(),
                    request,
                    &test_routes(&[("leak", "test")]),
                    |_| json!({}),
                )
                .await
                .expect_err("stream disconnected");
            assert!(failure.error.to_string().contains("stream disconnected"));
            assert_eq!(failure.fresh_segment_received, send_delta);
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn stream_disconnect_reports_exposure_from_validated_positive_usage() {
        // A failed stream that attached validated positive input usage
        // proves the provider received and accounted for the request, even
        // with no forwarded delta; zero or invalid usage proves nothing.
        let dir = test_dir("stream-usage-exposure");
        let journal = test_journal(&dir, "stream-usage-exposure-test");
        let secrets = SecretStore::default();
        for (usage, expected) in [
            (
                Some(TokenUsage {
                    input: 7,
                    ..Default::default()
                }),
                true,
            ),
            (Some(TokenUsage::default()), false),
            (
                Some(TokenUsage {
                    cached_input: 1,
                    ..Default::default()
                }),
                false,
            ),
        ] {
            let gateway = test_gateway(
                Arc::new(DisconnectingStream {
                    send_delta: false,
                    usage,
                }),
                &secrets,
                &journal,
            );
            let mut request = test_request();
            request.stream = true;
            let failure = gateway
                .complete_with_reuse_and_exposure(
                    &test_node(),
                    request,
                    &test_routes(&[("leak", "test")]),
                    |_| json!({}),
                )
                .await
                .expect_err("stream disconnected");
            assert_eq!(
                failure.fresh_segment_received, expected,
                "validated positive usage only"
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn undelivered_attempt_reports_no_confirmed_exposure() {
        let dir = test_dir("undelivered-attempt");
        let journal = test_journal(&dir, "undelivered-attempt-test");
        let secrets = SecretStore::default();
        let provider = Arc::new(PauseThenFailProvider {
            calls: std::sync::atomic::AtomicUsize::new(1),
        });
        let gateway = test_gateway(provider.clone(), &secrets, &journal);
        let failure = gateway
            .complete_with_reuse_and_exposure(
                &test_node(),
                paused_search_request(),
                &test_routes(&[("leak", "test")]),
                |_| json!({}),
            )
            .await
            .expect_err("the first attempt must fail");
        assert!(
            !failure.fresh_segment_received,
            "a provider attempt whose response never arrived confirms no exposure"
        );
        assert_eq!(
            provider.calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "exactly one undelivered attempt happened"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn failed_continuation_reports_confirmed_segment_exposure() {
        let dir = test_dir("failed-continuation");
        let journal = test_journal(&dir, "failed-continuation-test");
        let secrets = SecretStore::default();
        let provider = Arc::new(PauseThenFailProvider {
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let gateway = test_gateway(provider.clone(), &secrets, &journal);
        let failure = gateway
            .complete_with_reuse_and_exposure(
                &test_node(),
                paused_search_request(),
                &test_routes(&[("leak", "test")]),
                |_| json!({}),
            )
            .await
            .expect_err("the continuation must fail the completion");
        assert!(
            failure.error.to_string().contains("continuation failed"),
            "the failure must come from the continuation attempt: {}",
            failure.error
        );
        assert!(
            failure.fresh_segment_received,
            "the received first segment confirms exposure despite the failed continuation"
        );
        assert_eq!(
            provider.calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "the paused segment and its continuation each dispatch once"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn single_segment_settlement_failure_reports_confirmed_exposure() {
        // A single-segment fresh response that is received and then rejected
        // at post-usage settlement must still report exposure: receipt
        // happens before the budget check, so the failure does not erase it.
        let dir = test_dir("settlement-exposure");
        let journal = test_journal(&dir, "settlement-exposure-test");
        let secrets = SecretStore::default();
        let mut request = test_request();
        request.provider = "dense".into();
        let prompt_bytes = serde_json::to_vec(&request)
            .expect("request should serialize")
            .len() as u64;
        let estimate = prompt_bytes
            .div_ceil(4)
            .saturating_add(u64::from(request.max_tokens));
        let called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gateway = LlmGateway::new(
            Arc::new(TokenDenseProvider {
                called: std::sync::Arc::clone(&called),
                input_usage: estimate.saturating_add(10),
            }),
            &secrets,
            &journal,
            CancellationToken::new(),
            LlmCostBudget {
                max_tokens: Some(estimate),
                max_cost_microusd: None,
                require_pricing: false,
            },
            Vec::new(),
        );
        let failure = gateway
            .complete_with_reuse_and_exposure(
                &test_node(),
                request,
                &test_routes(&[("dense", "test")]),
                |_| json!({}),
            )
            .await
            .expect_err("token-dense usage above the estimate must fail post-hoc");
        assert!(
            matches!(
                failure.error,
                StepError::BudgetExceeded {
                    resource: "tokens",
                    ..
                }
            ),
            "the failure must come from post-usage budget enforcement: {}",
            failure.error
        );
        assert!(
            failure.fresh_segment_received,
            "a received-but-settlement-failed segment confirms exposure"
        );
        assert!(
            called.load(std::sync::atomic::Ordering::SeqCst),
            "admission must dispatch before post-hoc enforcement"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    fn test_routes(routes: &[(&str, &str)]) -> Vec<ModelRef> {
        routes
            .iter()
            .map(|(provider, model)| ModelRef {
                provider: (*provider).into(),
                model: (*model).into(),
                input_cost_per_million_usd: None,
                cache_creation_input_cost_per_million_usd: None,
                cache_read_input_cost_per_million_usd: None,
                output_cost_per_million_usd: None,
                web_search_call_cost_usd: None,
                cost_tiers: Vec::new(),
            })
            .collect()
    }

    fn test_node() -> NodeDef {
        NodeDef {
            id: "llm".into(),
            kind: StepType::literal("llm.generate"),
            needs: vec![],
            when: None,
            on_deps: OnDeps::default(),
            context: vec![],
            output: None,
            artifact: None,
            on_fail: None,
            failure: None,
            retry: None,
            reuse: None,
            params: Default::default(),
        }
    }
}
