use super::*;
use llm::{RequestDispatch, RetryPolicy, TransportFacts, TransportPhase};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;
use tokio::time::Duration;

struct TransportProvider {
    id: &'static str,
    failures: usize,
    calls: AtomicUsize,
    policy: RetryPolicy,
    capabilities: Capabilities,
    emit: bool,
    failed_usage: Vec<Option<TokenUsage>>,
    /// When true, a failed stream also reports unmetered hosted search, so
    /// the failure carries both the unrepresentable-usage and the
    /// unknown-search liabilities at once (seq916 combined failure).
    unresolved_search: bool,
    backoff: Duration,
    failed: Notify,
}

impl TransportProvider {
    fn new(id: &'static str, failures: usize, action: &str) -> Self {
        Self {
            id,
            failures,
            calls: AtomicUsize::new(0),
            emit: false,
            failed_usage: Vec::new(),
            unresolved_search: false,
            capabilities: Capabilities {
                seed: true,
                streaming: true,
                ..Capabilities::default()
            },
            policy: serde_json::from_value(json!({"rules": [{
                "kind": "network", "phase": "connect", "dispatch": "not_sent",
                "action": action, "on_exhausted": "next_route"
            }]}))
            .unwrap(),
            backoff: Duration::ZERO,
            failed: Notify::new(),
        }
    }
    fn fail(&self) -> Result<(), LlmError> {
        let attempt = self.calls.fetch_add(1, Ordering::SeqCst);
        if attempt < self.failures {
            self.failed.notify_one();
            let mut error = LlmError {
                message: "transport unavailable".into(),
                kind: LlmErrorKind::Network,
                facts: TransportFacts {
                    phase: TransportPhase::Connect,
                    dispatch: RequestDispatch::NotSent,
                },
                ..Default::default()
            };
            if let Some(usage) = self.failed_usage.get(attempt) {
                error.facts = TransportFacts {
                    phase: TransportPhase::Response,
                    dispatch: RequestDispatch::Sent,
                };
                error.failed_usage = usage.clone().map(Box::new);
            }
            error.unresolved_hosted_search = self.unresolved_search;
            Err(error)
        } else {
            Ok(())
        }
    }
    fn response() -> ChatResponse {
        ChatResponse {
            content: vec![ChatContent::Text("safe".into())],
            usage: TokenUsage {
                input: 3,
                output: 2,
                ..Default::default()
            },
            stop: StopReason::EndTurn,
            provider_state: None,
            web_search: None,
        }
    }
}

#[async_trait]
impl LlmProvider for TransportProvider {
    fn id(&self) -> &str {
        self.id
    }
    fn capabilities(&self) -> Capabilities {
        self.capabilities.clone()
    }
    fn retry_policy(&self) -> RetryPolicy {
        self.policy.clone()
    }
    fn retry_attempts(&self) -> usize {
        3
    }
    fn stream_retry_attempts(&self) -> usize {
        2
    }
    fn retry_base_backoff(&self) -> Duration {
        self.backoff
    }
    async fn complete(&self, _: ChatRequest) -> Result<ChatResponse, LlmError> {
        self.fail()?;
        Ok(Self::response())
    }
    async fn stream(&self, _: ChatRequest, tx: &mut llm::ChatStream) -> Result<(), LlmError> {
        if self.emit {
            tx.send(llm::ChatStreamEvent::TextDelta {
                text: "visible".into(),
            })
            .await
            .unwrap();
        }
        self.fail()?;
        tx.send(llm::ChatStreamEvent::Completed {
            response: Self::response(),
        })
        .await
        .unwrap();
        Ok(())
    }
    async fn decide(&self, req: llm::DecisionRequest) -> Result<llm::DecisionResponse, LlmError> {
        self.fail()?;
        Ok(llm::DecisionResponse {
            model: req.model,
            answers: BTreeMap::from([("accept".into(), llm::DecisionAnswer::Noul { noul: 0.8 })]),
            usage: llm::DecisionUsage {
                input_tokens: 3,
                output_tokens: 2,
            },
        })
    }
}

fn retry_sent(action: &str) -> RetryPolicy {
    serde_json::from_value(json!({"rules": [{
        "kind": "network", "phase": "response", "dispatch": "sent",
        "action": action, "on_exhausted": "next_route"
    }]}))
    .unwrap()
}

fn router(
    primary: Arc<TransportProvider>,
    fallback: Arc<TransportProvider>,
) -> Arc<dyn LlmProvider> {
    let mut router = llm::LlmRouter::parse_text("").unwrap();
    router.register(primary);
    router.register(fallback);
    Arc::new(router)
}

fn request_for(provider: &str, stream: bool) -> ChatRequest {
    let mut request = test_request();
    request.provider = provider.into();
    request.stream = stream;
    request
}

fn events(dir: &Utf8PathBuf) -> Vec<serde_json::Value> {
    persisted_text(dir)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn liability_positions(recorded: &[serde_json::Value]) -> (usize, usize) {
    let liability = recorded
        .iter()
        .position(|event| event["t"] == "llm_cost_unresolved")
        .expect("fixture must journal llm_cost_unresolved");
    let failed = recorded
        .iter()
        .position(|event| event["t"] == "llm_route_failed")
        .expect("route failure must still be journaled");
    assert!(
        liability < failed,
        "liability must precede the route-failure audit record"
    );
    (liability, failed)
}

#[tokio::test]
async fn gateway_distinguishes_internal_retries_from_declared_fallback_and_records_success() {
    for (action, failures, primary_calls, fallback_calls) in [
        ("retry", 1, 2, 0),
        ("retry", 10, 3, 1),
        ("next_route", 10, 1, 1),
        ("fail_fast", 10, 1, 0),
    ] {
        let primary = Arc::new(TransportProvider::new("primary", failures, action));
        let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
        let dir = test_dir("transport-policy");
        let journal = test_journal(&dir, &uuid::Uuid::now_v7().to_string());
        let secrets = SecretStore::default();
        let gateway = test_gateway(
            router(primary.clone(), fallback.clone()),
            &secrets,
            &journal,
        );
        let request = request_for("primary", false);
        let result = gateway
            .complete(
                &test_node(),
                request,
                &test_routes(&[("primary", "test"), ("fallback", "safe")]),
            )
            .await;
        assert_eq!(result.is_ok(), action != "fail_fast");
        assert_eq!(primary.calls.load(Ordering::SeqCst), primary_calls);
        assert_eq!(fallback.calls.load(Ordering::SeqCst), fallback_calls);
        let recorded = events(&dir);
        for event in &recorded {
            api::RunEvent::from_flat(event)
                .expect("new evidence must decode through the typed public event");
        }
        let failed = recorded
            .iter()
            .find(|event| event["t"] == "llm_route_failed");
        if failures == 1 {
            assert!(failed.is_none());
            let call = recorded
                .iter()
                .find(|event| event["t"] == "llm_call")
                .unwrap();
            assert_eq!(call["retry_decisions"][0]["action"], "retry");
            assert_eq!(call["retry_decisions"][0]["source"], "rule:0");
            assert_eq!(call["retry_decisions"][0]["facts"]["dispatch"], "not_sent");
        } else {
            let failed = failed.unwrap();
            assert_eq!(
                failed["retry_decisions"].as_array().unwrap().len(),
                primary_calls
            );
            assert_eq!(failed["fallback_taken"], fallback_calls > 0);
        }
        assert_eq!(
            journal.state().budget.tokens_input,
            if result.is_ok() { 3 } else { 0 }
        );
        assert_eq!(
            journal.state().budget.tokens_output,
            if result.is_ok() { 2 } else { 0 }
        );
    }
}

#[tokio::test]
async fn gateway_revalidates_fallback_model_without_stripping_seed_or_effort() {
    for stream in [false, true] {
        for effort in [false, true] {
            let mut first = TransportProvider::new("primary", 10, "next_route");
            first.capabilities.reasoning_effort = vec![model::ReasoningEffort::High];
            let primary = Arc::new(first);
            let mut second = TransportProvider::new("fallback", 0, "fail_fast");
            second.capabilities.seed = false;
            let fallback = Arc::new(second);
            let dir = test_dir("fallback-revalidation");
            let journal = test_journal(&dir, &uuid::Uuid::now_v7().to_string());
            let secrets = SecretStore::default();
            let gateway = test_gateway(
                router(primary.clone(), fallback.clone()),
                &secrets,
                &journal,
            );
            let mut request = request_for("primary", stream);
            if effort {
                request.reasoning_effort = Some(model::ReasoningEffort::High);
            } else {
                request.seed = Some(42);
            }
            let error = gateway
                .complete(
                    &test_node(),
                    request,
                    &test_routes(&[("primary", "test"), ("fallback", "safe")]),
                )
                .await
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(if effort { "reasoning_effort" } else { "seed" })
            );
            assert_eq!(primary.calls.load(Ordering::SeqCst), 1);
            assert_eq!(fallback.calls.load(Ordering::SeqCst), 0);
            let failures = route_failure_events(&dir);
            assert_eq!(failures.len(), 2);
            assert_eq!(failures[1]["retry_decisions"][0]["guard"], "terminal_error");
            assert_eq!(failures[1]["fallback_taken"], false);
        }
    }
}

#[tokio::test]
async fn known_retry_usage_is_admitted_before_same_route_dispatch() {
    for (stream, resource, max_tokens, max_cost_microusd, require_pricing, priced, expected_cost) in [
        (false, "tokens_total", None, None, false, false, 0),
        (true, "tokens_total", None, None, false, false, 0),
        (true, "tokens", Some(1_000), None, false, false, 0),
        (true, "cost_microusd", None, Some(1_000), true, true, 2_000),
    ] {
        let mut primary_provider = TransportProvider::new("primary", 1, "retry");
        primary_provider.policy = retry_sent("retry");
        primary_provider.failed_usage = vec![Some(TokenUsage {
            input: 2_000,
            ..Default::default()
        })];
        let primary = Arc::new(primary_provider);
        let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
        let dir = test_dir("same-route-retry-budget");
        let run_id = uuid::Uuid::now_v7().to_string();
        let journal = test_journal(&dir, &run_id);
        let secrets = SecretStore::default();
        let mut routes = test_routes(&[("primary", "test")]);
        if priced {
            routes[0].input_cost_per_million_usd = Some(1.0);
            routes[0].output_cost_per_million_usd = Some(1.0);
        }
        let gateway = LlmGateway::new(
            router(primary.clone(), fallback),
            &secrets,
            &journal,
            CancellationToken::new(),
            LlmCostBudget {
                max_tokens,
                max_cost_microusd,
                require_pricing,
            },
            routes.clone(),
        );
        let local = (resource == "tokens_total").then_some(LocalTokenBudget {
            used: 20,
            allowed: 2020,
            message: "step limit",
        });
        let error = gateway
            .complete_with_reuse_and_exposure(
                &test_node(),
                request_for("primary", stream),
                &routes,
                local,
                None,
            )
            .await
            .expect_err("known failed-attempt usage must reserve budget before retry")
            .error;
        if local.is_some() {
            assert!(matches!(
                error,
                StepError::LocalResourceExhausted {
                    resource: "tokens_total",
                    used: 2020,
                    allowed: 2020,
                    ..
                }
            ));
        } else {
            assert!(
                matches!(error, StepError::BudgetExceeded {resource: actual, ..} if actual == resource)
            );
        }
        assert_eq!(primary.calls.load(Ordering::SeqCst), 1);
        let failed = events(&dir)
            .into_iter()
            .find(|event| event["t"] == "llm_route_failed")
            .expect("the refused retry's known usage must be durable");
        assert_eq!(failed["retry_decisions"][0]["action"], "fail_fast");
        assert_eq!(failed["retry_decisions"][0]["guard"], "admission_rejected");
        api::RunEvent::from_flat(&failed).expect("the refusal must remain a typed public event");
        assert_eq!(journal.state().budget.tokens_input, 2_000);
        assert_eq!(journal.state().budget.cost_microusd, expected_cost);
        drop(gateway);
        drop(journal);
        let replay = JournalWriter::create(&dir.join("journal.jsonl"), &run_id, false, None)
            .expect("the durable retry refusal must replay");
        assert_eq!(replay.state().budget.tokens_input, 2_000);
        assert_eq!(replay.state().budget.cost_microusd, expected_cost);
    }
}

#[tokio::test]
async fn successful_stream_retry_usage_is_settled_per_attempt_and_replayed() {
    let usage = |input| {
        Some(TokenUsage {
            input,
            ..Default::default()
        })
    };
    let valid = Some(TokenUsage {
        input: 13,
        output: 4,
        reasoning: 2,
        cached_input: 3,
        cache_creation_input: 5,
        ..Default::default()
    });
    let invalid = Some(TokenUsage {
        cached_input: 1,
        ..Default::default()
    });
    let success = &[("input_tokens", 3), ("output_tokens", 2)][..];
    for (attempts, expected, expected_retry_cost, expected_cost_estimated, projected) in [
        (
            vec![valid, usage(7)],
            Some((20, 4, 2, 3, 5)),
            Some(145),
            false,
            &[
                ("input_tokens", 23),
                ("output_tokens", 6),
                ("reasoning.output_tokens", 2),
                ("cache_read.input_tokens", 3),
                ("cache_write.input_tokens", 5),
            ][..],
        ),
        (vec![None, invalid.clone()], None, None, true, success),
        (
            vec![invalid, usage(0)],
            Some((0, 0, 0, 0, 0)),
            Some(0),
            true,
            success,
        ),
    ] {
        let attempts_count = attempts.len();
        let mut primary = TransportProvider::new("primary", attempts_count, "retry");
        primary.policy = retry_sent("retry");
        primary.failed_usage = attempts;
        let primary = Arc::new(primary);
        let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
        let dir = test_dir("successful-stream-retry-usage");
        let run_id = uuid::Uuid::now_v7().to_string();
        let journal = test_journal(&dir, &run_id);
        let secrets = SecretStore::default();
        let mut routes = test_routes(&[("primary", "test")]);
        routes[0].input_cost_per_million_usd = Some(1.0);
        routes[0].output_cost_per_million_usd = Some(2.0);
        routes[0].cache_read_input_cost_per_million_usd = Some(1.0);
        routes[0].cache_creation_input_cost_per_million_usd = Some(1.0);
        routes[0].cost_tiers = vec![policy::CostTier {
            threshold_tokens: 10,
            input_cost_per_million_usd: Some(10.0),
            cache_read_input_cost_per_million_usd: Some(1.0),
            cache_creation_input_cost_per_million_usd: Some(1.0),
            output_cost_per_million_usd: Some(20.0),
        }];
        let gateway = LlmGateway::new(
            router(primary.clone(), fallback),
            &secrets,
            &journal,
            CancellationToken::new(),
            LlmCostBudget {
                max_tokens: Some(132),
                max_cost_microusd: Some(1298),
                require_pricing: true,
            },
            routes.clone(),
        )
        .with_reuse(true, None, &dir);
        let node = test_node();
        let request = request_for("primary", true);
        let outcome = gateway
            .complete_with_reuse_and_exposure(
                &node,
                request.clone(),
                &routes,
                Some(LocalTokenBudget {
                    used: 10,
                    allowed: 39,
                    message: "step limit",
                }),
                None,
            )
            .await
            .unwrap();
        assert!(!outcome.reused);
        assert_eq!(
            (outcome.response.usage.input, outcome.response.usage.output),
            (3, 2)
        );
        assert_eq!(primary.calls.load(Ordering::SeqCst), attempts_count + 1);
        assert!(route_failure_events(&dir).is_empty());
        let expected_failed = expected.unwrap_or((0, 0, 0, 0, 0));
        assert_eq!(
            (
                outcome.failed_usage.input,
                outcome.failed_usage.output,
                outcome.failed_usage.reasoning,
                outcome.failed_usage.cached_input,
                outcome.failed_usage.cache_creation_input,
            ),
            expected_failed
        );

        let recorded = events(&dir);
        let call = recorded
            .iter()
            .find(|event| event["t"] == "llm_call")
            .unwrap();
        let event = api::RunEvent::from_flat(call).unwrap();
        let api::RunEventData::LlmCall(data) = &event.data else {
            panic!("expected llm_call")
        };
        assert_eq!(
            data.tokens_total,
            Some(10 + 5 + expected_failed.0 + expected_failed.1)
        );
        assert_eq!(data.max_tokens_total, Some(39));
        assert_eq!(data.retry_decisions.len(), attempts_count);
        assert_eq!(
            (data.tokens.input, data.tokens.output, data.cost_microusd),
            (3, 2, 7)
        );
        assert_eq!(data.failed_retry_cost_microusd, expected_retry_cost);
        assert_eq!(data.cost_estimated, expected_cost_estimated);
        assert_eq!(
            call.get("failed_retry_tokens").is_some(),
            expected.is_some()
        );
        assert_eq!(
            data.failed_retry_tokens.as_ref().map(|t| (
                t.input,
                t.output,
                t.reasoning,
                t.cached_input,
                t.cache_creation_input
            )),
            expected
        );
        for route in [
            api::LlmRouteSpan::from_flat("llm_call", call),
            api::LlmRouteSpan::from_typed(&event.data),
        ] {
            assert_eq!(route.unwrap().token_usage().collect::<Vec<_>>(), projected);
        }
        let budget = journal.state().budget;
        let expected_budget = if expected_failed.0 == 20 {
            (23, 6, 3, 5, 152)
        } else {
            (3, 2, 0, 0, 7)
        };
        assert_eq!(
            (
                budget.tokens_input,
                budget.tokens_output,
                budget.tokens_cached_input,
                budget.tokens_cache_creation_input,
                budget.cost_microusd,
            ),
            expected_budget
        );

        if expected_failed.0 == 20 {
            let calls_before = primary.calls.load(Ordering::SeqCst);
            let mut different_request = request.clone();
            different_request.messages = vec![ChatMessage::text("user", "another request")];
            assert!(
                gateway
                    .complete_with_reuse(&node, different_request, &routes)
                    .await
                    .is_err()
            );
            assert_eq!(primary.calls.load(Ordering::SeqCst), calls_before);
        }

        journal
            .event(
                "step_finished",
                json!({"node": node.id, "status": "success"}),
            )
            .unwrap();
        if expected_failed.0 == 20 {
            let source = Arc::new(ReuseSource::from_events(&run_id, &dir, &events(&dir)));
            let replay_dir = test_dir("successful-stream-retry-memo-replay");
            let replay_journal = test_journal(&replay_dir, "successful-stream-retry-memo-replay");
            let replay_provider = Arc::new(TransportProvider::new("primary", 0, "fail_fast"));
            let replay_fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
            let replay_gateway = LlmGateway::new(
                router(replay_provider.clone(), replay_fallback),
                &secrets,
                &replay_journal,
                CancellationToken::new(),
                LlmCostBudget {
                    max_tokens: Some(132),
                    max_cost_microusd: Some(1298),
                    require_pricing: true,
                },
                routes.clone(),
            )
            .with_reuse(true, Some(source), &replay_dir);
            let replayed = replay_gateway
                .complete_with_reuse(&node, request, &routes)
                .await
                .unwrap();
            assert!(replayed.reused);
            assert_eq!(
                (
                    replayed.failed_usage.input,
                    replayed.failed_usage.output,
                    replayed.failed_usage.reasoning,
                    replayed.failed_usage.cached_input,
                    replayed.failed_usage.cache_creation_input,
                ),
                (
                    outcome.failed_usage.input,
                    outcome.failed_usage.output,
                    outcome.failed_usage.reasoning,
                    outcome.failed_usage.cached_input,
                    outcome.failed_usage.cache_creation_input,
                )
            );
            assert_eq!(replay_provider.calls.load(Ordering::SeqCst), 0);
            drop(replay_gateway);
            drop(replay_journal);
            let _ = std::fs::remove_dir_all(replay_dir);
        }

        drop(gateway);
        drop(journal);
        let reopened = JournalWriter::create(&dir.join("journal.jsonl"), &run_id, false, None)
            .expect("journal replay should recover retry accounting");
        let replayed = reopened.state().budget;
        assert_eq!(
            (
                replayed.tokens_input,
                replayed.tokens_output,
                replayed.tokens_cached_input,
                replayed.tokens_cache_creation_input,
                replayed.cost_microusd,
            ),
            expected_budget
        );
        drop(reopened);
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test]
async fn successful_retry_usage_overflow_is_durable_and_blocks_budgeted_work() {
    for attempts in [vec![u64::MAX, 1], vec![u64::MAX]] {
        let mut primary = TransportProvider::new("primary", attempts.len(), "retry");
        primary.policy = retry_sent("retry");
        primary.failed_usage = attempts
            .iter()
            .map(|input| {
                Some(TokenUsage {
                    input: *input,
                    ..Default::default()
                })
            })
            .collect();
        let primary = Arc::new(primary);
        let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
        let dir = test_dir("successful-retry-usage-overflow");
        let journal = test_journal(&dir, &uuid::Uuid::now_v7().to_string());
        let secrets = SecretStore::default();
        let gateway = test_gateway(router(primary.clone(), fallback), &secrets, &journal);
        let error = gateway
            .complete(
                &test_node(),
                request_for("primary", true),
                &test_routes(&[("primary", "test")]),
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("cannot be represented"));
        assert_eq!(primary.calls.load(Ordering::SeqCst), attempts.len() + 1);
        let recorded = events(&dir);
        assert!(recorded.iter().all(|event| event["t"] != "llm_call"));
        let liability = recorded
            .iter()
            .find(|event| event["t"] == "llm_cost_unresolved")
            .expect("overflow must leave a durable unresolved liability");
        assert_eq!(liability["liability"], "retry_usage_unrepresentable");
        assert!(journal.state().budget.unresolved_llm_cost);
    }
}

#[tokio::test]
async fn dispatched_failure_without_usage_is_durable_and_inexact() {
    let mut primary = TransportProvider::new("primary", 1, "fail_fast");
    primary.policy = retry_sent("fail_fast");
    primary.failed_usage = vec![None];
    let primary = Arc::new(primary);
    let dir = test_dir("unreported-failed-usage");
    let run_id = uuid::Uuid::now_v7().to_string();
    let journal = test_journal(&dir, &run_id);
    let secrets = SecretStore::default();
    let gateway = test_gateway(primary.clone(), &secrets, &journal);

    assert!(
        gateway
            .complete(
                &test_node(),
                request_for("primary", true),
                &test_routes(&[("primary", "test")]),
            )
            .await
            .is_err()
    );
    assert_eq!(primary.calls.load(Ordering::SeqCst), 1);
    let recorded = events(&dir);
    let failure = recorded
        .iter()
        .find(|event| event["t"] == "llm_route_failed")
        .expect("unknown usage must remain journaled");
    assert!(failure["cost_estimated"].as_bool() == Some(true));
    assert!(failure.get("tokens").is_none());
    assert!(failure.get("inference").is_some());
    assert_eq!(journal.state().budget.tokens_input, 0);
    assert!(!journal.state().budget.unresolved_llm_cost);

    drop(gateway);
    drop(journal);
    let replay = JournalWriter::create(&dir.join("journal.jsonl"), &run_id, false, None)
        .expect("the unknown-cost evidence must survive replay");
    assert!(!replay.state().budget.unresolved_llm_cost);
    assert!(events(&dir).iter().any(|event| {
        event["t"] == "llm_route_failed" && event["cost_estimated"].as_bool() == Some(true)
    }));
}

#[tokio::test]
async fn failed_stream_route_settles_known_usage_exactly_once() {
    for (input, expected) in [(13, Some(20)), (u64::MAX, None)] {
        let mut primary = TransportProvider::new("primary", 3, "retry");
        primary.policy = retry_sent("retry");
        primary.failed_usage = vec![
            Some(TokenUsage {
                input,
                cached_input: 2,
                ..Default::default()
            }),
            None,
            Some(TokenUsage {
                input: 7,
                cached_input: 3,
                ..Default::default()
            }),
        ];
        let primary = Arc::new(primary);
        let fallback = Arc::new(TransportProvider::new("fallback", 1, "fail_fast"));
        let dir = test_dir("failed-stream-usage");
        let journal = test_journal(&dir, &uuid::Uuid::now_v7().to_string());
        let secrets = SecretStore::default();
        let gateway = test_gateway(router(primary.clone(), fallback), &secrets, &journal);
        let request = request_for("primary", true);
        assert!(
            gateway
                .complete(
                    &test_node(),
                    request,
                    &test_routes(&[("primary", "test"), ("fallback", "safe")]),
                )
                .await
                .is_err()
        );

        let failures = route_failure_events(&dir);
        assert_eq!(primary.calls.load(Ordering::SeqCst), 3);
        if expected.is_some() {
            assert_eq!(failures.len(), 2);
            assert_eq!(failures[0]["retry_decisions"].as_array().unwrap().len(), 3);
            let event = api::RunEvent::from_flat(&failures[0]).unwrap();
            let api::RunEventData::LlmRouteFailed(data) = event.data else {
                panic!("route failure expected")
            };
            assert!(data.inference.is_some());
            assert!(
                data.cost_estimated,
                "an unreported retry makes the route inexact"
            );
            assert_eq!(
                data.tokens.map(|t| (t.input, t.output, t.cached_input)),
                expected.map(|n| (n, 0, 5))
            );
            assert!(failures[1].get("tokens").is_none());
            assert_ne!(failures[1]["cost_estimated"].as_bool(), Some(true));
            assert_eq!(failures[0]["cost_microusd"], 0);
            assert_eq!(journal.state().budget.tokens_input, 20);
            assert_eq!(journal.state().budget.tokens_output, 0);
            assert_eq!(journal.state().budget.tokens_cached_input, 5);
            assert_eq!(journal.state().budget.cost_microusd, 0);
            assert_eq!(journal.state().budget.llm_calls, 1);
        } else {
            assert!(failures.is_empty());
            assert!(
                events(&dir)
                    .iter()
                    .any(|event| event["t"] == "llm_cost_unresolved"
                        && event["liability"] == "retry_usage_unrepresentable")
            );
            assert!(journal.state().budget.unresolved_llm_cost);
            assert_eq!(journal.state().budget.tokens_input, 0);
            assert_eq!(journal.state().budget.tokens_output, 0);
            assert_eq!(journal.state().budget.cost_microusd, 0);
        }
    }
}

#[tokio::test]
async fn failed_route_then_success_settles_both_charges_exactly_once() {
    // A usage-bearing primary route that exhausts its retries settles its
    // aggregated charge on `llm_route_failed`; the fallback success settles
    // its own `llm_call` charge. The sum lands in the budget once, with no
    // double-count against the success charge or `failed_retry_tokens`.
    let mut primary = TransportProvider::new("primary", 3, "retry");
    primary.policy = retry_sent("retry");
    primary.failed_usage = vec![
        Some(TokenUsage {
            input: 13,
            cached_input: 2,
            ..Default::default()
        }),
        Some(TokenUsage {
            input: 7,
            cached_input: 3,
            ..Default::default()
        }),
        None,
    ];
    let primary = Arc::new(primary);
    let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
    let dir = test_dir("failed-then-success-settles");
    let journal = test_journal(&dir, &uuid::Uuid::now_v7().to_string());
    let secrets = SecretStore::default();
    let mut routes = test_routes(&[("primary", "test"), ("fallback", "safe")]);
    for route in &mut routes {
        route.input_cost_per_million_usd = Some(1.0);
        route.output_cost_per_million_usd = Some(2.0);
    }
    let gateway = LlmGateway::new(
        router(primary.clone(), fallback),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: Some(1_000_000),
            max_cost_microusd: Some(1_000_000),
            require_pricing: true,
        },
        routes.clone(),
    );
    let request = request_for("primary", true);
    let response = gateway
        .complete(&test_node(), request, &routes)
        .await
        .expect("fallback must succeed");
    assert_eq!((response.usage.input, response.usage.output), (3, 2));

    let recorded = events(&dir);
    let failures = route_failure_events(&dir);
    assert_eq!(failures.len(), 1);
    let failed = api::RunEvent::from_flat(&failures[0]).unwrap();
    let api::RunEventData::LlmRouteFailed(failed_data) = failed.data else {
        panic!("route failure expected");
    };
    assert_eq!(
        failed_data
            .tokens
            .as_ref()
            .map(|t| (t.input, t.output, t.cached_input)),
        Some((20, 0, 5))
    );
    // 20 input tokens at 1 USD/M = 20 microUSD; success is 3 in + 2 out = 7.
    assert_eq!(failed_data.cost_microusd, Some(20));
    let call = recorded
        .iter()
        .find(|event| event["t"] == "llm_call")
        .expect("success must journal a call");
    assert_eq!(call["cost_microusd"], 7);
    assert!(call.get("failed_retry_tokens").is_none());
    let budget = journal.state().budget;
    assert_eq!(
        (
            budget.tokens_input,
            budget.tokens_output,
            budget.tokens_cached_input,
            budget.cost_microusd,
            budget.llm_calls,
        ),
        (23, 2, 5, 27, 2)
    );
}

#[tokio::test]
async fn emitted_stream_never_falls_back_even_when_policy_requests_it() {
    let mut first = TransportProvider::new("primary", 10, "next_route");
    first.emit = true;
    first.failed_usage = vec![Some(TokenUsage {
        input: 17,
        ..Default::default()
    })];
    let primary = Arc::new(first);
    let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
    let dir = test_dir("stream-policy-guard");
    let journal = test_journal(&dir, &uuid::Uuid::now_v7().to_string());
    let secrets = SecretStore::default();
    let gateway = test_gateway(
        router(primary.clone(), fallback.clone()),
        &secrets,
        &journal,
    );
    let request = request_for("primary", true);
    assert!(
        gateway
            .complete(
                &test_node(),
                request,
                &test_routes(&[("primary", "test"), ("fallback", "safe")])
            )
            .await
            .is_err()
    );
    assert_eq!(primary.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fallback.calls.load(Ordering::SeqCst), 0);
    let failures = route_failure_events(&dir);
    assert_eq!(failures[0]["fallback_taken"], false);
    assert_eq!(failures[0]["retry_decisions"][0]["guard"], "stream_emitted");
    assert_eq!(failures[0]["tokens"]["input"], 17);
}

#[tokio::test]
async fn dropping_chat_during_backoff_settles_usage_and_releases_the_estimate() {
    let mut first = TransportProvider::new("primary", 1, "retry");
    first.policy = retry_sent("retry");
    first.backoff = Duration::from_secs(60);
    first.failed_usage = vec![Some(TokenUsage {
        input: 13,
        output: 1,
        ..Default::default()
    })];
    let primary = Arc::new(first);
    let dir = test_dir("aborted-backoff");
    let journal = test_journal(&dir, "aborted-backoff");
    let secrets = SecretStore::default();
    let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
    let mut gateway = test_gateway(router(primary.clone(), fallback), &secrets, &journal);
    let mut routes = test_routes(&[("primary", "test")]);
    routes[0].input_cost_per_million_usd = Some(0.0);
    routes[0].output_cost_per_million_usd = Some(1.0);
    let node = test_node();
    let request = request_for("primary", false);
    // Room for the failed token and one request, not two live estimates.
    gateway.budget.max_cost_microusd = Some(1 + u64::from(request.max_tokens));
    tokio::select! {
        biased;
        result = gateway.complete(&node, request.clone(), &routes) => panic!("expected retry backoff, got {result:?}"),
        _ = primary.failed.notified() => {}
    }
    // Like a fail-fast sibling abort, select dropped the pending future
    // without a cooperative cancellation poll. An enclosing retry can run.
    gateway.complete(&node, request, &routes).await.unwrap();
    assert_eq!(primary.calls.load(Ordering::SeqCst), 2);
    for state in [
        journal.state(),
        crate::RunState::fold_journal(&dir.join("journal.jsonl")).unwrap(),
    ] {
        assert_eq!(state.budget.tokens_input, 16);
        assert_eq!(state.budget.cost_microusd, 3);
    }
    drop(gateway);
    drop(journal);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn cancellation_during_backoff_does_not_retry_or_fallback_and_keeps_trace() {
    let mut first = TransportProvider::new("primary", 10, "retry");
    first.policy = retry_sent("retry");
    first.backoff = Duration::from_secs(60);
    first.failed_usage = vec![Some(TokenUsage {
        input: 13,
        ..Default::default()
    })];
    let primary = Arc::new(first);
    let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
    let dir = test_dir("retry-cancel");
    let journal = test_journal(&dir, &uuid::Uuid::now_v7().to_string());
    let secrets = SecretStore::default();
    let token = CancellationToken::new();
    let gateway = LlmGateway::new(
        router(primary.clone(), fallback.clone()),
        &secrets,
        &journal,
        token.clone(),
        LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: None,
            require_pricing: false,
        },
        vec![],
    );
    let canceler = tokio::spawn({
        let primary = primary.clone();
        async move {
            primary.failed.notified().await;
            tokio::time::sleep(Duration::from_millis(10)).await;
            token.cancel();
        }
    });
    let request = request_for("primary", true);
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        gateway.complete_with_reuse_and_exposure(
            &test_node(),
            request,
            &test_routes(&[("primary", "test"), ("fallback", "safe")]),
            None,
            None,
        ),
    )
    .await
    .unwrap();
    let failure = result.expect_err("canceling retry backoff should stop the route");
    assert!(matches!(failure.error, StepError::Cancelled), "{failure:?}");
    assert!(failure.fresh_segment_received);
    canceler.await.unwrap();
    assert_eq!(primary.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fallback.calls.load(Ordering::SeqCst), 0);
    let failures = route_failure_events(&dir);
    assert_eq!(failures[0]["retry_decisions"][0]["action"], "retry");
    assert_eq!(failures[0]["retry_decisions"][1]["kind"], "canceled");
    assert!(failures[0]["retry_decisions"][1]["attempt"].is_null());
    assert_eq!(failures[0]["retry_decisions"][1]["source"], "gateway");
    assert_eq!(failures[0]["fallback_taken"], false);
    assert_eq!(failures[0]["tokens"]["input"], 13);
    assert_eq!(journal.state().budget.tokens_input, 13);
}

#[tokio::test]
async fn decision_retry_success_is_journaled_and_accounted_once() {
    let mut primary = TransportProvider::new("primary", 1, "retry");
    primary.policy = retry_sent("retry");
    primary.failed_usage = vec![Some(TokenUsage {
        input: 2,
        output: 1,
        ..Default::default()
    })];
    let primary = Arc::new(primary);
    let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
    let dir = test_dir("decision-policy");
    let journal = test_journal(&dir, &uuid::Uuid::now_v7().to_string());
    let secrets = SecretStore::default();
    let gateway = test_gateway(router(primary.clone(), fallback), &secrets, &journal);
    let request = serde_json::from_value(json!({"provider": "primary", "model": "test", "state": {}, "questions": {"accept": {"type": "noul", "instructions": "Accept?"}}})).unwrap();
    let mut routes = test_routes(&[("primary", "test")]);
    routes[0].input_cost_per_million_usd = Some(1.0);
    routes[0].output_cost_per_million_usd = Some(1.0);
    gateway
        .decide(&test_node(), request, &routes[0], 8)
        .await
        .unwrap();
    let recorded = events(&dir);
    let call = recorded
        .iter()
        .find(|event| event["t"] == "llm_call")
        .unwrap();
    assert_eq!(call["retry_decisions"][0]["source"], "rule:0");
    assert_eq!(call["failed_retry_tokens"]["input"], 2);
    assert_eq!(call["failed_retry_tokens"]["output"], 1);
    assert_eq!(call["failed_retry_cost_microusd"], 3);
    assert_eq!(call["cost_microusd"], 5);
    assert_eq!(primary.calls.load(Ordering::SeqCst), 2);
    assert_eq!(journal.state().budget.tokens_input, 5);
    assert_eq!(journal.state().budget.tokens_output, 3);
    api::RunEvent::from_flat(call).unwrap();
}

#[tokio::test]
async fn decision_terminal_failure_settles_each_attempt_and_replays() {
    let mut primary = TransportProvider::new("primary", 10, "retry");
    primary.policy = retry_sent("retry");
    primary.failed_usage = vec![
        Some(TokenUsage {
            input: 2,
            output: 1,
            ..Default::default()
        }),
        Some(TokenUsage {
            input: 3,
            output: 2,
            ..Default::default()
        }),
        Some(TokenUsage {
            input: 4,
            output: 1,
            ..Default::default()
        }),
    ];
    let primary = Arc::new(primary);
    let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
    let dir = test_dir("decision-retry-terminal");
    let run_id = uuid::Uuid::now_v7().to_string();
    let journal = test_journal(&dir, &run_id);
    let secrets = SecretStore::default();
    let gateway = test_gateway(router(primary.clone(), fallback), &secrets, &journal);
    let request = serde_json::from_value(json!({"provider": "primary", "model": "test", "state": {}, "questions": {"accept": {"type": "noul", "instructions": "Accept?"}}})).unwrap();
    let mut routes = test_routes(&[("primary", "test")]);
    routes[0].input_cost_per_million_usd = Some(1.0);
    routes[0].output_cost_per_million_usd = Some(1.0);
    let error = gateway
        .decide(&test_node(), request, &routes[0], 32)
        .await
        .expect_err("exhausted decision retries must fail");
    assert!(matches!(error, StepError::Failed { .. }));
    assert_eq!(primary.calls.load(Ordering::SeqCst), 3);
    let failed = events(&dir)
        .into_iter()
        .find(|event| event["t"] == "llm_route_failed")
        .expect("terminal decision usage must be durable");
    assert_eq!(failed["tokens"]["input"], 9);
    assert_eq!(failed["tokens"]["output"], 4);
    assert_eq!(failed["cost_microusd"], 13);
    api::RunEvent::from_flat(&failed).expect("route failure must remain a typed public event");
    assert_eq!(journal.state().budget.tokens_input, 9);
    assert_eq!(journal.state().budget.tokens_output, 4);
    assert_eq!(journal.state().budget.cost_microusd, 13);
    drop(gateway);
    drop(journal);
    let replay = JournalWriter::create(&dir.join("journal.jsonl"), &run_id, false, None)
        .expect("the durable decision failure must replay");
    assert_eq!(replay.state().budget.tokens_input, 9);
    assert_eq!(replay.state().budget.tokens_output, 4);
    assert_eq!(replay.state().budget.cost_microusd, 13);
}

#[tokio::test]
async fn decision_retry_refused_when_failed_usage_reaches_ceiling() {
    let mut primary = TransportProvider::new("primary", 10, "retry");
    primary.policy = retry_sent("retry");
    primary.failed_usage = vec![Some(TokenUsage {
        input: 8,
        ..Default::default()
    })];
    let primary = Arc::new(primary);
    let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
    let dir = test_dir("decision-retry-ceiling");
    let journal = test_journal(&dir, &uuid::Uuid::now_v7().to_string());
    let secrets = SecretStore::default();
    let gateway = test_gateway(router(primary.clone(), fallback), &secrets, &journal);
    let request = serde_json::from_value(json!({"provider": "primary", "model": "test", "state": {}, "questions": {"accept": {"type": "noul", "instructions": "Accept?"}}})).unwrap();
    let error = gateway
        .decide(
            &test_node(),
            request,
            &test_routes(&[("primary", "test")])[0],
            8,
        )
        .await
        .expect_err("known failed usage at the ceiling must refuse the retry");
    assert!(matches!(
        error,
        StepError::LocalResourceExhausted {
            resource: "tokens_total",
            used: 8,
            allowed: 8,
            ..
        }
    ));
    assert_eq!(primary.calls.load(Ordering::SeqCst), 1);
    let failed = events(&dir)
        .into_iter()
        .find(|event| event["t"] == "llm_route_failed")
        .expect("the refused retry's known usage must be durable");
    assert_eq!(failed["retry_decisions"][0]["action"], "fail_fast");
    assert_eq!(failed["retry_decisions"][0]["guard"], "admission_rejected");
    api::RunEvent::from_flat(&failed).expect("the refusal must remain a typed public event");
    assert_eq!(journal.state().budget.tokens_input, 8);
}

#[tokio::test]
async fn failed_stream_retries_price_each_attempt_at_its_own_tier() {
    // Defect 1 (seq906): two failed attempts of 60 input tokens each must
    // price at the base rate twice, not once at the aggregate 120-token tier.
    // Tier threshold 100: base 1 USD/M input, tier 10 USD/M input.
    let usage_60 = |input| {
        Some(TokenUsage {
            input,
            ..Default::default()
        })
    };
    let mut primary = TransportProvider::new("primary", 3, "retry");
    primary.policy = retry_sent("retry");
    primary.failed_usage = vec![usage_60(60), usage_60(60), None];
    let primary = Arc::new(primary);
    let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
    let dir = test_dir("failed-tier-per-attempt");
    let journal = test_journal(&dir, &uuid::Uuid::now_v7().to_string());
    let secrets = SecretStore::default();
    let mut routes = test_routes(&[("primary", "test")]);
    routes[0].input_cost_per_million_usd = Some(1.0);
    routes[0].output_cost_per_million_usd = Some(2.0);
    routes[0].cost_tiers = vec![policy::CostTier {
        threshold_tokens: 100,
        input_cost_per_million_usd: Some(10.0),
        cache_read_input_cost_per_million_usd: None,
        cache_creation_input_cost_per_million_usd: None,
        output_cost_per_million_usd: Some(20.0),
    }];
    let gateway = LlmGateway::new(
        router(primary.clone(), fallback),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: Some(1_000_000),
            max_cost_microusd: Some(1_000_000),
            require_pricing: true,
        },
        routes.clone(),
    );
    let request = request_for("primary", true);
    assert!(
        gateway
            .complete(&test_node(), request, &routes)
            .await
            .is_err()
    );
    assert_eq!(primary.calls.load(Ordering::SeqCst), 3);
    let failures = route_failure_events(&dir);
    assert_eq!(failures.len(), 1);
    // Aggregate tokens stay summed; the charge must be per-attempt.
    assert_eq!(failures[0]["tokens"]["input"], 120);
    // Per-attempt base price: 60 input tokens at 1 USD/M = 60 microUSD each.
    let per_attempt = 60u64;
    let expected = per_attempt * 2;
    assert_eq!(failures[0]["cost_microusd"], expected);
    // The aggregate-tier price would be 120 at 10 USD/M = 1200 microUSD.
    assert_ne!(failures[0]["cost_microusd"], 120u64 * 10);
    let event = api::RunEvent::from_flat(&failures[0]).unwrap();
    let api::RunEventData::LlmRouteFailed(data) = event.data else {
        panic!("route failure expected");
    };
    assert_eq!(data.cost_microusd, Some(expected));
    let budget = journal.state().budget;
    assert_eq!((budget.tokens_input, budget.cost_microusd), (120, expected));
}

#[tokio::test]
async fn failed_usage_blocks_fallback_once_budget_is_exhausted() {
    // Defect 2 (seq905): after the primary settles 100 input tokens against
    // a 100-token limit, the fallback must not dispatch. The failed charge
    // stays settled exactly once.
    let mut first = TransportProvider::new("primary", 10, "next_route");
    first.policy = retry_sent("next_route");
    first.failed_usage = vec![Some(TokenUsage {
        input: 100,
        ..Default::default()
    })];
    let primary = Arc::new(first);
    let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
    let dir = test_dir("failed-budget-gate");
    let journal = test_journal(&dir, &uuid::Uuid::now_v7().to_string());
    let secrets = SecretStore::default();
    let routes = test_routes(&[("primary", "test"), ("fallback", "safe")]);
    let gateway = LlmGateway::new(
        router(primary.clone(), fallback.clone()),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: Some(100),
            max_cost_microusd: None,
            require_pricing: false,
        },
        routes.clone(),
    );
    let mut request = request_for("primary", false);
    // Admission estimates prompt bytes/4 plus max output: keep the estimate
    // at the 100-token limit so the primary dispatches but any further
    // spend exceeds it.
    request.max_tokens = 1;
    let error = gateway
        .complete(&test_node(), request, &routes)
        .await
        .expect_err("exhausted budget must stop the fallback");
    assert!(
        matches!(error, StepError::BudgetExceeded { resource: "tokens", used, limit: 100 } if used > 100),
        "expected tokens BudgetExceeded, got {error}"
    );
    assert_eq!(primary.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        fallback.calls.load(Ordering::SeqCst),
        0,
        "fallback must not dispatch past an exhausted budget"
    );
    let failures = route_failure_events(&dir);
    assert_eq!(failures.len(), 1);
    // The next route was selected, but admission stopped its dispatch.
    assert_eq!(failures[0]["fallback_taken"], true);
    assert_eq!(failures[0]["tokens"]["input"], 100);
    let budget = journal.state().budget;
    assert_eq!(
        (budget.tokens_input, budget.tokens_output, budget.llm_calls),
        (100, 0, 1),
        "failed charge settles exactly once"
    );
}

#[tokio::test]
async fn affordable_fallback_reuses_segment_reservation_without_double_count() {
    // Defect 2 (seq910): the segment-held estimate covers the fallback
    // instead of adding to it. Settled 20 + fallback 100 fits in 150, while
    // the old settled + held + fallback (20 + 100 + 100) would reject.
    let mut first = TransportProvider::new("primary", 10, "next_route");
    first.policy = retry_sent("next_route");
    first.failed_usage = vec![Some(TokenUsage {
        input: 20,
        ..Default::default()
    })];
    let primary = Arc::new(first);
    let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
    let dir = test_dir("affordable-fallback-transfer");
    let journal = test_journal(&dir, &uuid::Uuid::now_v7().to_string());
    let secrets = SecretStore::default();
    let routes = test_routes(&[("primary", "test"), ("fallback", "safe")]);
    let gateway = LlmGateway::new(
        router(primary.clone(), fallback.clone()),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: Some(150),
            max_cost_microusd: None,
            require_pricing: false,
        },
        routes.clone(),
    );
    let mut request = request_for("primary", true);
    request.max_tokens = 1;
    // Serialized request is ~394 bytes: estimate is 100 tokens for both the
    // segment reservation and the fallback probe.
    let response = gateway
        .complete(&test_node(), request, &routes)
        .await
        .expect("affordable fallback must dispatch with transfer semantics");
    assert_eq!((response.usage.input, response.usage.output), (3, 2));
    assert_eq!(primary.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fallback.calls.load(Ordering::SeqCst), 1);
    let failures = route_failure_events(&dir);
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0]["tokens"]["input"], 20);
    // Failed 20 + success 3 in, 2 out: no double count, no leak in the fold.
    let budget = journal.state().budget;
    assert_eq!(
        (
            budget.tokens_input,
            budget.tokens_output,
            budget.cost_microusd,
            budget.llm_calls
        ),
        (23, 2, 0, 2),
        "failed and success charges settle exactly once"
    );
    // No reservation leak: a second segment still admits (spent 23
    // + held 100 fits in 150; a leaked 100 would project 223 and reject).
    // Dispatch a success-only call on the fallback route directly.
    let mut direct = request_for("fallback", false);
    direct.model = "safe".into();
    direct.max_tokens = 1;
    let direct_routes = test_routes(&[("fallback", "safe")]);
    let direct_gateway = LlmGateway::new(
        router(primary.clone(), fallback.clone()),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: Some(150),
            max_cost_microusd: None,
            require_pricing: false,
        },
        direct_routes.clone(),
    );
    direct_gateway
        .complete(&test_node(), direct, &direct_routes)
        .await
        .expect("released transfer reservation must not leak into the next call");
}

/// Shared seq907/seq913 fixture: the primary streams a priced usage whose
/// charge overflows u64, so settlement must journal the success-path
/// liability and refuse the fallback without dispatching it.
struct UnrepresentableFailedFixture {
    dir: Utf8PathBuf,
    run_id: String,
    journal: JournalWriter,
    primary: Arc<TransportProvider>,
    fallback: Arc<TransportProvider>,
    secrets: SecretStore,
}

async fn run_unrepresentable_failed_charge(dir_label: &str) -> UnrepresentableFailedFixture {
    run_unrepresentable_failed_charge_with_search(dir_label, false).await
}

/// seq916: when `unknown_search` is true the failed stream additionally
/// reports unmetered hosted search, so the single failure carries both the
/// unrepresentable-usage and the unknown-search liabilities at once.
async fn run_unrepresentable_failed_charge_with_search(
    dir_label: &str,
    unknown_search: bool,
) -> UnrepresentableFailedFixture {
    let mut first = TransportProvider::new("primary", 10, "next_route");
    first.policy = retry_sent("next_route");
    first.failed_usage = vec![Some(TokenUsage {
        input: 3_000_000_000,
        ..Default::default()
    })];
    first.unresolved_search = unknown_search;
    let primary = Arc::new(first);
    let fallback = Arc::new(TransportProvider::new("fallback", 0, "fail_fast"));
    let run_id = uuid::Uuid::now_v7().to_string();
    let dir = test_dir(dir_label);
    let journal = test_journal(&dir, &run_id);
    let secrets = SecretStore::default();
    let mut routes = test_routes(&[("primary", "test"), ("fallback", "safe")]);
    for route in &mut routes {
        route.input_cost_per_million_usd = Some(10_000_000_000.0);
        route.output_cost_per_million_usd = Some(0.0);
    }
    let gateway = LlmGateway::new(
        router(primary.clone(), fallback.clone()),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: Some(10_000_000_000),
            max_cost_microusd: Some(u64::MAX),
            require_pricing: true,
        },
        routes.clone(),
    );
    let mut request = request_for("primary", true);
    request.max_tokens = 1;
    let error = gateway
        .complete(&test_node(), request, &routes)
        .await
        .expect_err("unrepresentable failed charge must block the fallback");
    if unknown_search {
        // The search guard makes the router fail fast (never retry hosted
        // search), so the raw transport error surfaces instead of the
        // fallback-admission gate: the journal still carries both
        // liabilities liability-first, and replay still refuses spend.
        assert!(
            error.to_string().contains("transport unavailable"),
            "search-guarded failure must fail fast, got {error}"
        );
    } else {
        assert!(
            error.to_string().contains("unresolved LLM cost liability"),
            "unresolved gate must block fallback, got {error}"
        );
    }
    assert_eq!(primary.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        fallback.calls.load(Ordering::SeqCst),
        0,
        "fallback must not dispatch after an unrepresentable failed charge"
    );
    drop(gateway);
    UnrepresentableFailedFixture {
        dir,
        run_id,
        journal,
        primary,
        fallback,
        secrets,
    }
}

/// Replays each durable prefix ending at `boundaries` (event indices) and
/// asserts it reopens spend-refusing with the exact settled totals, then
/// refuses admission through the real gateway path. `expect_search` also
/// requires the unknown-search liability flag.
async fn assert_prefixes_refuse_spend(
    fixture: &UnrepresentableFailedFixture,
    boundaries: [usize; 2],
    prefix_label: &str,
    expect_search: bool,
) {
    let lines: Vec<String> = std::fs::read_to_string(fixture.dir.join("journal.jsonl"))
        .expect("journal should be readable")
        .lines()
        .map(str::to_owned)
        .collect();
    for (n, boundary) in boundaries.into_iter().enumerate() {
        let prefix_dir = fixture.dir.join(format!("{prefix_label}-{n}"));
        std::fs::create_dir_all(&prefix_dir).expect("prefix dir should be creatable");
        std::fs::write(
            prefix_dir.join("journal.jsonl"),
            lines[..=boundary].join("\n") + "\n",
        )
        .expect("prefix journal should be writable");
        let replay_journal = crate::JournalWriter::create(
            &prefix_dir.join("journal.jsonl"),
            &fixture.run_id,
            false,
            None,
        )
        .expect("truncated prefix should reopen");
        // Every prefix containing any part of this liability's recording
        // replays spend-refusing with exact token totals: the token-less
        // audit record adds no budget state, so the full sequence settles
        // tokens exactly once.
        let budget = replay_journal.state().budget;
        assert!(
            budget.unresolved_llm_cost,
            "prefix ending at event {boundary} must replay spend-refusing"
        );
        if expect_search {
            assert!(
                budget.unresolved_search_cost,
                "prefix ending at event {boundary} must keep the search pricing signal"
            );
        }
        assert_eq!(budget.tokens_input, 3_000_000_000);
        assert_eq!(budget.tokens_output, 0);
        assert_eq!(budget.cost_microusd, 0);
        assert_eq!(budget.llm_calls, 1);
        let replay = test_gateway(
            router(fixture.primary.clone(), fixture.fallback.clone()),
            &fixture.secrets,
            &replay_journal,
        );
        let retry = request_for("fallback", false);
        let refused = replay
            .complete(&test_node(), retry, &test_routes(&[("fallback", "test")]))
            .await
            .expect_err("truncated prefix must still refuse spend");
        assert!(
            refused
                .to_string()
                .contains("unresolved LLM cost liability"),
            "prefix ending at event {boundary}: got {refused}"
        );
    }
    assert_eq!(
        fixture.fallback.calls.load(Ordering::SeqCst),
        0,
        "no {prefix_label} replay may dispatch the fallback"
    );
}

#[tokio::test]
async fn unrepresentable_failed_usage_journals_liability_and_blocks_fallback() {
    // Defect 1 (seq907): a priced failed usage whose charge overflows u64
    // must journal the success-path liability, set the unresolved flag, and
    // block the fallback. Classification mirrors the success path: only
    // Unrepresentable (not Invalid/unpriced) takes this branch.
    let UnrepresentableFailedFixture {
        dir,
        journal,
        primary,
        fallback,
        secrets,
        ..
    } = run_unrepresentable_failed_charge("failed-unrepresentable-liability").await;
    // seq913: the transient gate must be active before the first durable
    // write covering this liability, so concurrent admission cannot slip in
    // during either append.
    assert_eq!(
        journal.llm_reservations.lock().unwrap().take_gate_probe(),
        Some(true),
        "unresolved-cost gate must be active before the first durable write"
    );
    let recorded: Vec<serde_json::Value> = events(&dir);
    let (liability_idx, failed_idx) = liability_positions(&recorded);
    assert!(
        recorded[failed_idx].get("tokens").is_none(),
        "audit record must not re-settle tokens already settled by the liability"
    );
    let liability = &recorded[liability_idx];
    assert_eq!(liability["liability"], "actual_cost_unrepresentable");
    assert_eq!(liability["tokens"]["input"], 3_000_000_000_u64);
    // A failure without hosted search leaves the success-path liability
    // shape untouched: no search marker rides with it.
    assert!(
        liability.get("web_search").is_none(),
        "search-free liability must not carry a web_search marker"
    );
    // Exactly-once token settlement: tokens settle once via the liability,
    // not twice via route_failed + liability.
    let budget = journal.state().budget;
    assert!(budget.unresolved_llm_cost);
    assert!(
        !budget.unresolved_search_cost,
        "a search-free failure must not mark unresolved search cost"
    );
    assert_eq!(budget.tokens_input, 3_000_000_000);
    assert_eq!(budget.tokens_output, 0);
    assert_eq!(budget.cost_microusd, 0);
    assert_eq!(budget.llm_calls, 1);
    // The durable flag survives reopen and still refuses further spend.
    let replay = test_gateway(
        router(primary.clone(), fallback.clone()),
        &secrets,
        &journal,
    );
    let retry = request_for("fallback", false);
    let refused = replay
        .complete(&test_node(), retry, &test_routes(&[("fallback", "test")]))
        .await
        .expect_err("replayed unresolved liability must refuse admission");
    assert!(
        refused
            .to_string()
            .contains("unresolved LLM cost liability"),
        "got {refused}"
    );
}

#[tokio::test]
async fn unrepresentable_failed_write_prefixes_all_refuse_spend() {
    // seq913 replay-prefix argument: a crash after any prefix of the fixed
    // write sequence must leave replay with `unresolved_llm_cost` set, so a
    // resumed run refuses spend. Truncate the journal after each of the new
    // writes ([liability], then [liability, route_failed]), reopen each
    // prefix as a crashed run, and assert the flag, exact token totals, and
    // admission refusal through the real gateway path.
    let fixture = run_unrepresentable_failed_charge("failed-unrepresentable-prefix").await;
    let parsed: Vec<serde_json::Value> = std::fs::read_to_string(fixture.dir.join("journal.jsonl"))
        .expect("journal should be readable")
        .lines()
        .map(|line| serde_json::from_str(line).expect("journal line should be valid JSON"))
        .collect();
    let (liability_idx, failed_idx) = liability_positions(&parsed);
    assert_prefixes_refuse_spend(&fixture, [liability_idx, failed_idx], "prefix", false).await;
}

#[tokio::test]
async fn combined_unrepresentable_and_unknown_search_first_prefix_carries_both_liabilities() {
    // seq916: when the failed stream reports unrepresentable usage AND
    // unmetered hosted search, the FIRST durable record must carry both
    // liabilities. A crash after that first append replays with
    // `unresolved_llm_cost` and `unresolved_search_cost` both set, so the
    // search pricing-coverage signal (`run_cost_metrics.priced`) stays
    // degraded on every durable prefix. The token-less audit record that
    // follows re-asserts only the idempotent search flag: tokens and calls
    // settle exactly once.
    let fixture =
        run_unrepresentable_failed_charge_with_search("failed-combined-liabilities", true).await;
    let recorded: Vec<serde_json::Value> = events(&fixture.dir);
    let (liability_idx, failed_idx) = liability_positions(&recorded);
    let liability = &recorded[liability_idx];
    assert_eq!(liability["liability"], "actual_cost_unrepresentable");
    assert_eq!(liability["tokens"]["input"], 3_000_000_000_u64);
    // The first record mirrors the `llm_route_failed` search shape: unknown
    // (`null`) units with an unmetered (`null`) charge. Dropping this marker
    // must fail this test via the first-prefix search-flag assertion below.
    assert_eq!(liability["web_search"]["calls"], serde_json::Value::Null);
    assert_eq!(
        liability["web_search"]["cost_microusd"],
        serde_json::Value::Null
    );
    assert!(
        recorded[failed_idx].get("tokens").is_none(),
        "audit record must not re-settle tokens already settled by the liability"
    );
    assert_eq!(
        recorded[failed_idx]["web_search"]["calls"],
        serde_json::Value::Null
    );
    assert_eq!(
        recorded[failed_idx]["web_search"]["cost_microusd"],
        serde_json::Value::Null
    );
    // Full journal: both flags set, tokens settled exactly once.
    let budget = fixture.journal.state().budget;
    assert!(budget.unresolved_llm_cost);
    assert!(
        budget.unresolved_search_cost,
        "combined failure must mark unresolved search cost"
    );
    assert_eq!(budget.tokens_input, 3_000_000_000);
    assert_eq!(budget.tokens_output, 0);
    assert_eq!(budget.cost_microusd, 0);
    assert_eq!(budget.llm_calls, 1);
    // Every durable prefix replays with both flags and exact totals; the
    // pricing-coverage signal degrades from the first record on, which is
    // what keeps `run_cost_metrics.priced` false for a crashed run.
    assert_prefixes_refuse_spend(
        &fixture,
        [liability_idx, failed_idx],
        "combined-prefix",
        true,
    )
    .await;
}
