use super::*;
use llm::{RequestDispatch, TransportFacts, TransportPhase};
use std::sync::atomic::{AtomicUsize, Ordering};

/// A provider that returns caller-chosen usage verbatim, standing in for a
/// wire parser that marked absent cache splits omitted.
struct OmittedUsageProvider {
    id: &'static str,
    usage: TokenUsage,
}

#[async_trait]
impl LlmProvider for OmittedUsageProvider {
    fn id(&self) -> &str {
        self.id
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    async fn complete(&self, _: ChatRequest) -> Result<ChatResponse, LlmError> {
        Ok(ChatResponse {
            content: vec![ChatContent::Text("ok".into())],
            usage: self.usage.clone(),
            stop: StopReason::EndTurn,
            provider_state: None,
            web_search: None,
        })
    }
}

/// A provider whose stream fails with caller-chosen usage, standing in for a
/// failed parser-reported attempt with an omitted cache split.
struct OmittedFailedStreamProvider {
    usage: TokenUsage,
    calls: AtomicUsize,
}

#[async_trait]
impl LlmProvider for OmittedFailedStreamProvider {
    fn id(&self) -> &str {
        "omitted-fail"
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            streaming: true,
            ..Capabilities::default()
        }
    }
    async fn complete(&self, _: ChatRequest) -> Result<ChatResponse, LlmError> {
        unreachable!("omitted failure fixture streams");
    }
    async fn stream(
        &self,
        _: ChatRequest,
        _: tokio::sync::mpsc::Sender<llm::ChatStreamEvent>,
    ) -> Result<(), LlmError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(LlmError {
            message: "transport unavailable".into(),
            kind: LlmErrorKind::Network,
            facts: TransportFacts {
                phase: TransportPhase::Response,
                dispatch: RequestDispatch::Sent,
            },
            stream_usage: Some(Box::new(self.usage.clone())),
            ..Default::default()
        })
    }
}

fn omitted_pricing(read: Option<f64>, creation: Option<f64>) -> ModelRef {
    ModelRef {
        provider: "omitted".into(),
        model: "test".into(),
        input_cost_per_million_usd: Some(1.0),
        output_cost_per_million_usd: Some(1.0),
        cache_read_input_cost_per_million_usd: read,
        cache_creation_input_cost_per_million_usd: creation,
        web_search_call_cost_usd: None,
        cost_tiers: Vec::new(),
    }
}

fn failed_pricing() -> Vec<ModelRef> {
    vec![ModelRef {
        provider: "omitted-fail".into(),
        model: "test".into(),
        input_cost_per_million_usd: Some(1.0),
        output_cost_per_million_usd: Some(1.0),
        cache_read_input_cost_per_million_usd: Some(1.0),
        cache_creation_input_cost_per_million_usd: Some(2.0),
        web_search_call_cost_usd: None,
        cost_tiers: Vec::new(),
    }]
}

fn priced_gateway<'a>(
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
        vec![],
    )
}

#[test]
fn omitted_creation_prices_residual_at_dearest_rate() {
    // Auditor shape: 100 inclusive input with 40 unreported writes, priced
    // 1 ordinary / 2 creation. True possible is 60*1 + 40*2 = 140; the
    // settler only sees unattributed residual, so it prices the whole
    // residual at the dearest candidate: 100*2 = 200, never below 140.
    let dir = test_dir("omitted-unit");
    let journal = test_journal(&dir, "omitted-unit");
    let secrets = SecretStore::default();
    let gateway = priced_gateway(
        Arc::new(OmittedUsageProvider {
            id: "omitted",
            usage: TokenUsage::default(),
        }),
        &secrets,
        &journal,
    );
    let node = test_node();
    let routes = vec![omitted_pricing(Some(1.0), Some(2.0))];

    let omitted = TokenUsage {
        input: 100,
        cache_creation_input_omitted: true,
        ..Default::default()
    };
    let settled = gateway
        .cost_microusd(&node, &routes, "omitted", "test", &omitted, None, None)
        .expect("omitted creation must price");
    assert_eq!(settled.microusd, 200);
    assert!(settled.estimated, "dearest-rate settlement is an estimate");
    assert!(
        settled.microusd >= 140,
        "conservative input share must cover the 40 unreported writes at 2: {}",
        settled.microusd
    );

    // The same totals with an explicit zero creation split price exactly.
    let explicit = TokenUsage {
        input: 100,
        ..Default::default()
    };
    let settled = gateway
        .cost_microusd(&node, &routes, "omitted", "test", &explicit, None, None)
        .expect("explicit zero must price");
    assert_eq!(settled.microusd, 100);
    assert!(!settled.estimated, "explicit zeros settle exactly");

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn omitted_split_with_equal_rates_is_exact() {
    let dir = test_dir("omitted-equal");
    let journal = test_journal(&dir, "omitted-equal");
    let secrets = SecretStore::default();
    let gateway = priced_gateway(
        Arc::new(OmittedUsageProvider {
            id: "omitted",
            usage: TokenUsage::default(),
        }),
        &secrets,
        &journal,
    );
    let node = test_node();
    let routes = vec![omitted_pricing(Some(1.0), Some(1.0))];

    let omitted = TokenUsage {
        input: 100,
        cache_creation_input_omitted: true,
        ..Default::default()
    };
    let settled = gateway
        .cost_microusd(&node, &routes, "omitted", "test", &omitted, None, None)
        .expect("equal-rate omission must price");
    assert_eq!(settled.microusd, 100);
    assert!(!settled.estimated, "equal candidates settle exactly");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn omitted_read_prices_residual_at_dearest_rate() {
    let dir = test_dir("omitted-read");
    let journal = test_journal(&dir, "omitted-read");
    let secrets = SecretStore::default();
    let gateway = priced_gateway(
        Arc::new(OmittedUsageProvider {
            id: "omitted",
            usage: TokenUsage::default(),
        }),
        &secrets,
        &journal,
    );
    let node = test_node();
    let routes = vec![omitted_pricing(Some(2.0), Some(1.0))];

    let omitted = TokenUsage {
        input: 100,
        cached_input_omitted: true,
        ..Default::default()
    };
    let settled = gateway
        .cost_microusd(&node, &routes, "omitted", "test", &omitted, None, None)
        .expect("omitted read must price");
    assert!(settled.microusd >= 140, "got {}", settled.microusd);
    assert_eq!(settled.microusd, 200);
    assert!(settled.estimated);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn cheaper_creation_still_covers_masked_ordinary() {
    // Creation below ordinary: the unattributed residual could be ordinary
    // tokens, creation tokens, or any mix, so the true charge ranges below
    // the settlement. The residual settles at the ordinary rate — the
    // conservative maximum — but that single point of the range is still an
    // estimate, never an exact metering.
    let dir = test_dir("omitted-cheap");
    let journal = test_journal(&dir, "omitted-cheap");
    let secrets = SecretStore::default();
    let gateway = priced_gateway(
        Arc::new(OmittedUsageProvider {
            id: "omitted",
            usage: TokenUsage::default(),
        }),
        &secrets,
        &journal,
    );
    let node = test_node();
    let routes = vec![omitted_pricing(Some(1.0), Some(0.5))];

    let omitted = TokenUsage {
        input: 100,
        cache_creation_input_omitted: true,
        ..Default::default()
    };
    let settled = gateway
        .cost_microusd(&node, &routes, "omitted", "test", &omitted, None, None)
        .expect("cheaper omitted creation must price");
    assert_eq!(settled.microusd, 100);
    assert!(
        settled.estimated,
        "cheaper omitted share still spans a cost range below the max-rate settlement"
    );
    // True possible with 40 masked creation tokens is 60*1 + 40*0.5 = 80.
    assert!(settled.microusd >= 80);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn cheaper_read_still_covers_masked_ordinary() {
    // Read-side mirror of the cheaper-creation shape: the read rate sits
    // below ordinary, so the residual settles at the ordinary rate (the
    // maximum possible charge) while the true charge ranges below it.
    let dir = test_dir("omitted-cheap-read");
    let journal = test_journal(&dir, "omitted-cheap-read");
    let secrets = SecretStore::default();
    let gateway = priced_gateway(
        Arc::new(OmittedUsageProvider {
            id: "omitted",
            usage: TokenUsage::default(),
        }),
        &secrets,
        &journal,
    );
    let node = test_node();
    let routes = vec![omitted_pricing(Some(0.5), Some(1.0))];

    let omitted = TokenUsage {
        input: 100,
        cached_input_omitted: true,
        ..Default::default()
    };
    let settled = gateway
        .cost_microusd(&node, &routes, "omitted", "test", &omitted, None, None)
        .expect("cheaper omitted read must price");
    assert_eq!(settled.microusd, 100);
    assert!(
        settled.estimated,
        "cheaper omitted read share still spans a cost range below the max-rate settlement"
    );
    // True possible with 40 masked read tokens is 60*1 + 40*0.5 = 80.
    assert!(settled.microusd >= 80);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn both_omitted_price_residual_at_dearest_candidate() {
    let dir = test_dir("omitted-both");
    let journal = test_journal(&dir, "omitted-both");
    let secrets = SecretStore::default();
    let gateway = priced_gateway(
        Arc::new(OmittedUsageProvider {
            id: "omitted",
            usage: TokenUsage::default(),
        }),
        &secrets,
        &journal,
    );
    let node = test_node();
    let routes = vec![omitted_pricing(Some(0.5), Some(4.0))];

    let omitted = TokenUsage {
        input: 100,
        cached_input_omitted: true,
        cache_creation_input_omitted: true,
        ..Default::default()
    };
    let settled = gateway
        .cost_microusd(&node, &routes, "omitted", "test", &omitted, None, None)
        .expect("doubly omitted input must price");
    assert_eq!(settled.microusd, 400);
    assert!(settled.estimated);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn unconfigured_creation_rate_settles_at_ordinary_and_stays_estimated() {
    // Optional pricing with the creation rate unconfigured: the residual
    // settles at the ordinary rate (100 at 1.0), but the true provider
    // charge could sit above it, so the settlement stays estimated even
    // though the substituted rates agree after the ordinary fallback.
    let dir = test_dir("omitted-missing-creation");
    let journal = test_journal(&dir, "omitted-missing-creation");
    let secrets = SecretStore::default();
    let gateway = priced_gateway(
        Arc::new(OmittedUsageProvider {
            id: "omitted",
            usage: TokenUsage::default(),
        }),
        &secrets,
        &journal,
    );
    let node = test_node();
    let routes = vec![omitted_pricing(Some(1.0), None)];

    let omitted = TokenUsage {
        input: 100,
        cache_creation_input_omitted: true,
        ..Default::default()
    };
    let settled = gateway
        .cost_microusd(&node, &routes, "omitted", "test", &omitted, None, None)
        .expect("missing creation rate must price under optional pricing");
    assert_eq!(settled.microusd, 100);
    assert!(
        settled.estimated,
        "unconfigured creation candidate must stay estimated even at the ordinary rate"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn unconfigured_read_rate_settles_at_ordinary_and_stays_estimated() {
    // Read-side mirror: a missing read rate falls back to the ordinary
    // rate for the amount but stays estimated.
    let dir = test_dir("omitted-missing-read");
    let journal = test_journal(&dir, "omitted-missing-read");
    let secrets = SecretStore::default();
    let gateway = priced_gateway(
        Arc::new(OmittedUsageProvider {
            id: "omitted",
            usage: TokenUsage::default(),
        }),
        &secrets,
        &journal,
    );
    let node = test_node();
    let routes = vec![omitted_pricing(None, Some(1.0))];

    let omitted = TokenUsage {
        input: 100,
        cached_input_omitted: true,
        ..Default::default()
    };
    let settled = gateway
        .cost_microusd(&node, &routes, "omitted", "test", &omitted, None, None)
        .expect("missing read rate must price under optional pricing");
    assert_eq!(settled.microusd, 100);
    assert!(
        settled.estimated,
        "unconfigured read candidate must stay estimated even at the ordinary rate"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn doubly_unconfigured_share_settles_at_zero_and_stays_estimated() {
    // Both candidates missing: the residual settles at zero, which cannot
    // be exact because neither candidate price is known.
    let dir = test_dir("omitted-both-missing");
    let journal = test_journal(&dir, "omitted-both-missing");
    let secrets = SecretStore::default();
    let gateway = priced_gateway(
        Arc::new(OmittedUsageProvider {
            id: "omitted",
            usage: TokenUsage::default(),
        }),
        &secrets,
        &journal,
    );
    let node = test_node();
    let routes = vec![ModelRef {
        provider: "omitted".into(),
        model: "test".into(),
        input_cost_per_million_usd: None,
        output_cost_per_million_usd: Some(1.0),
        cache_read_input_cost_per_million_usd: None,
        cache_creation_input_cost_per_million_usd: None,
        web_search_call_cost_usd: None,
        cost_tiers: Vec::new(),
    }];

    let omitted = TokenUsage {
        input: 100,
        cache_creation_input_omitted: true,
        ..Default::default()
    };
    let settled = gateway
        .cost_microusd(&node, &routes, "omitted", "test", &omitted, None, None)
        .expect("doubly missing rates must price under optional pricing");
    assert_eq!(settled.microusd, 0);
    assert!(
        settled.estimated,
        "doubly unconfigured candidates must stay estimated"
    );

    let omitted_read = TokenUsage {
        input: 100,
        cached_input_omitted: true,
        ..Default::default()
    };
    let settled = gateway
        .cost_microusd(&node, &routes, "omitted", "test", &omitted_read, None, None)
        .expect("doubly missing read rates must price under optional pricing");
    assert_eq!(settled.microusd, 0);
    assert!(
        settled.estimated,
        "doubly unconfigured read candidates must stay estimated"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn explicit_zero_rates_stay_exact() {
    // Configured zeros agree at the ordinary rate, so the omission is
    // exact. This distinguishes a configured zero from a missing rate,
    // which settles at the same zero amount but stays estimated.
    let dir = test_dir("omitted-explicit-zero");
    let journal = test_journal(&dir, "omitted-explicit-zero");
    let secrets = SecretStore::default();
    let gateway = priced_gateway(
        Arc::new(OmittedUsageProvider {
            id: "omitted",
            usage: TokenUsage::default(),
        }),
        &secrets,
        &journal,
    );
    let node = test_node();
    let routes = vec![ModelRef {
        provider: "omitted".into(),
        model: "test".into(),
        input_cost_per_million_usd: Some(0.0),
        output_cost_per_million_usd: Some(1.0),
        cache_read_input_cost_per_million_usd: Some(0.0),
        cache_creation_input_cost_per_million_usd: Some(0.0),
        web_search_call_cost_usd: None,
        cost_tiers: Vec::new(),
    }];

    let omitted = TokenUsage {
        input: 100,
        cache_creation_input_omitted: true,
        ..Default::default()
    };
    let settled = gateway
        .cost_microusd(&node, &routes, "omitted", "test", &omitted, None, None)
        .expect("explicit zero rates must price");
    assert_eq!(settled.microusd, 0);
    assert!(
        !settled.estimated,
        "explicitly configured zero candidates stay exact"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn omitted_split_journals_conservative_estimate_and_folds_it() {
    let dir = test_dir("omitted-e2e");
    let journal = test_journal(&dir, "omitted-e2e");
    let secrets = SecretStore::default();
    let gateway = priced_gateway(
        Arc::new(OmittedUsageProvider {
            id: "omitted",
            usage: TokenUsage {
                input: 100,
                cache_creation_input_omitted: true,
                ..Default::default()
            },
        }),
        &secrets,
        &journal,
    );
    let mut request = test_request();
    request.provider = "omitted".into();
    let routes = vec![omitted_pricing(Some(1.0), Some(2.0))];
    gateway
        .complete(&test_node(), request, &routes, |_| json!({}))
        .await
        .expect("omitted split must complete");

    let calls: Vec<serde_json::Value> = persisted_text(&dir)
        .lines()
        .map(|line| serde_json::from_str(line).expect("journal line should be valid JSON"))
        .filter(|event: &serde_json::Value| event["t"] == "llm_call")
        .collect();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["cost_microusd"], 200);
    assert_eq!(calls[0]["cost_estimated"], true);
    assert_eq!(calls[0]["tokens"]["cache_creation_input_omitted"], true);
    assert_eq!(calls[0]["tokens"]["input"], 100);

    // The budget folds the conservative figure, never below the possible
    // charge; token totals follow the reported counters unchanged.
    let budget = journal.state().budget;
    assert_eq!(budget.cost_microusd, 200);
    assert!(budget.cost_microusd >= 140);
    assert_eq!(budget.tokens_input, 100);
    assert_eq!(budget.tokens_cached_input, 0);
    assert_eq!(budget.tokens_cache_creation_input, 0);
    assert_eq!(budget.llm_calls, 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn explicit_zero_split_journals_exact_without_flag() {
    let dir = test_dir("omitted-exact-e2e");
    let journal = test_journal(&dir, "omitted-exact-e2e");
    let secrets = SecretStore::default();
    let gateway = priced_gateway(
        Arc::new(OmittedUsageProvider {
            id: "omitted",
            usage: TokenUsage {
                input: 100,
                ..Default::default()
            },
        }),
        &secrets,
        &journal,
    );
    let mut request = test_request();
    request.provider = "omitted".into();
    let routes = vec![omitted_pricing(Some(1.0), Some(2.0))];
    gateway
        .complete(&test_node(), request, &routes, |_| json!({}))
        .await
        .expect("explicit zero must complete");

    let calls: Vec<serde_json::Value> = persisted_text(&dir)
        .lines()
        .map(|line| serde_json::from_str(line).expect("journal line should be valid JSON"))
        .filter(|event: &serde_json::Value| event["t"] == "llm_call")
        .collect();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["cost_microusd"], 100);
    assert!(
        calls[0].get("cost_estimated").is_none(),
        "exact settlements carry no estimate marker"
    );
    assert_eq!(journal.state().budget.cost_microusd, 100);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn failed_attempt_with_omitted_split_settles_conservatively() {
    let dir = test_dir("omitted-failed");
    let journal = test_journal(&dir, "omitted-failed");
    let secrets = SecretStore::default();
    let provider = Arc::new(OmittedFailedStreamProvider {
        usage: TokenUsage {
            input: 100,
            cache_creation_input_omitted: true,
            ..Default::default()
        },
        calls: AtomicUsize::new(0),
    });
    let gateway = priced_gateway(provider.clone(), &secrets, &journal);
    let mut request = test_request();
    request.provider = "omitted-fail".into();
    request.stream = true;
    gateway
        .complete(&test_node(), request, &failed_pricing(), |_| json!({}))
        .await
        .expect_err("failed stream must surface the route error");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);

    let failures: Vec<serde_json::Value> = persisted_text(&dir)
        .lines()
        .map(|line| serde_json::from_str(line).expect("journal line should be valid JSON"))
        .filter(|event: &serde_json::Value| event["t"] == "llm_route_failed")
        .collect();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0]["tokens"]["input"], 100);
    assert_eq!(failures[0]["tokens"]["cache_creation_input_omitted"], true);
    assert_eq!(failures[0]["cost_microusd"], 200);
    assert_eq!(failures[0]["cost_estimated"], true);

    // The failed charge settles into the run budget exactly once, at the
    // conservative figure.
    let budget = journal.state().budget;
    assert_eq!(budget.cost_microusd, 200);
    assert_eq!(budget.tokens_input, 100);
    assert_eq!(budget.llm_calls, 1);
    let _ = std::fs::remove_dir_all(dir);
}
