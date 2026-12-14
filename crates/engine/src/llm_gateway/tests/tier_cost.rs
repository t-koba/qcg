use super::*;

/// A provider that reports the usage a tier test needs.
struct TierProvider {
    usage: TokenUsage,
}

#[async_trait]
impl LlmProvider for TierProvider {
    fn id(&self) -> &str {
        "tier"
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

/// A route whose base row prices at 2/3 and whose tier prices at 5/6
/// from one million prompt input tokens on.
fn tier_pricing() -> ModelRef {
    ModelRef {
        provider: "tier".into(),
        model: "test".into(),
        input_cost_per_million_usd: Some(2.0),
        cache_creation_input_cost_per_million_usd: None,
        cache_read_input_cost_per_million_usd: None,
        output_cost_per_million_usd: Some(3.0),
        web_search_call_cost_usd: None,
        cost_tiers: vec![policy::CostTier {
            threshold_tokens: 1_000_000,
            input_cost_per_million_usd: Some(5.0),
            cache_read_input_cost_per_million_usd: Some(0.5),
            cache_creation_input_cost_per_million_usd: Some(4.0),
            output_cost_per_million_usd: Some(6.0),
        }],
    }
}

/// A route whose base row names its cache rates and whose tier names
/// only input and output rates.
fn tier_pricing_without_cache_rates() -> ModelRef {
    ModelRef {
        provider: "tier".into(),
        model: "test".into(),
        input_cost_per_million_usd: Some(2.0),
        cache_creation_input_cost_per_million_usd: Some(2.5),
        cache_read_input_cost_per_million_usd: Some(0.25),
        output_cost_per_million_usd: Some(3.0),
        web_search_call_cost_usd: None,
        cost_tiers: vec![policy::CostTier {
            threshold_tokens: 1_000_000,
            input_cost_per_million_usd: Some(5.0),
            cache_read_input_cost_per_million_usd: None,
            cache_creation_input_cost_per_million_usd: None,
            output_cost_per_million_usd: Some(6.0),
        }],
    }
}

fn usage(input: u64, cached_input: u64, cache_creation_input: u64) -> TokenUsage {
    TokenUsage {
        input,
        output: 10,
        reasoning: 0,
        cached_input,
        cache_creation_input,
        ..Default::default()
    }
}

/// The cost a gateway records for one call at `usage`.
async fn metered_cost(usage: TokenUsage, pricing: ModelRef) -> u64 {
    let dir = test_dir("tier-cost");
    let journal = test_journal(&dir, &format!("tier-{}", uuid::Uuid::now_v7()));
    let secrets = SecretStore::default();
    let gateway = LlmGateway::new(
        Arc::new(TierProvider { usage }),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: None,
            require_pricing: true,
        },
        vec![],
    );
    let mut request = test_request();
    request.provider = "tier".into();
    gateway
        .complete(&test_node(), request, &[pricing], |_| json!({}))
        .await
        .expect("the call must succeed");
    let cost = journal.state().budget.cost_microusd;
    let _ = std::fs::remove_dir_all(dir);
    cost
}

#[tokio::test]
async fn a_request_below_the_threshold_is_priced_at_the_base_row() {
    // 999,999 prompt input tokens stay below the tier's threshold.
    let cost = metered_cost(usage(999_999, 0, 0), tier_pricing()).await;
    assert_eq!(cost, 999_999 * 2 + 10 * 3);
}

#[tokio::test]
async fn a_request_that_reaches_the_threshold_is_priced_at_the_tier_row() {
    let cost = metered_cost(usage(1_000_000, 0, 0), tier_pricing()).await;
    assert_eq!(cost, 1_000_000 * 5 + 10 * 6);
}

#[tokio::test]
async fn the_tier_is_chosen_by_the_whole_prompt_input_counted_once() {
    // The cache read and creation subsets are part of the prompt input:
    // 400,000 + 400,000 + 200,000 reaches the threshold exactly, and no
    // token is priced twice.
    let cost = metered_cost(usage(1_000_000, 400_000, 200_000), tier_pricing()).await;
    assert_eq!(cost, 400_000 * 5 + 400_000 * 5 / 10 + 200_000 * 4 + 10 * 6);
}

#[tokio::test]
async fn a_tier_keeps_the_base_row_cache_rates_at_the_threshold() {
    // 800,000 ordinary + 100,000 cached + 100,000 created reaches the
    // one-million threshold exactly, so the tier prices the request.
    let cost = metered_cost(
        usage(1_000_000, 100_000, 100_000),
        tier_pricing_without_cache_rates(),
    )
    .await;
    // The tier's input and output rates price the request; the cache
    // tokens keep the base row's cache rates, because the tier's own
    // ordinary input rate is not a cache price.
    assert_eq!(cost, 800_000 * 5 + 100_000 / 4 + 100_000 * 5 / 2 + 10 * 6);
}

#[tokio::test]
async fn a_request_below_the_threshold_keeps_the_base_row_cache_rates() {
    // One token short of the threshold: the base row prices the request.
    let cost = metered_cost(
        usage(999_999, 100_000, 100_000),
        tier_pricing_without_cache_rates(),
    )
    .await;
    assert_eq!(cost, 799_999 * 2 + 100_000 / 4 + 100_000 * 5 / 2 + 10 * 3);
}

#[tokio::test]
async fn the_reservation_uses_the_dearest_rate_any_tier_names() {
    let dir = test_dir("tier-reservation");
    let journal = test_journal(&dir, &format!("tier-{}", uuid::Uuid::now_v7()));
    let secrets = SecretStore::default();
    let gateway = LlmGateway::new(
        Arc::new(TierProvider {
            usage: usage(1_000_000, 0, 0),
        }),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: Some(0),
            require_pricing: true,
        },
        vec![],
    );
    let mut request = test_request();
    request.provider = "tier".into();
    let input_est = (serde_json::to_vec(&request).unwrap().len() as u64).div_ceil(4);
    // The estimate cannot prove which tier the request reaches, so it
    // reserves at the dearest rate the tiers name: 5 per input token and
    // 6 per output token.
    let expected =
        (input_est as f64 * 5.0 + u64::from(request.max_tokens) as f64 * 6.0).ceil() as u64;
    let result = gateway
        .complete(&test_node(), request, &[tier_pricing()], |_| json!({}))
        .await;
    assert!(matches!(
        result,
        Err(StepError::BudgetExceeded {
            resource: "cost_microusd",
            used,
            limit: 0,
        }) if used == expected
    ));
    assert_eq!(journal.state().budget.llm_calls, 0);
    let _ = std::fs::remove_dir_all(dir);
}

/// A provider that counts dispatches so admission tests can prove the
/// provider was (or was not) reached.
struct CountingTierProvider {
    calls: std::sync::atomic::AtomicUsize,
    usage: TokenUsage,
}

#[async_trait]
impl LlmProvider for CountingTierProvider {
    fn id(&self) -> &str {
        "tier"
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    async fn complete(&self, _: ChatRequest) -> Result<ChatResponse, LlmError> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(ChatResponse {
            content: vec![ChatContent::Text("ok".into())],
            usage: self.usage.clone(),
            stop: StopReason::EndTurn,
            provider_state: None,
            web_search: None,
        })
    }
}

fn tier_call_count(provider: &CountingTierProvider) -> usize {
    provider.calls.load(std::sync::atomic::Ordering::SeqCst)
}

/// The auditor route: ordinary input is priced, the base row names no
/// output rate, and a positive-threshold tier names one. The manifest
/// allows the gap (a catalog price may fill it), but under required
/// pricing a below-threshold request would settle without an output
/// rate — after dispatch. Cache rows are complete so only the ordinary
/// output gap is under test.
fn tier_without_base_output_pricing() -> ModelRef {
    ModelRef {
        provider: "tier".into(),
        model: "test".into(),
        input_cost_per_million_usd: Some(2.0),
        cache_creation_input_cost_per_million_usd: Some(2.5),
        cache_read_input_cost_per_million_usd: Some(0.25),
        output_cost_per_million_usd: None,
        web_search_call_cost_usd: None,
        cost_tiers: vec![policy::CostTier {
            threshold_tokens: 1_000_000,
            input_cost_per_million_usd: Some(5.0),
            cache_read_input_cost_per_million_usd: None,
            cache_creation_input_cost_per_million_usd: None,
            output_cost_per_million_usd: Some(6.0),
        }],
    }
}

fn journal_has_llm_call(dir: &camino::Utf8Path) -> bool {
    std::fs::read_to_string(dir.join("journal.jsonl"))
        .unwrap()
        .lines()
        .any(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["t"] == "llm_call")
}

#[tokio::test]
async fn missing_base_output_is_refused_before_dispatch() {
    let dir = test_dir("tier-missing-output");
    let journal = test_journal(&dir, &format!("tier-{}", uuid::Uuid::now_v7()));
    let secrets = SecretStore::default();
    let provider = Arc::new(CountingTierProvider {
        calls: Default::default(),
        usage: usage(100, 0, 0),
    });
    let gateway = LlmGateway::new(
        provider.clone(),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: Some(10_000_000),
            require_pricing: true,
        },
        vec![],
    );
    let mut request = test_request();
    request.provider = "tier".into();
    let error = gateway
        .complete(
            &test_node(),
            request,
            &[tier_without_base_output_pricing()],
            |_| json!({}),
        )
        .await
        .expect_err("a row without output pricing must not dispatch");
    assert!(
        error.to_string().contains("lacks pricing"),
        "unexpected error: {error}"
    );
    assert_eq!(tier_call_count(&provider), 0);
    assert_eq!(journal.state().budget.llm_calls, 0);
    assert!(!journal_has_llm_call(&dir));
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn explicit_zero_output_counts_as_configured() {
    let dir = test_dir("tier-zero-output");
    let journal = test_journal(&dir, &format!("tier-{}", uuid::Uuid::now_v7()));
    let secrets = SecretStore::default();
    let provider = Arc::new(CountingTierProvider {
        calls: Default::default(),
        usage: usage(100, 0, 0),
    });
    let gateway = LlmGateway::new(
        provider.clone(),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: Some(10_000_000),
            require_pricing: true,
        },
        vec![],
    );
    let mut route = tier_without_base_output_pricing();
    route.output_cost_per_million_usd = Some(0.0);
    let mut request = test_request();
    request.provider = "tier".into();
    gateway
        .complete(&test_node(), request, &[route], |_| json!({}))
        .await
        .expect("an explicit zero output rate is configured");
    assert_eq!(tier_call_count(&provider), 1);
    // Below the threshold the base row prices the request: 100 input
    // tokens at 2 plus 10 output tokens at the preserved zero.
    assert_eq!(journal.state().budget.cost_microusd, 200);
    assert!(journal_has_llm_call(&dir));
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn complete_tiered_pricing_still_admits_and_settles() {
    let dir = test_dir("tier-complete-admission");
    let journal = test_journal(&dir, &format!("tier-{}", uuid::Uuid::now_v7()));
    let secrets = SecretStore::default();
    let provider = Arc::new(CountingTierProvider {
        calls: Default::default(),
        usage: usage(100, 0, 0),
    });
    let gateway = LlmGateway::new(
        provider.clone(),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: Some(10_000_000),
            require_pricing: true,
        },
        vec![],
    );
    let mut request = test_request();
    request.provider = "tier".into();
    gateway
        .complete(&test_node(), request, &[tier_pricing()], |_| json!({}))
        .await
        .expect("complete base and tier rows must admit");
    assert_eq!(tier_call_count(&provider), 1);
    // Below the threshold the base row prices the request at 2/3.
    assert_eq!(journal.state().budget.cost_microusd, 100 * 2 + 10 * 3);
    assert!(journal_has_llm_call(&dir));
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn optional_pricing_without_output_still_dispatches_when_uncapped() {
    let dir = test_dir("tier-optional-missing-output");
    let journal = test_journal(&dir, &format!("tier-{}", uuid::Uuid::now_v7()));
    let secrets = SecretStore::default();
    let provider = Arc::new(CountingTierProvider {
        calls: Default::default(),
        usage: usage(100, 0, 0),
    });
    let gateway = LlmGateway::new(
        provider.clone(),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: None,
            require_pricing: false,
        },
        vec![],
    );
    let mut request = test_request();
    request.provider = "tier".into();
    gateway
        .complete(
            &test_node(),
            request,
            &[tier_without_base_output_pricing()],
            |_| json!({}),
        )
        .await
        .expect("uncapped optional pricing keeps the tier-maximum admission");
    assert_eq!(tier_call_count(&provider), 1);
    assert_eq!(journal.state().budget.llm_calls, 1);
    let _ = std::fs::remove_dir_all(dir);
}

/// A cost cap restores the fail-closed guarantee even when pricing is
/// optional: the reservation prices at the tier maximum, so a below-
/// threshold request would settle without a base output rate after
/// dispatch. Refuse before dispatch instead.
#[tokio::test]
async fn capped_optional_pricing_without_output_is_refused_before_dispatch() {
    let dir = test_dir("tier-capped-optional-missing-output");
    let journal = test_journal(&dir, &format!("tier-{}", uuid::Uuid::now_v7()));
    let secrets = SecretStore::default();
    let provider = Arc::new(CountingTierProvider {
        calls: Default::default(),
        usage: usage(100, 0, 0),
    });
    let gateway = LlmGateway::new(
        provider.clone(),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: Some(10_000_000),
            require_pricing: false,
        },
        vec![],
    );
    let mut request = test_request();
    request.provider = "tier".into();
    let error = gateway
        .complete(
            &test_node(),
            request,
            &[tier_without_base_output_pricing()],
            |_| json!({}),
        )
        .await
        .expect_err("a capped row without output pricing must not dispatch");
    assert!(
        error.to_string().contains("lacks pricing"),
        "unexpected error: {error}"
    );
    assert_eq!(tier_call_count(&provider), 0);
    assert_eq!(journal.state().budget.llm_calls, 0);
    assert!(!journal_has_llm_call(&dir));
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn capped_optional_pricing_with_complete_rows_still_dispatches() {
    let dir = test_dir("tier-capped-optional-complete");
    let journal = test_journal(&dir, &format!("tier-{}", uuid::Uuid::now_v7()));
    let secrets = SecretStore::default();
    let provider = Arc::new(CountingTierProvider {
        calls: Default::default(),
        usage: usage(100, 0, 0),
    });
    let gateway = LlmGateway::new(
        provider.clone(),
        &secrets,
        &journal,
        CancellationToken::new(),
        LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: Some(10_000_000),
            require_pricing: false,
        },
        vec![],
    );
    let mut request = test_request();
    request.provider = "tier".into();
    gateway
        .complete(&test_node(), request, &[tier_pricing()], |_| json!({}))
        .await
        .expect("complete base and tier rows must admit under a cap");
    assert_eq!(tier_call_count(&provider), 1);
    // Below the threshold the base row prices the request at 2/3.
    assert_eq!(journal.state().budget.cost_microusd, 100 * 2 + 10 * 3);
    assert!(journal_has_llm_call(&dir));
    let _ = std::fs::remove_dir_all(dir);
}
