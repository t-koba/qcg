use super::*;
use crate::provider::ProvidersFile;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener as AsyncTcpListener;
use tokio::sync::oneshot;

const MODELS_DEV_FIXTURE: &str = r#"
{
  "openai": {
    "models": {
      "gpt-5.2": {
        "name": "GPT-5.2",
        "reasoning": true,
        "reasoning_options": [
          { "type": "effort", "values": ["none", "low", "xhigh"] }
        ],
        "tool_call": true,
        "structured_output": true,
        "temperature": true,
        "attachment": true,
        "modalities": { "input": ["text", "image"], "output": ["text"] },
        "limit": { "context": 400000, "output": 128000 },
        "cost": { "input": 1.75, "output": 14, "cache_read": 0.175, "cache_write": 2.5 },
        "status": "deprecated"
      },
      "plain": { "tool_call": false, "cost": { "input": 1.0, "output": 2.0 } }
    }
  }
}
"#;

#[tokio::test]
async fn anthropic_new_version_clamps_catalog_sampling_capabilities() {
    let file = ProvidersFile::parse(
        r#"
[[provider]]
id = "anthropic-new"
api = "anthropic_messages"
base_url = "https://example.test/v1"
api_version = "2026-10-21"
sampling_removed_api_version = "2026-10-21"

[[provider.models]]
id = "declared"
"#,
    )
    .expect("registry must parse");
    let service = CatalogService::new(file.provider, None).expect("catalog service");
    let mut external = map_models_dev(
        r#"{
              "anthropic-new": {
                "models": {
                  "declared": { "temperature": true },
                  "external-only": { "temperature": true }
                }
              }
            }"#,
    )
    .expect("external catalog");
    for model in external
        .providers
        .get_mut("anthropic-new")
        .expect("external provider")
        .values_mut()
    {
        model
            .capabilities
            .as_mut()
            .expect("mapped capabilities")
            .top_p = true;
    }
    {
        let mut snapshot = service
            .snapshot
            .write()
            .unwrap_or_else(|error| error.into_inner());
        snapshot.external = Arc::new(external);
    }
    service.rebuild_models();
    for id in ["declared", "external-only"] {
        let capabilities = service
            .model_capabilities("anthropic-new", id)
            .expect("effective capabilities");
        assert!(!capabilities.temperature, "{id}");
        assert!(!capabilities.top_p, "{id}");
        let spec = service.model_spec("anthropic-new", id).expect("model spec");
        let capabilities = spec.capabilities.expect("merged capabilities");
        assert!(!capabilities.temperature, "{id}");
        assert!(!capabilities.top_p, "{id}");
    }
    let view = service.view(false).await;
    let provider = view
        .providers
        .iter()
        .find(|provider| provider.id == "anthropic-new")
        .expect("provider view");
    for id in ["declared", "external-only"] {
        let model = provider
            .models
            .iter()
            .find(|model| model.id == id)
            .expect("model view");
        assert!(!model.capabilities.temperature, "{id}");
        assert!(!model.capabilities.top_p, "{id}");
    }
}

#[test]
fn configured_sampling_removal_version_clamps_catalog_metadata() {
    let file = ProvidersFile::parse(
        r#"
[[provider]]
id = "anthropic-cutoff"
api = "anthropic_messages"
base_url = "https://example.test/v1"
api_version = "2025-06-01"
sampling_removed_api_version = "2025-01-01"
"#,
    )
    .expect("registry must parse");
    let service = CatalogService::new(file.provider, None).expect("catalog service");
    let external = map_models_dev(
        r#"{"anthropic-cutoff":{"models":{"external":{"temperature":true,"top_p":true}}}}"#,
    )
    .expect("external catalog");
    {
        let mut snapshot = service
            .snapshot
            .write()
            .unwrap_or_else(|error| error.into_inner());
        snapshot.external = Arc::new(external);
    }
    service.rebuild_models();
    let capabilities = service
        .model_capabilities("anthropic-cutoff", "external")
        .expect("effective capabilities");
    assert!(!capabilities.temperature);
    assert!(!capabilities.top_p);
}

#[test]
fn anthropic_row_without_cutoff_keeps_catalog_sampling_capabilities() {
    let file = ProvidersFile::parse(
        r#"
[[provider]]
id = "anthropic-free"
api = "anthropic_messages"
base_url = "https://example.test/v1"
api_version = "2026-10-21"
"#,
    )
    .expect("registry must parse");
    let service = CatalogService::new(file.provider, None).expect("catalog service");
    let mut external =
        map_models_dev(r#"{"anthropic-free":{"models":{"external":{"temperature":true}}}}"#)
            .expect("external catalog");
    for model in external
        .providers
        .get_mut("anthropic-free")
        .expect("external provider")
        .values_mut()
    {
        model
            .capabilities
            .as_mut()
            .expect("mapped capabilities")
            .top_p = true;
    }
    {
        let mut snapshot = service
            .snapshot
            .write()
            .unwrap_or_else(|error| error.into_inner());
        snapshot.external = Arc::new(external);
    }
    service.rebuild_models();
    let capabilities = service
        .model_capabilities("anthropic-free", "external")
        .expect("effective capabilities");
    assert!(capabilities.temperature);
    assert!(capabilities.top_p);
    let spec = service
        .model_spec("anthropic-free", "external")
        .expect("model spec");
    let capabilities = spec.capabilities.expect("merged capabilities");
    assert!(capabilities.temperature);
    assert!(capabilities.top_p);
}

#[test]
fn models_dev_maps_reasoning_effort_capabilities_and_pricing() {
    let catalog = map_models_dev(MODELS_DEV_FIXTURE).expect("fixture must map");
    let models = catalog.providers.get("openai").expect("provider entry");
    let gpt = models.get("gpt-5.2").expect("model entry");
    assert_eq!(gpt.label.as_deref(), Some("GPT-5.2"));
    assert_eq!(
        gpt.reasoning_effort,
        Some(vec![
            ReasoningEffort::None,
            ReasoningEffort::Low,
            ReasoningEffort::Xhigh
        ])
    );
    let capabilities = gpt.capabilities.as_ref().expect("capabilities");
    assert!(capabilities.tool_use);
    assert!(capabilities.json_schema);
    assert!(capabilities.temperature);
    assert!(capabilities.image_input);
    assert!(capabilities.file_input);
    assert_eq!(gpt.input_cost_per_million_usd, Some(1.75));
    assert_eq!(gpt.cache_read_input_cost_per_million_usd, Some(0.175));
    assert_eq!(gpt.cache_creation_input_cost_per_million_usd, Some(2.5));
    assert_eq!(gpt.output_cost_per_million_usd, Some(14.0));
    assert_eq!(gpt.context_tokens, Some(400_000));
    assert_eq!(gpt.max_output_tokens, Some(128_000));
    assert_eq!(gpt.enabled, Some(false), "deprecated models stay hidden");

    let plain = models.get("plain").expect("plain model");
    assert!(!plain.capabilities.as_ref().expect("caps").tool_use);
    assert_eq!(plain.reasoning_effort, Some(Vec::new()));
    assert_eq!(plain.input_cost_per_million_usd, Some(1.0));
    assert_eq!(plain.cache_read_input_cost_per_million_usd, None);
    assert_eq!(plain.cache_creation_input_cost_per_million_usd, None);
    assert_eq!(plain.output_cost_per_million_usd, Some(2.0));
    assert_eq!(plain.context_tokens, None);
    assert_eq!(plain.max_output_tokens, None);
}

#[test]
fn models_dev_cache_rates_yield_to_explicit_override() {
    let catalog = map_models_dev(MODELS_DEV_FIXTURE).expect("fixture must map");
    let base = catalog.providers["openai"]["gpt-5.2"].clone();
    let pricing = base.pricing().expect("mapped pricing");
    assert_eq!(pricing.cache_read_input_cost_per_million_usd, Some(0.175));
    assert_eq!(pricing.cache_creation_input_cost_per_million_usd, Some(2.5));
    let over = ModelSpec {
        id: base.id.clone(),
        label: None,
        capabilities: None,
        reasoning_effort: None,
        input_cost_per_million_usd: None,
        cache_creation_input_cost_per_million_usd: Some(3.0),
        cache_read_input_cost_per_million_usd: Some(0.0),
        output_cost_per_million_usd: None,
        cost_tiers: Vec::new(),
        prompt_cache_retention: None,
        prompt_cache_ttl_write_multiplier: None,
        prompt_cache_explicit_mode: None,
        context_tokens: None,
        max_output_tokens: None,
        enabled: None,
    };
    let merged = merge_model(&base, &over);
    assert_eq!(merged.cache_read_input_cost_per_million_usd, Some(0.0));
    assert_eq!(merged.cache_creation_input_cost_per_million_usd, Some(3.0));
    assert_eq!(merged.input_cost_per_million_usd, Some(1.75));
    assert_eq!(merged.output_cost_per_million_usd, Some(14.0));
}

const MODELS_DEV_TIER_FIXTURE: &str = r#"
{
  "openai": {
    "models": {
      "tiered": {
        "cost": {
          "input": 1.0,
          "output": 2.0,
          "cache_read": 0.1,
          "cache_write": 1.25,
          "tiers": [
            {
              "tier": { "type": "context", "size": 272000 },
              "input": 2.0,
              "output": 4.0,
              "cache_read": 0.2,
              "cache_write": 2.5
            }
          ]
        }
      },
      "short-band": {
        "cost": {
          "input": 3.0,
          "output": 6.0,
          "tiers": [
            {
              "tier": { "type": "context", "size": 128000 },
              "input": 6.0,
              "output": 12.0
            }
          ]
        }
      },
      "unordered": {
        "cost": {
          "input": 1.0,
          "output": 2.0,
          "tiers": [
            { "tier": { "type": "context", "size": 400000 }, "input": 4.0 },
            { "tier": { "type": "context", "size": 200000 }, "input": 2.0 }
          ]
        }
      },
      "other-band": {
        "cost": {
          "input": 1.0,
          "output": 2.0,
          "tiers": [ { "tier": { "type": "batch", "size": 1000 }, "input": 0.5 } ]
        }
      },
      "unreadable": {
        "cost": {
          "input": 1.0,
          "output": 2.0,
          "tiers": [ { "tier": { "type": "context" }, "input": 2.0 } ]
        }
      }
    }
  }
}
"#;

#[test]
fn models_dev_tiers_are_read_from_the_published_band() {
    let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
    let tiered = &catalog.providers["openai"]["tiered"];
    assert_eq!(tiered.cost_tiers.len(), 1);
    // The published size is the size the band starts above, so qcg's
    // inclusive-from threshold is one token past it.
    assert_eq!(tiered.cost_tiers[0].threshold_tokens, 272_001);
    assert_eq!(tiered.cost_tiers[0].input_cost_per_million_usd, Some(2.0));
    assert_eq!(tiered.cost_tiers[0].output_cost_per_million_usd, Some(4.0));
    // The tier keeps the cache rates the source published for it.
    assert_eq!(
        tiered.cost_tiers[0].cache_read_input_cost_per_million_usd,
        Some(0.2)
    );
    assert_eq!(
        tiered.cost_tiers[0].cache_creation_input_cost_per_million_usd,
        Some(2.5)
    );
    // The band size is the model's own: another model publishes
    // another size.
    let short = &catalog.providers["openai"]["short-band"];
    assert_eq!(short.cost_tiers[0].threshold_tokens, 128_001);
    assert_eq!(short.cost_tiers[0].input_cost_per_million_usd, Some(6.0));
}

#[test]
fn a_request_of_the_published_size_stays_in_the_shorter_band() {
    let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
    let tiered = &catalog.providers["openai"]["tiered"];
    let base = policy::CostRates {
        input: tiered.input_cost_per_million_usd,
        cache_read: tiered.cache_read_input_cost_per_million_usd,
        cache_creation: tiered.cache_creation_input_cost_per_million_usd,
        output: tiered.output_cost_per_million_usd,
    };
    let at_size = base.resolve(policy::select_cost_tier(&tiered.cost_tiers, 272_000));
    assert_eq!(
        at_size.input,
        Some(1.0),
        "a request of exactly the published size is priced by the base row"
    );
    let above = base.resolve(policy::select_cost_tier(&tiered.cost_tiers, 272_001));
    assert_eq!(above.input, Some(2.0));
    assert_eq!(above.cache_read, Some(0.2));
}

#[test]
fn tiers_published_out_of_order_are_sorted_before_they_are_validated() {
    let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
    let unordered = &catalog.providers["openai"]["unordered"];
    let thresholds = unordered
        .cost_tiers
        .iter()
        .map(|tier| tier.threshold_tokens)
        .collect::<Vec<_>>();
    assert_eq!(thresholds, vec![200_001, 400_001]);
}

#[test]
fn a_row_that_is_not_a_context_band_prices_no_request() {
    let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
    let other = &catalog.providers["openai"]["other-band"];
    assert!(other.cost_tiers.is_empty());
    // The model's flat rates stay in place.
    assert_eq!(other.input_cost_per_million_usd, Some(1.0));
    assert_eq!(other.output_cost_per_million_usd, Some(2.0));
    // A model the source gives no context band for is reported, so
    // tier pricing being off is never silent.
    let warnings = &catalog.model_errors["openai"]["other-band"];
    assert!(
        warnings
            .iter()
            .any(|warning| warning.contains("model `other-band`")),
        "the warning stays keyed to its model: {warnings:?}"
    );
}

#[test]
fn an_unreadable_tier_keeps_the_flat_rates_and_is_reported() {
    let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
    let unreadable = &catalog.providers["openai"]["unreadable"];
    assert!(unreadable.cost_tiers.is_empty());
    assert_eq!(unreadable.input_cost_per_million_usd, Some(1.0));
    assert_eq!(unreadable.output_cost_per_million_usd, Some(2.0));
    let warnings = &catalog.model_errors["openai"]["unreadable"];
    assert!(
        warnings
            .iter()
            .any(|warning| warning.contains("model `unreadable`")),
        "the warning stays keyed to its model: {warnings:?}"
    );
    assert!(!catalog.model_errors["openai"].contains_key("tiered"));
    // A provider whose schedule qcg could read carries no warning.
    assert!(!catalog.model_errors.contains_key("anthropic"));
}

#[test]
fn catalog_tiers_show_effective_rates_at_inclusive_thresholds() {
    let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).unwrap();
    let mut model = catalog.providers["openai"]["short-band"].clone();
    model.cost_tiers[0].cache_read_input_cost_per_million_usd = Some(0.0);
    let view = model_view(&model, "external", &Default::default());
    assert_eq!(view.input_cost_per_million_usd, Some(3.0));
    assert_eq!(view.cache_creation_input_cost_per_million_usd, None);
    let tier = &view.cost_tiers[0];
    assert_eq!(tier.threshold_tokens, 128_001);
    assert_eq!(tier.input_cost_per_million_usd, Some(6.0));
    assert_eq!(tier.cache_read_input_cost_per_million_usd, Some(0.0));
    // Missing tier cache price falls back to base input, NOT tier input.
    assert_eq!(tier.cache_creation_input_cost_per_million_usd, Some(3.0));
    assert_eq!(tier.output_cost_per_million_usd, Some(12.0));
    let below = model.rates().resolve(policy::select_cost_tier(
        &model.cost_tiers,
        tier.threshold_tokens - 1,
    ));
    let at = model.rates().resolve(policy::select_cost_tier(
        &model.cost_tiers,
        tier.threshold_tokens,
    ));
    assert_eq!(below.input, view.input_cost_per_million_usd);
    assert_eq!(at.input, tier.input_cost_per_million_usd);
    assert_eq!(at.cache_read, tier.cache_read_input_cost_per_million_usd);
    assert_eq!(
        at.cache_creation,
        tier.cache_creation_input_cost_per_million_usd
    );
    assert_eq!(at.output, tier.output_cost_per_million_usd);

    model.input_cost_per_million_usd = None;
    model.output_cost_per_million_usd = None;
    model.cost_tiers[0].output_cost_per_million_usd = None;
    let json = serde_json::to_value(model_view(&model, "external", &Default::default())).unwrap();
    assert!(json["cost_tiers"][0]["cache_creation_input_cost_per_million_usd"].is_null());
    assert!(json["cost_tiers"][0]["output_cost_per_million_usd"].is_null());
    assert_eq!(
        json["cost_tiers"][0]["cache_read_input_cost_per_million_usd"],
        0.0
    );
    model.cost_tiers.clear();
    assert!(
        model_view(&model, "external", &Default::default())
            .cost_tiers
            .is_empty()
    );
}

#[test]
fn a_registry_pinned_rate_prices_every_inherited_tier() {
    let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
    let external = catalog.providers["openai"]["tiered"].clone();
    let registry = ModelSpec {
        id: external.id.clone(),
        label: None,
        capabilities: None,
        reasoning_effort: None,
        input_cost_per_million_usd: Some(0.5),
        cache_creation_input_cost_per_million_usd: None,
        cache_read_input_cost_per_million_usd: None,
        output_cost_per_million_usd: None,
        cost_tiers: Vec::new(),
        prompt_cache_retention: None,
        prompt_cache_ttl_write_multiplier: None,
        prompt_cache_explicit_mode: None,
        context_tokens: None,
        max_output_tokens: None,
        enabled: None,
    };
    let merged = merge_model(&external, &registry);
    assert_eq!(merged.input_cost_per_million_usd, Some(0.5));
    assert_eq!(merged.cost_tiers.len(), 1);
    // The pinned rate prices the tier, exactly as a contract pin does.
    assert_eq!(merged.cost_tiers[0].input_cost_per_million_usd, Some(0.5));
    // The tier contributes the categories the pin leaves open.
    assert_eq!(
        merged.cost_tiers[0].cache_read_input_cost_per_million_usd,
        Some(0.2)
    );
    assert_eq!(
        merged.cost_tiers[0].cache_creation_input_cost_per_million_usd,
        Some(2.5)
    );
    assert_eq!(merged.cost_tiers[0].output_cost_per_million_usd, Some(4.0));
    assert_eq!(merged.cost_tiers[0].threshold_tokens, 272_001);
    let view = model_view(&merged, "explicit + external", &Default::default());
    assert_eq!(view.input_cost_per_million_usd, Some(0.5));
    let tier = &view.cost_tiers[0];
    assert_eq!(tier.threshold_tokens, 272_001);
    assert_eq!(tier.input_cost_per_million_usd, Some(0.5));
    assert_eq!(tier.cache_read_input_cost_per_million_usd, Some(0.2));
    assert_eq!(tier.cache_creation_input_cost_per_million_usd, Some(2.5));
    assert_eq!(tier.output_cost_per_million_usd, Some(4.0));
}

#[test]
fn a_registry_tier_list_replaces_the_external_one() {
    let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
    let external = catalog.providers["openai"]["tiered"].clone();
    let registry = ModelSpec {
        id: external.id.clone(),
        label: None,
        capabilities: None,
        reasoning_effort: None,
        input_cost_per_million_usd: None,
        cache_creation_input_cost_per_million_usd: None,
        cache_read_input_cost_per_million_usd: None,
        output_cost_per_million_usd: None,
        cost_tiers: vec![policy::CostTier {
            threshold_tokens: 100_000,
            input_cost_per_million_usd: Some(3.0),
            cache_read_input_cost_per_million_usd: None,
            cache_creation_input_cost_per_million_usd: None,
            output_cost_per_million_usd: None,
        }],
        prompt_cache_retention: None,
        prompt_cache_ttl_write_multiplier: None,
        prompt_cache_explicit_mode: None,
        context_tokens: None,
        max_output_tokens: None,
        enabled: None,
    };
    let merged = merge_model(&external, &registry);
    assert_eq!(merged.cost_tiers.len(), 1);
    assert_eq!(merged.cost_tiers[0].threshold_tokens, 100_000);
    assert_eq!(merged.cost_tiers[0].input_cost_per_million_usd, Some(3.0));
    let view = model_view(&merged, "explicit + external", &Default::default());
    assert_eq!(view.input_cost_per_million_usd, Some(1.0));
    assert_eq!(view.cost_tiers.len(), 1);
    let tier = &view.cost_tiers[0];
    assert_eq!(tier.threshold_tokens, 100_000);
    assert_eq!(tier.input_cost_per_million_usd, Some(3.0));
    assert_eq!(tier.cache_read_input_cost_per_million_usd, Some(0.1));
    assert_eq!(tier.cache_creation_input_cost_per_million_usd, Some(1.25));
    assert_eq!(tier.output_cost_per_million_usd, Some(2.0));
}

#[tokio::test]
async fn a_dropped_tier_schedule_is_a_model_warning_not_provider_error() {
    use crate::provider::ProvidersFile;
    let file = ProvidersFile::parse(
        r#"
[[provider]]
id = "openai"
api = "chat_completions"
base_url = "https://example.test/v1"
[[provider.models]]
id = "unreadable"
[[provider.models.cost_tiers]]
threshold_tokens = 100_000
input_cost_per_million_usd = 3.0
"#,
    )
    .expect("registry must parse");
    let service = CatalogService::new(file.provider, None).expect("catalog service");
    {
        let mut snapshot = service
            .snapshot
            .write()
            .unwrap_or_else(|error| error.into_inner());
        snapshot.external = Arc::new(map_models_dev(MODELS_DEV_TIER_FIXTURE).unwrap());
    }
    let view = service.view(false).await;
    let provider = view
        .providers
        .iter()
        .find(|provider| provider.id == "openai")
        .expect("provider view");
    assert!(
        provider.error.is_none(),
        "model advisory is not a provider failure"
    );
    let model = provider
        .models
        .iter()
        .find(|model| model.id == "unreadable")
        .expect("the affected model remains visible");
    assert_eq!(
        model.warning.as_deref(),
        Some(
            "model `unreadable`: its context tier schedule could not be used (a tier qcg cannot read)"
        )
    );
    assert_eq!(model.source, "explicit + external");
    assert_eq!(model.input_cost_per_million_usd, Some(1.0));
    assert_eq!(model.cost_tiers.len(), 1);
    let tier = &model.cost_tiers[0];
    assert_eq!(tier.threshold_tokens, 100_000);
    assert_eq!(tier.input_cost_per_million_usd, Some(3.0));
    assert_eq!(tier.output_cost_per_million_usd, Some(2.0));
}

#[tokio::test]
async fn provider_discovery_failure_remains_in_provider_error() {
    use crate::provider::ProvidersFile;
    let file = ProvidersFile::parse(
        r#"
[[provider]]
id = "openai"
api = "chat_completions"
base_url = "http://127.0.0.1:1/v1"
models_discovery = "openai"
"#,
    )
    .expect("registry must parse");
    let service = CatalogService::new(file.provider, None).expect("catalog service");
    let provider = service
        .view(false)
        .await
        .providers
        .into_iter()
        .find(|provider| provider.id == "openai")
        .expect("provider view");
    assert_eq!(
        provider.error.as_deref(),
        Some("model discovery failed"),
        "the discovery failure remains visible without its internal detail"
    );
}

#[tokio::test]
async fn discovery_failure_hides_credential_file_path() {
    use crate::provider::ProvidersFile;
    let dir = temp_catalog_dir("discovery-credential-path");
    let credential_path = dir.join("private-credential-path-sentinel");
    let env_name = format!("QCG_TEST_CATALOG_CREDENTIAL_FILE_{}", std::process::id());
    // SAFETY: this test uses a process-unique environment name.
    unsafe {
        std::env::set_var(&env_name, &credential_path);
    }
    let file = ProvidersFile::parse(&format!(
        r#"
[[provider]]
id = "openai"
api = "chat_completions"
base_url = "https://example.test/v1"
api_key_file_env = "{env_name}"
models_discovery = "openai"
"#
    ))
    .expect("registry must parse");
    let service = CatalogService::new(file.provider, None).expect("catalog service");
    let view = service.view(false).await;
    let provider = view
        .providers
        .into_iter()
        .find(|provider| provider.id == "openai")
        .expect("provider view");
    assert_eq!(provider.error.as_deref(), Some("model discovery failed"));
    let output = serde_json::to_string(&provider).expect("provider serializes");
    assert!(
        !output.contains("private-credential-path-sentinel") && !output.contains("No such file"),
        "discovery error leaked a credential path or OS detail: {output}"
    );
    // SAFETY: restore only the unique test variable.
    unsafe {
        std::env::remove_var(&env_name);
    }
    std::fs::remove_dir_all(dir).expect("test directory cleans");
}

#[tokio::test]
async fn discovery_transport_errors_hide_base_url_paths() {
    use crate::provider::ProvidersFile;
    let file = ProvidersFile::parse(
        r#"
[[provider]]
id = "local"
api = "chat_completions"
base_url = "http://127.0.0.1:0/sentinel-private-path"
models_discovery = "openai"
"#,
    )
    .expect("registry must parse");
    let service = CatalogService::new(file.provider, None).expect("catalog service");
    let provider = service
        .view(false)
        .await
        .providers
        .into_iter()
        .find(|provider| provider.id == "local")
        .expect("provider view");
    let error = provider.error.expect("transport failure remains visible");
    assert_eq!(error, "model discovery failed");
    assert!(
        !error.contains("sentinel-private-path"),
        "the configured URL path must not be exposed: {error}"
    );
}

#[test]
fn explicit_models_override_external_metadata_field_by_field() {
    let external = ModelSpec {
        id: "gpt-5".into(),
        label: Some("External label".into()),
        capabilities: None,
        reasoning_effort: Some(vec![ReasoningEffort::Low, ReasoningEffort::High]),
        input_cost_per_million_usd: Some(1.0),
        cache_creation_input_cost_per_million_usd: None,
        cache_read_input_cost_per_million_usd: None,
        output_cost_per_million_usd: Some(2.0),
        cost_tiers: Vec::new(),
        prompt_cache_retention: None,
        prompt_cache_ttl_write_multiplier: None,
        prompt_cache_explicit_mode: None,
        context_tokens: Some(1000),
        max_output_tokens: Some(500),
        enabled: None,
    };
    let explicit = ModelSpec {
        id: "gpt-5".into(),
        label: Some("Explicit label".into()),
        capabilities: None,
        reasoning_effort: Some(vec![ReasoningEffort::Minimal]),
        input_cost_per_million_usd: None,
        cache_creation_input_cost_per_million_usd: None,
        cache_read_input_cost_per_million_usd: None,
        output_cost_per_million_usd: None,
        cost_tiers: Vec::new(),
        prompt_cache_retention: None,
        prompt_cache_ttl_write_multiplier: None,
        prompt_cache_explicit_mode: None,
        context_tokens: None,
        max_output_tokens: None,
        enabled: Some(false),
    };
    let merged = merge_model(&external, &explicit);
    assert_eq!(merged.label.as_deref(), Some("Explicit label"));
    assert_eq!(
        merged.reasoning_effort,
        Some(vec![ReasoningEffort::Minimal]),
        "explicit effort list wins"
    );
    assert_eq!(merged.input_cost_per_million_usd, Some(1.0));
    assert_eq!(merged.context_tokens, Some(1000));
    assert_eq!(merged.enabled, Some(false));
}

#[test]
fn catalog_pricing_overrides_preserve_explicit_field_precedence() {
    let base: ModelSpec = serde_json::from_value(serde_json::json!({
        "id":"m", "input_cost_per_million_usd":2.0,
        "output_cost_per_million_usd":3.0,
        "cache_read_input_cost_per_million_usd":0.0,
        "cache_creation_input_cost_per_million_usd":4.0
    }))
    .unwrap();
    let mut over: ModelSpec = serde_json::from_value(serde_json::json!({
        "id":"m", "input_cost_per_million_usd":10.0,
        "output_cost_per_million_usd":20.0
    }))
    .unwrap();
    let merged = merge_model(&base, &over);
    assert_eq!(merged.input_cost_per_million_usd, Some(10.0));
    assert_eq!(merged.output_cost_per_million_usd, Some(20.0));
    assert_eq!(merged.cache_read_input_cost_per_million_usd, Some(0.0));
    assert_eq!(merged.cache_creation_input_cost_per_million_usd, Some(4.0));
    // Explicit fields override independently; unspecified rates retain the
    // external schedule so a partial override remains useful.
    over.output_cost_per_million_usd = None;
    let merged = merge_model(&base, &over);
    assert_eq!(merged.input_cost_per_million_usd, Some(10.0));
    assert_eq!(merged.output_cost_per_million_usd, Some(3.0));
    assert_eq!(merged.cache_read_input_cost_per_million_usd, Some(0.0));
    assert_eq!(merged.cache_creation_input_cost_per_million_usd, Some(4.0));
    over.input_cost_per_million_usd = None;
    over.cache_read_input_cost_per_million_usd = Some(0.5);
    let merged = merge_model(&base, &over);
    assert_eq!(merged.input_cost_per_million_usd, Some(2.0));
    assert_eq!(merged.output_cost_per_million_usd, Some(3.0));
    assert_eq!(merged.cache_read_input_cost_per_million_usd, Some(0.5));
    assert_eq!(merged.cache_creation_input_cost_per_million_usd, Some(4.0));
}

#[test]
fn cached_external_catalog_refines_capabilities_and_pricing() {
    let dir = std::env::temp_dir().join(format!(
        "catalog-cache-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or_default()
    ));
    std::fs::create_dir_all(&dir).expect("cache dir");
    let cache = dir.join("catalog.json");
    // Fingerprint for a sourceless config (F09-02): sha256 of [0x00].
    // The cache is only trusted when it names the current sources.
    std::fs::write(
        &cache,
        format!(
            r#"{{
  "fetched_at": "{}",
  "fingerprint": "6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d",
  "providers": {{
    "openai": {{
      "gpt-from-cache": {{
        "id": "gpt-from-cache",
        "reasoning_effort": ["low", "high"],
        "input_cost_per_million_usd": 3.0,
        "cache_read_input_cost_per_million_usd": 0.0,
        "cache_creation_input_cost_per_million_usd": 4.0,
        "output_cost_per_million_usd": 12.0
      }}
    }}
  }}
}}"#,
            chrono::Utc::now().to_rfc3339()
        ),
    )
    .expect("cache write");
    let file = ProvidersFile::parse(&format!(
        r#"
[catalog]
cache = {:?}

[[provider]]
id = "openai"
api = "chat_completions"
base_url = "https://example.test/v1"
chat_token_limit_field = "max_completion_tokens"
capabilities = {{ tool_use = true, reasoning_effort = ["low"] }}
"#,
        cache.to_string_lossy()
    ))
    .expect("registry must parse");
    let service = CatalogService::new(file.provider, file.catalog).expect("catalog service");
    let capabilities = service
        .model_capabilities("openai", "gpt-from-cache")
        .expect("capabilities");
    assert!(capabilities.tool_use);
    assert_eq!(
        capabilities.reasoning_effort,
        vec![ReasoningEffort::Low, ReasoningEffort::High]
    );
    let pricing = service
        .model_pricing("openai", "gpt-from-cache")
        .expect("pricing");
    assert_eq!(pricing.input_cost_per_million_usd, Some(3.0));
    assert_eq!(pricing.cache_read_input_cost_per_million_usd, Some(0.0));
    assert_eq!(pricing.cache_creation_input_cost_per_million_usd, Some(4.0));
    assert_eq!(pricing.output_cost_per_million_usd, Some(12.0));

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn openai_discovery_lists_models_over_loopback() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    let address = listener.local_addr().expect("address");
    let handle = std::thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let mut request = [0_u8; 8192];
        let _ = stream.read(&mut request);
        let body = r#"{"data":[{"id":"alpha"},{"id":"beta"},{"id":"alpha"}]}"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = stream.write_all(response.as_bytes());
    });
    let file = ProvidersFile::parse(&format!(
        r#"
[[provider]]
id = "local"
api = "chat_completions"
base_url = "http://{address}/v1"
models_discovery = "openai"
"#
    ))
    .expect("registry must parse");
    let service = CatalogService::new(file.provider, None).expect("catalog service");
    let spec = service.provider("local").expect("provider");
    let models = service.discover(spec).await.expect("discovery");
    assert_eq!(models, vec!["alpha".to_string(), "beta".to_string()]);
    let _ = handle.join();
}

#[tokio::test]
async fn discovery_normal_rotation_and_limits_share_one_path() {
    if env_process::isolated() {
        return;
    }
    // F03-03: normal listings, credential rotation, and the body limit
    // all flow through the same credentialed discovery path.
    use std::io::{Read, Write};
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    let address = listener.local_addr().expect("address");
    let handle = std::thread::spawn(move || {
        // Four requests: key-1 listing, rotated key-2 listing, an
        // over-limit body, and a reflection attack with key-2.
        let bodies = [
            r#"{"data":[{"id":"alpha"}]}"#.to_string(),
            r#"{"data":[{"id":"alpha"}]}"#.to_string(),
            "x".repeat(2 * 1024 * 1024 + 1),
            r#"{"data":[{"id":"TEST-E2E-ROTATED-KEY-2"}]}"#.to_string(),
        ];
        for body in bodies {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") && head.len() < 65536 {
                let mut byte = [0u8; 1];
                match stream.read(&mut byte) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => head.push(byte[0]),
                }
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    let file = ProvidersFile::parse(&format!(
        r#"
[[provider]]
id = "local"
api = "chat_completions"
base_url = "http://{address}/v1"
api_key_env = "TEST_DISCOVER_E2E_KEY"
models_discovery = "openai"
"#
    ))
    .expect("registry must parse");
    let service = CatalogService::new(file.provider, None).expect("catalog service");
    let spec = service.provider("local").expect("provider");
    // SAFETY: unique env name used only by this test.
    unsafe {
        std::env::set_var("TEST_DISCOVER_E2E_KEY", "TEST-E2E-KEY-1");
    }
    let models = service.discover(spec).await.expect("listing should pass");
    assert_eq!(models, vec!["alpha".to_string()]);
    // Rotation uses the same path with the new credential.
    unsafe {
        std::env::set_var("TEST_DISCOVER_E2E_KEY", "TEST-E2E-ROTATED-KEY-2");
    }
    let models = service.discover(spec).await.expect("rotated listing");
    assert_eq!(models, vec!["alpha".to_string()]);
    // Over-limit bodies fail closed on the same path.
    let error = service
        .discover(spec)
        .await
        .expect_err("over-limit body must fail");
    assert!(error.contains("exceeded"), "{error}");
    assert!(
        !error.contains("TEST-E2E-ROTATED-KEY-2"),
        "limits must not echo the credential: {error}"
    );
    // A reflection of the current credential is rejected (F03-01/02).
    let error = service
        .discover(spec)
        .await
        .expect_err("reflection must fail");
    assert!(error.contains("credential screening"), "{error}");
    assert!(
        !error.contains("TEST-E2E-ROTATED-KEY-2"),
        "rejections must not echo the credential: {error}"
    );
    unsafe {
        std::env::remove_var("TEST_DISCOVER_E2E_KEY");
    }
    let _ = handle.join();
}

#[test]
fn discovery_reflection_screening_rejects_credential_echo() {
    // F03-01/F03-02: data id, models name, and JSON-escaped reflections
    // are rejected before publication, without echoing the secret.
    let secret = "TEST-TEST-SECRET-abc123xyz".to_string();
    let raw = format!(r#"{{"data":[{{"id":"{secret}"}}]}}"#).into_bytes();
    let decoded: Value = serde_json::from_slice(&raw).expect("fixture JSON");
    let reason = credential_reflection(&raw, &decoded, std::slice::from_ref(&secret))
        .expect("direct echo must be rejected");
    assert!(reason.contains("credential"), "{reason}");

    let raw_models = format!(r#"{{"models":[{{"name":"prefix-{secret}-suffix"}}]}}"#).into_bytes();
    let decoded_models: Value = serde_json::from_slice(&raw_models).expect("fixture JSON");
    assert!(
        credential_reflection(&raw_models, &decoded_models, std::slice::from_ref(&secret))
            .is_some(),
        "models[].name reflection must be rejected"
    );

    // Normal ids pass, and rotation (different credential) passes.
    let benign = br#"{"data":[{"id":"gpt-5"},{"name":"o3"}]}"#;
    let benign_decoded: Value = serde_json::from_slice(benign).expect("fixture JSON");
    assert!(
        credential_reflection(benign, &benign_decoded, &[secret]).is_none(),
        "benign listing must pass"
    );
    assert!(
        credential_reflection(benign, &benign_decoded, &["rotated-key-999".to_string()]).is_none(),
        "rotated credential must use the same path"
    );
}

#[test]
fn short_escaped_credentials_match_only_exact_json_values() {
    let credential = ["secret".to_string()];
    let fragment = br#"{"value":"prefix s\u0065cret suffix"}"#;
    let decoded: Value = serde_json::from_slice(fragment).expect("fixture JSON");
    assert!(credential_reflection(fragment, &decoded, &credential).is_none());

    let exact = br#"{"value":"\u0073ecret"}"#;
    let decoded: Value = serde_json::from_slice(exact).expect("fixture JSON");
    assert!(credential_reflection(exact, &decoded, &credential).is_some());
}

#[test]
fn catalog_staleness_uses_subsecond_ttl_precision() {
    let now = chrono::DateTime::parse_from_rfc3339("2025-01-02T00:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let exact = (now - chrono::Duration::seconds(60)).to_rfc3339();
    assert!(
        !snapshot_stale_at(Some(&exact), 60, now),
        "the exact TTL boundary is not older than the configured interval"
    );

    let just_older =
        (now - chrono::Duration::seconds(60) - chrono::Duration::nanoseconds(1)).to_rfc3339();
    assert!(
        snapshot_stale_at(Some(&just_older), 60, now),
        "a refresh check just beyond the TTL must be stale, even within the same second"
    );

    let future = (now + chrono::Duration::seconds(1)).to_rfc3339();
    assert!(
        snapshot_stale_at(Some(&future), 60, now),
        "future timestamps remain stale"
    );
    assert!(
        !snapshot_stale_at(Some(&just_older), u64::MAX, now),
        "unrepresentably large TTLs must not overflow or become stale"
    );
}

#[test]
fn staleness_recomputes_from_time_not_a_stored_flag() {
    // F09-01: staleness derives from fetched_at + now on every read.
    assert!(snapshot_stale(None, 3600), "missing fetch is stale");
    let old = (chrono::Utc::now() - chrono::Duration::seconds(7200)).to_rfc3339();
    assert!(
        snapshot_stale(Some(old.as_str()), 3600),
        "TTL-exceeded fetch is stale"
    );
    let fresh = chrono::Utc::now().to_rfc3339();
    assert!(
        !snapshot_stale(Some(fresh.as_str()), 3600),
        "fresh fetch is not stale"
    );
    assert!(
        snapshot_stale(Some("not-a-date"), 3600),
        "unparseable is stale"
    );
}

#[tokio::test]
async fn external_snapshot_is_shared_and_published_on_refresh() {
    // View/read paths share the external catalog via Arc instead of
    // deep-cloning it; only a successful refresh publishes a new Arc.
    let service = CatalogService::new(Vec::new(), None).expect("service should build");
    {
        let mut snapshot = service
            .snapshot
            .write()
            .unwrap_or_else(|error| error.into_inner());
        snapshot.external = Arc::new(
            map_models_dev(r#"{"openai":{"models":{"shared":{"tool_call":true}}}}"#).unwrap(),
        );
    }
    let before = service.read_snapshot().external.clone();
    service.rebuild_models();
    assert!(
        Arc::ptr_eq(&before, &service.read_snapshot().external.clone()),
        "rebuild must share the external snapshot instead of replacing it"
    );
    let _ = service.view(false).await;
    assert!(
        Arc::ptr_eq(&before, &service.read_snapshot().external.clone()),
        "view must share the external snapshot instead of replacing it"
    );

    let dir = temp_catalog_dir("shared-external");
    let source = dir.join("api.json");
    write_models_dev(&source, "gpt-shared");
    let config = file_source_config(&dir.join("cache.json"), &source);
    let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");
    let before = service.read_snapshot().external.clone();
    service.refresh().await.expect("refresh should succeed");
    let published = service.read_snapshot().external.clone();
    assert!(
        !Arc::ptr_eq(&before, &published),
        "a successful refresh must publish a new external snapshot"
    );
    assert!(
        published
            .providers
            .get("openai")
            .is_some_and(|models| models.contains_key("gpt-shared")),
        "the published snapshot must hold the refreshed models"
    );
    // A failed refresh keeps the previous Arc instead of clearing it.
    std::fs::remove_file(&source).expect("source removal should succeed");
    let _ = service
        .refresh()
        .await
        .expect_err("refresh must fail without its source");
    assert!(
        Arc::ptr_eq(&published, &service.read_snapshot().external.clone()),
        "a failed refresh must keep the previous external snapshot"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cache_from_other_sources_is_ignored() {
    // F09-02: a cache fingerprint from different sources is never
    // trusted as verified data for the current pins.
    let config = CatalogConfig {
        cache: None,
        refresh_seconds: 86_400,
        source: vec![CatalogSourceSpec {
            kind: CatalogSourceKind::ModelsDev,
            url: Some("https://example.test/api.json".into()),
            file: None,
            sha256: None,
        }],
    };
    let expected = config_fingerprint(&config);
    let other = CatalogConfig::default();
    assert_ne!(
        config_fingerprint(&other),
        expected,
        "different sources must fingerprint differently"
    );
}

#[tokio::test]
async fn view_matches_runtime_overlay_for_partial_explicit() {
    // F09-04: a partially explicit model shows the same merged
    // capabilities/pricing in the view as runtime resolution uses.
    use crate::provider::ProvidersFile;
    let file = ProvidersFile::parse(
        r#"
[[provider]]
id = "openai"
api = "chat_completions"
base_url = "https://example.test/v1"
chat_token_limit_field = "max_completion_tokens"
capabilities = { tool_use = true }

[[provider.models]]
id = "gpt-5"
label = "Explicit label"
"#,
    )
    .expect("registry must parse");
    let service = CatalogService::new(file.provider, None).expect("catalog service");
    // Inject an external entry for the same model with pricing the
    // explicit declaration leaves unset.
    {
        let mut snapshot = service
            .snapshot
            .write()
            .unwrap_or_else(|error| error.into_inner());
        let mut models = BTreeMap::new();
        models.insert(
            "gpt-5".to_string(),
            crate::provider::ModelSpec {
                id: "gpt-5".into(),
                label: Some("External label".into()),
                capabilities: None,
                reasoning_effort: Some(vec![ReasoningEffort::Low]),
                input_cost_per_million_usd: Some(1.0),
                cache_creation_input_cost_per_million_usd: Some(3.0),
                cache_read_input_cost_per_million_usd: Some(0.0),
                output_cost_per_million_usd: Some(2.0),
                cost_tiers: Vec::new(),
                prompt_cache_retention: None,
                prompt_cache_ttl_write_multiplier: None,
                prompt_cache_explicit_mode: None,
                context_tokens: Some(1000),
                max_output_tokens: Some(500),
                enabled: None,
            },
        );
        let mut providers = BTreeMap::new();
        providers.insert("openai".to_string(), models);
        snapshot.external = Arc::new(ExternalCatalog {
            fetched_at: Some(chrono::Utc::now().to_rfc3339()),
            fingerprint: None,
            providers,
            model_errors: BTreeMap::new(),
        });
    }
    service.rebuild_models();
    let runtime_pricing = service
        .model_pricing("openai", "gpt-5")
        .expect("runtime pricing");
    assert_eq!(runtime_pricing.input_cost_per_million_usd, Some(1.0));
    let view = service.view(false).await;
    let provider = view
        .providers
        .iter()
        .find(|p| p.id == "openai")
        .expect("provider view");
    let model = provider
        .models
        .iter()
        .find(|m| m.id == "gpt-5")
        .expect("model view");
    assert_eq!(
        model.input_cost_per_million_usd, runtime_pricing.input_cost_per_million_usd,
        "view pricing must equal runtime pricing"
    );
    assert_eq!(
        runtime_pricing.cache_read_input_cost_per_million_usd,
        Some(0.0)
    );
    assert_eq!(
        runtime_pricing.cache_creation_input_cost_per_million_usd,
        Some(3.0)
    );
    assert_eq!(
        model.cache_read_input_cost_per_million_usd,
        runtime_pricing.cache_read_input_cost_per_million_usd
    );
    assert_eq!(
        model.cache_creation_input_cost_per_million_usd,
        runtime_pricing.cache_creation_input_cost_per_million_usd
    );
    assert_eq!(model.label.as_deref(), Some("Explicit label"));
}

#[tokio::test]
async fn advisory_cache_survives_an_unavailable_source() {
    let dir = temp_catalog_dir("advisory");
    let cache = dir.join("cache.json");
    let mut config = file_source_config(&cache, &dir.join("unavailable.json"));
    let warning =
        "model `cached`: its context tier schedule could not be used (a tier qcg cannot read)";
    let stored_warning = format!("{warning}, so its flat rates apply");
    let cache_content = serde_json::json!({
        "fetched_at": (chrono::Utc::now() - chrono::Duration::seconds(5)).to_rfc3339(),
        "fingerprint": config_fingerprint(&config),
        "providers": {"openai": {"cached": {
            "id": "cached", "label": "Cached model",
            "input_cost_per_million_usd": 3.0,
            "output_cost_per_million_usd": 12.0,
            "cache_read_input_cost_per_million_usd": 0.0,
            "cache_creation_input_cost_per_million_usd": 4.0
        }}},
        "model_errors": {"openai": {"cached": [stored_warning]}}
    });
    std::fs::write(&cache, serde_json::to_vec(&cache_content).unwrap()).unwrap();
    let file = ProvidersFile::parse(
        r#"
[[provider]]
id = "custom"
catalog_id = "openai"
api = "chat_completions"
base_url = "https://example.test/v1"
"#,
    )
    .unwrap();
    let service = CatalogService::new(file.provider, Some(config.clone())).unwrap();
    assert!(
        service.read_snapshot().sources.is_empty(),
        "cache must load without error"
    );
    assert!(service.is_stale());
    // A failed refresh must retain the old data and its original age.
    let view = service.view(true).await;
    assert!(view.stale);
    assert_eq!(view.sources.len(), 1);
    assert_eq!(
        view.sources[0].error.as_deref(),
        Some("catalog source unavailable or invalid")
    );
    let provider = view.providers.iter().find(|p| p.id == "custom").unwrap();
    assert!(provider.error.is_none());
    let model = provider.models.iter().find(|m| m.id == "cached").unwrap();
    assert_eq!(model.warning.as_deref(), Some(warning));
    assert_eq!(model.label.as_deref(), Some("Cached model"));
    let spec = service.model_spec("custom", "cached").unwrap();
    assert!(spec.cost_tiers.is_empty());
    let pricing = service.model_pricing("custom", "cached").unwrap();
    assert_eq!(pricing.input_cost_per_million_usd, Some(3.0));
    assert_eq!(pricing.output_cost_per_million_usd, Some(12.0));
    assert_eq!(pricing.cache_read_input_cost_per_million_usd, Some(0.0));
    assert_eq!(pricing.cache_creation_input_cost_per_million_usd, Some(4.0));
    assert_eq!(
        model.input_cost_per_million_usd,
        pricing.input_cost_per_million_usd
    );
    assert_eq!(
        model.output_cost_per_million_usd,
        pricing.output_cost_per_million_usd
    );
    let (loaded, error) = load_cached_external(&config);
    assert!(error.is_none());
    let current = serde_json::to_value(&loaded).unwrap();
    assert_eq!(
        current["model_errors"],
        serde_json::json!({"openai": {"cached": [warning]}})
    );
    assert_eq!(
        current["providers"],
        serde_json::json!({"openai": {"cached": spec}})
    );
    let reloaded: ExternalCatalog = serde_json::from_value(current).unwrap();
    assert_eq!(reloaded.model_errors, loaded.model_errors);
    // A stale cache never bypasses verification under different sources.
    config.source[0].sha256 = Some("0".repeat(64));
    let (ignored, error) = load_cached_external(&config);
    assert!(ignored.providers.is_empty());
    assert!(error.unwrap().contains("different sources"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn advisory_cache_shapes_preserve_messages_and_reject_corruption() {
    let first = "model `one`: first advisory";
    let second = "model `two`: second advisory";
    let third = "model `one`: another advisory";
    let obsolete = format!("{first}, so its flat rates apply");
    let similar = "model `one`: unchanged, so its flat rates apply here";
    let errors =
        serde_json::json!({"p": {"one": [obsolete, third, similar], "two": [second]}, "empty": {}});
    let loaded: ExternalCatalog = serde_json::from_value(serde_json::json!({
        "model_errors": errors
    }))
    .unwrap();
    assert_eq!(loaded.model_errors["p"]["one"], [first, third, similar]);
    assert_eq!(loaded.model_errors["p"]["two"], [second]);
    assert!(loaded.model_errors["empty"].is_empty());
    for value in [
        serde_json::json!({}),
        serde_json::json!({"model_errors": {}}),
    ] {
        assert!(
            serde_json::from_value::<ExternalCatalog>(value)
                .unwrap()
                .model_errors
                .is_empty()
        );
    }
    for errors in [
        serde_json::json!({"p": ["unattributed advisory"]}),
        serde_json::json!({"p": [3]}),
        serde_json::json!({"p": {"one": [3]}}),
        serde_json::Value::Null,
    ] {
        assert!(
            serde_json::from_value::<ExternalCatalog>(serde_json::json!({"model_errors": errors}))
                .is_err()
        );
    }
}

#[tokio::test]
async fn discovery_base_url_fallback_keeps_missing_and_nonunicode_distinct() {
    if env_process::isolated() {
        return;
    }
    const NAME: &str = "QCG_TEST_CATALOG_BASE_URL_FALLBACK";
    let file = ProvidersFile::parse(
        r#"
[[provider]]
id = "p"
api = "chat_completions"
base_url = "https://example.test/v1"
"#,
    )
    .unwrap();
    let service = CatalogService::empty();
    let mut spec = file.provider[0].clone();
    spec.base_url_env = Some(NAME.into());
    unsafe {
        std::env::remove_var(NAME);
    }
    // Stop at URL validation, before any network request.
    spec.base_url = Some("not a URL".into());
    assert!(
        service
            .discover_openai(&spec)
            .await
            .unwrap_err()
            .contains("base URL is invalid")
    );
    spec.base_url = None;
    assert!(
        service
            .discover_openai(&spec)
            .await
            .unwrap_err()
            .contains("has no base URL")
    );
    unsafe {
        std::env::set_var(NAME, "not a URL");
    }
    assert!(
        service
            .discover_openai(&spec)
            .await
            .unwrap_err()
            .contains("base URL is invalid")
    );
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        unsafe {
            std::env::set_var(NAME, std::ffi::OsString::from_vec(vec![0xff]));
        }
        // Non-Unicode must not silently fall back to the registry URL.
        spec.base_url = Some("not a URL".into());
        assert!(
            service
                .discover_openai(&spec)
                .await
                .unwrap_err()
                .contains("not valid UTF-8")
        );
    }
    unsafe {
        std::env::remove_var(NAME);
    }
}

#[test]
fn every_optional_model_field_obeys_the_same_overlay_precedence() {
    let base: ModelSpec = serde_json::from_value(serde_json::json!({
        "id": "base", "label": "External", "capabilities": {"tool_use": true},
        "reasoning_effort": ["high"],
        "input_cost_per_million_usd": 1.0, "output_cost_per_million_usd": 2.0,
        "cache_read_input_cost_per_million_usd": 0.1,
        "cache_creation_input_cost_per_million_usd": 3.0,
        "prompt_cache_retention": "retention_24h", "prompt_cache_explicit_mode": true,
        "context_tokens": 1000, "max_output_tokens": 100, "enabled": true
    }))
    .unwrap();
    let replacements = serde_json::json!({
        "label": "Explicit", "capabilities": {"tool_use": false},
        "reasoning_effort": [],
        "input_cost_per_million_usd": 0.0, "output_cost_per_million_usd": 0.0,
        "cache_read_input_cost_per_million_usd": 0.0,
        "cache_creation_input_cost_per_million_usd": 0.0,
        "prompt_cache_retention": "ttl_12h", "prompt_cache_explicit_mode": false,
        "context_tokens": 2000, "max_output_tokens": 200, "enabled": false
    });
    let inherited = serde_json::to_value(merge_model(
        &base,
        &ModelSpec {
            id: "explicit".into(),
            ..Default::default()
        },
    ))
    .unwrap();
    let mut expected = serde_json::to_value(&base).unwrap();
    expected["id"] = "explicit".into();
    assert_eq!(inherited, expected);
    for (field, value) in replacements.as_object().unwrap() {
        let mut over = serde_json::json!({"id": "explicit"});
        over[field] = value.clone();
        let over: ModelSpec = serde_json::from_value(over).unwrap();
        let declared = serde_json::to_value(&over).unwrap();
        let mut expected = expected.clone();
        // Capabilities have their own defaults; compare the full parsed field.
        expected[field] = declared[field].clone();
        assert_eq!(
            serde_json::to_value(merge_model(&base, &over)).unwrap(),
            expected,
            "{field}"
        );
    }
}

fn file_source_config(cache: &std::path::Path, source: &std::path::Path) -> CatalogConfig {
    CatalogConfig {
        cache: Some(cache.to_string_lossy().into_owned()),
        refresh_seconds: 1,
        source: vec![CatalogSourceSpec {
            kind: CatalogSourceKind::ModelsDev,
            url: None,
            file: Some(source.to_string_lossy().into_owned()),
            sha256: None,
        }],
    }
}

fn write_models_dev(path: &std::path::Path, model: &str) {
    std::fs::write(
        path,
        format!(r#"{{"openai": {{"models": {{"{model}": {{"tool_call": true}}}}}}}}"#),
    )
    .expect("fixture should write");
}

#[tokio::test]
async fn cache_cannot_replace_its_local_file_source() {
    let dir = temp_catalog_dir("cache-source-collision");
    let source = dir.join("api.json");
    write_models_dev(&source, "gpt-source");
    let original = std::fs::read(&source).expect("source should read");
    let config = file_source_config(&source, &source);
    let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");

    let error = service
        .refresh()
        .await
        .expect_err("cache must not replace its source");
    assert!(error.contains("must not replace"), "{error}");
    assert_eq!(
        std::fs::read(&source).expect("source should remain"),
        original
    );
    assert!(
        service.is_stale(),
        "a rejected cache write must not publish fresh data"
    );
    assert!(
        service
            .view(false)
            .await
            .sources
            .iter()
            .any(|status| status.kind == "cache" && status.error.is_some())
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn cache_cannot_replace_file_source_through_symlinked_parent() {
    use std::os::unix::fs::symlink;

    let dir = temp_catalog_dir("cache-source-alias");
    let real = dir.join("real");
    std::fs::create_dir(&real).expect("source directory should create");
    let source = real.join("api.json");
    write_models_dev(&source, "gpt-source");
    let original = std::fs::read(&source).expect("source should read");
    let alias = dir.join("alias");
    symlink(&real, &alias).expect("directory symlink should create");
    let config = file_source_config(&alias.join("api.json"), &source);
    let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");

    let error = service
        .refresh()
        .await
        .expect_err("aliased cache must not replace its source");
    assert!(error.contains("must not replace"), "{error}");
    assert_eq!(
        std::fs::read(&source).expect("source should remain"),
        original
    );
    let _ = std::fs::remove_dir_all(&dir);
}

async fn read_request_headers(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
    let mut headers = Vec::new();
    let mut chunk = [0_u8; 512];
    while !headers.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = stream.read(&mut chunk).await.expect("request should read");
        assert_ne!(read, 0, "request closed before its headers completed");
        headers.extend_from_slice(&chunk[..read]);
    }
    headers
}

#[tokio::test]
async fn oversized_local_catalog_and_cache_fail_with_visible_errors() {
    let dir = temp_catalog_dir("bounded");
    let path = dir.join("catalog.json");
    let file = std::fs::File::create(&path).expect("catalog file");
    file.set_len(MODELS_DEV_BODY_LIMIT_BYTES as u64 + 1)
        .expect("oversized sparse file");
    let config = CatalogConfig {
        cache: Some(path.to_string_lossy().into_owned()),
        source: vec![CatalogSourceSpec {
            kind: CatalogSourceKind::ModelsDev,
            url: None,
            file: Some(path.to_string_lossy().into_owned()),
            sha256: None,
        }],
        ..Default::default()
    };
    let service = CatalogService::new(vec![], Some(config.clone())).expect("catalog service");
    assert_eq!(
        service.refresh().await.unwrap_err(),
        "catalog source unavailable or invalid"
    );
    let (cached, error) = load_cached_external(&config);
    assert!(cached.providers.is_empty());
    assert!(
        error
            .expect("cache error must be visible")
            .contains("exceeds")
    );
    std::fs::remove_dir_all(dir).expect("cleanup");
}

fn temp_catalog_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "catalog-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default()
    ));
    std::fs::create_dir_all(&dir).expect("dir should create");
    dir
}

#[tokio::test]
async fn staleness_returns_after_ttl_and_view_agrees() {
    // F09-01: a successful refresh clears staleness, the TTL expiry
    // brings it back, and the view reports the same value so the
    // resident loop refreshes again.
    let dir = temp_catalog_dir("stale");
    let source = dir.join("api.json");
    write_models_dev(&source, "gpt-stale");
    let config = file_source_config(&dir.join("cache.json"), &source);
    let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");
    assert!(service.is_stale(), "missing fetch starts stale");
    service.refresh().await.expect("refresh should succeed");
    assert!(!service.is_stale(), "fresh fetch is not stale");
    let view = service.view(false).await;
    assert!(!view.stale, "the view must agree while fresh");
    // Age the snapshot past its one-second TTL; the comparison is in
    // whole seconds, so two seconds exercises expiry without sleeping.
    {
        let mut snapshot = service
            .snapshot
            .write()
            .unwrap_or_else(|error| error.into_inner());
        Arc::make_mut(&mut snapshot.external).fetched_at =
            Some((chrono::Utc::now() - chrono::Duration::seconds(2)).to_rfc3339());
    }
    assert!(service.is_stale(), "TTL expiry must restore staleness");
    assert!(
        service.view(false).await.stale,
        "the view must agree once stale"
    );
    service.refresh().await.expect("re-refresh should succeed");
    assert!(!service.is_stale(), "re-refresh clears staleness again");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn local_catalog_paths_and_errors_are_redacted_from_statuses() {
    let dir = temp_catalog_dir("local-status-redaction");
    let source_path = dir.join("private-source-sentinel.json");
    let cache_path = dir.join("private-cache-sentinel.json");
    std::fs::write(&cache_path, b"invalid-cache-secret").expect("cache fixture writes");
    let config = CatalogConfig {
        cache: Some(cache_path.to_string_lossy().into_owned()),
        refresh_seconds: 3600,
        source: vec![CatalogSourceSpec {
            kind: CatalogSourceKind::ModelsDev,
            url: None,
            file: Some(source_path.to_string_lossy().into_owned()),
            sha256: None,
        }],
    };
    let debug = format!("{config:?}");
    assert!(
        !debug.contains("private-source-sentinel") && !debug.contains("private-cache-sentinel"),
        "catalog config Debug leaked a filesystem path: {debug}"
    );
    let service = CatalogService::new(Vec::new(), Some(config)).expect("catalog service");

    let cache_view = service.view(false).await;
    assert_eq!(cache_view.sources[0].kind, "cache");
    assert_eq!(cache_view.sources[0].location, "<catalog cache>");
    assert_eq!(
        cache_view.sources[0].error.as_deref(),
        Some("catalog cache unavailable or invalid")
    );
    let cache_output = serde_json::to_string(&cache_view).expect("cache view serializes");
    assert!(
        !cache_output.contains("private-cache-sentinel")
            && !cache_output.contains("invalid-cache-secret"),
        "cache status leaked its path or contents: {cache_output}"
    );

    let source_view = service.view(true).await;
    assert_eq!(source_view.sources[0].kind, "models_dev");
    assert_eq!(source_view.sources[0].location, "<local file>");
    assert_eq!(
        source_view.sources[0].error.as_deref(),
        Some("catalog source unavailable or invalid")
    );
    let source_output = serde_json::to_string(&source_view).expect("source view serializes");
    assert!(
        !source_output.contains("private-source-sentinel")
            && !source_output.contains("could not be read"),
        "source status leaked its path or dynamic failure details: {source_output}"
    );
    std::fs::remove_dir_all(dir).expect("test directory cleans");
}

#[test]
fn catalog_url_redaction_removes_userinfo_path_query_and_fragment() {
    let value = "https://user:password@catalog.example:8443/private/sentinel.json?api_key=query-secret#fragment";
    assert_eq!(
        redact_catalog_url(value),
        "https://catalog.example:8443/<path-redacted>"
    );
    let source = CatalogSourceSpec {
        kind: CatalogSourceKind::ModelsDev,
        url: Some(value.into()),
        file: None,
        sha256: None,
    };
    let debug = format!("{source:?}");
    assert!(debug.contains("catalog.example:8443/<path-redacted>"));
    assert!(
        ![
            "user",
            "password",
            "private",
            "sentinel",
            "json",
            "api_key",
            "query-secret",
            "fragment"
        ]
        .iter()
        .any(|secret| debug.contains(secret)),
        "source Debug output leaked URL credentials: {debug}"
    );
}

#[test]
fn catalog_url_validation_errors_hide_path_and_query_credentials() {
    let config = CatalogConfig {
        source: vec![CatalogSourceSpec {
            kind: CatalogSourceKind::ModelsDev,
            url: Some("http://catalog.example/private/sentinel.json?api_key=query-secret".into()),
            file: None,
            sha256: None,
        }],
        ..CatalogConfig::default()
    };
    let error = config.validate().expect_err("non-loopback HTTP is refused");
    assert!(
        error.contains("catalog.example/<path-redacted>"),
        "validation should retain the safe origin: {error}"
    );
    assert!(
        !["private", "sentinel", "json", "api_key", "query-secret"]
            .iter()
            .any(|secret| error.contains(secret)),
        "validation leaked URL path or query data: {error}"
    );
}

#[tokio::test]
async fn catalog_url_paths_and_credentials_are_hidden_from_source_status() {
    let dir = temp_catalog_dir("source-url-redaction");
    let listener = AsyncTcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener should bind");
    let address = listener.local_addr().expect("listener address");
    let (request_seen_tx, mut request_seen_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("request should connect");
        let request = read_request_headers(&mut stream).await;
        request_seen_tx
            .send(request)
            .expect("test observes the request");
        stream
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await
                .expect("error response writes");
    });
    let config = CatalogConfig {
        cache: Some(dir.join("catalog.json").to_string_lossy().into_owned()),
        refresh_seconds: 3600,
        source: vec![CatalogSourceSpec {
            kind: CatalogSourceKind::ModelsDev,
            url: Some(format!(
                "http://{address}/path-secret-sentinel/models.json?api_key=query-sentinel&version=1"
            )),
            file: None,
            sha256: None,
        }],
    };
    let service = CatalogService::new(Vec::new(), Some(config)).expect("catalog service");
    assert!(
        service.refresh().await.is_err(),
        "HTTP failure should remain visible"
    );
    let request = match request_seen_rx.try_recv() {
        Ok(request) => request,
        Err(error) => {
            server.abort();
            panic!("local source did not observe request before refresh returned: {error:?}");
        }
    };
    assert!(
        request.starts_with(
            b"GET /path-secret-sentinel/models.json?api_key=query-sentinel&version=1 HTTP/1.1\r\n"
        ),
        "the configured request URL must remain unchanged"
    );
    server.await.expect("local source does not panic");
    let view = service.view(false).await;
    let output = serde_json::to_string(&view).expect("catalog view serializes");
    assert!(output.contains(&address.to_string()));
    assert!(output.contains("<path-redacted>"));
    assert!(
        ![
            "path-secret-sentinel",
            "models.json",
            "query-sentinel",
            "api_key"
        ]
        .iter()
        .any(|secret| output.contains(secret)),
        "source status or error leaked URL path/query data: {output}"
    );
    std::fs::remove_dir_all(&dir).expect("test directory cleans");
}

#[tokio::test]
async fn catalog_transport_errors_hide_url_paths_and_credentials() {
    let dir = temp_catalog_dir("source-url-transport-error");
    let listener = AsyncTcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener should bind");
    let address = listener.local_addr().expect("listener address");
    let (request_seen_tx, mut request_seen_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("request should connect");
        let request = read_request_headers(&mut stream).await;
        request_seen_tx
            .send(request)
            .expect("test observes the request");
        drop(stream);
    });
    let config = CatalogConfig {
        cache: Some(dir.join("catalog.json").to_string_lossy().into_owned()),
        refresh_seconds: 3600,
        source: vec![CatalogSourceSpec {
            kind: CatalogSourceKind::ModelsDev,
            url: Some(format!(
                "http://{address}/path-transport-secret/models.json?token=transport-secret"
            )),
            file: None,
            sha256: None,
        }],
    };
    let service = CatalogService::new(Vec::new(), Some(config)).expect("catalog service");
    let error = service
        .refresh()
        .await
        .expect_err("server close should fail the response");
    let request = match request_seen_rx.try_recv() {
        Ok(request) => request,
        Err(error) => {
            server.abort();
            panic!("local source did not observe request before refresh returned: {error:?}");
        }
    };
    assert!(
        request.starts_with(
            b"GET /path-transport-secret/models.json?token=transport-secret HTTP/1.1\r\n"
        ),
        "the configured request URL must remain unchanged"
    );
    server.await.expect("local source does not panic");
    let view = service.view(false).await;
    let output = serde_json::to_string(&view).expect("catalog view serializes");
    assert!(
        !["path-transport-secret", "transport-secret", "models.json"]
            .iter()
            .any(|secret| error.contains(secret) || output.contains(secret)),
        "transport diagnostic leaked URL path/query data: {error}; {output}"
    );
    assert!(output.contains("<path-redacted>"));
    assert!(output.contains(&address.to_string()));
    std::fs::remove_dir_all(&dir).expect("test directory cleans");
}

#[tokio::test]
async fn refresh_guard_covers_remote_fetch() {
    let dir = temp_catalog_dir("refresh-lock");
    let listener = AsyncTcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener should bind");
    let address = listener.local_addr().expect("listener address");
    let (request_seen_tx, request_seen_rx) = oneshot::channel();
    let (release_response_tx, release_response_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("request should connect");
        read_request_headers(&mut stream).await;
        request_seen_tx
            .send(())
            .expect("test observes in-flight request");
        release_response_rx.await.expect("test releases response");
        let body = r#"{"openai":{"models":{"held":{"tool_call":true}}}}"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        stream
            .write_all(response.as_bytes())
            .await
            .expect("response writes");
    });
    let config = CatalogConfig {
        cache: Some(dir.join("catalog.json").to_string_lossy().into_owned()),
        refresh_seconds: 3600,
        source: vec![CatalogSourceSpec {
            kind: CatalogSourceKind::ModelsDev,
            url: Some(format!("http://{address}/models.json")),
            file: None,
            sha256: None,
        }],
    };
    let service = Arc::new(
        CatalogService::new(Vec::new(), Some(config)).expect("catalog service should build"),
    );
    let refresh_service = Arc::clone(&service);
    let mut refresh = tokio::spawn(async move { refresh_service.refresh().await });
    tokio::select! {
        biased;
        _ = &mut refresh => panic!("refresh completes before its local request is observed"),
        request = tokio::time::timeout(Duration::from_secs(5), request_seen_rx) => {
            request
                .expect("refresh request reaches the local source within five seconds")
                .expect("request sender stays available until the local source sees it");
        }
    }
    let guard_held_during_fetch = service.refresh_lock.try_lock().is_err();
    release_response_tx
        .send(())
        .expect("refresh response releases");
    refresh
        .await
        .expect("refresh does not panic")
        .expect("refresh succeeds");
    server.await.expect("local source does not panic");
    assert!(
        guard_held_during_fetch,
        "refresh serialization must cover remote fetch, not just publication"
    );
    assert!(
        service
            .read_snapshot()
            .external
            .providers
            .get("openai")
            .is_some_and(|models| models.contains_key("held"))
    );
    std::fs::remove_dir_all(&dir).expect("test directory cleans");
}

#[tokio::test]
async fn concurrent_refreshes_converge_on_a_complete_snapshot() {
    // F09-03: concurrent callers serialize across publication, publish
    // complete snapshots, and both report success.
    let dir = temp_catalog_dir("concurrent");
    let source = dir.join("api.json");
    write_models_dev(&source, "gpt-race");
    let config = file_source_config(&dir.join("cache.json"), &source);
    let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");
    let (first, second) = tokio::join!(service.refresh(), service.refresh());
    first.expect("first refresh should succeed");
    second.expect("concurrent refresh should succeed");
    let snapshot = service
        .snapshot
        .read()
        .unwrap_or_else(|error| error.into_inner());
    assert!(
        snapshot
            .external
            .providers
            .get("openai")
            .is_some_and(|models| models.contains_key("gpt-race")),
        "the snapshot must be complete after concurrent refresh"
    );
    assert!(snapshot.external.fetched_at.is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn cache_save_failures_are_reported_not_silent() {
    // F09-03: when the cache cannot persist, refresh fails loudly,
    // records the cache error, and keeps the previous snapshot instead
    // of advertising fresh data it did not store.
    let dir = temp_catalog_dir("save-fail");
    let source = dir.join("api.json");
    write_models_dev(&source, "gpt-lost");
    let blocker = dir.join("blocker");
    std::fs::write(&blocker, b"not a directory").expect("blocker should write");
    let config = file_source_config(&blocker.join("cache.json"), &source);
    let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");
    let error = service
        .refresh()
        .await
        .expect_err("an unwritable cache must fail refresh");
    assert!(error.contains("cache"), "{error}");
    assert!(
        service.is_stale(),
        "the snapshot must stay stale when persistence failed"
    );
    assert!(
        service
            .snapshot
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .sources
            .iter()
            .any(|status| status.kind == "cache" && status.error.is_some()),
        "the cache failure must stay visible per source"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cache_publish_writes_file_and_leaves_no_temp() {
    // F09-03: a successful publish writes the cache file atomically and
    // leaves no owned temp behind.
    let dir = temp_catalog_dir("publish-ok");
    let cache = dir.join("cache.json");
    let config = CatalogConfig {
        cache: Some(cache.to_string_lossy().into_owned()),
        refresh_seconds: 60,
        source: Vec::new(),
    };
    let catalog = ExternalCatalog {
        fetched_at: Some(chrono::Utc::now().to_rfc3339()),
        ..ExternalCatalog::default()
    };
    write_cache(&config, &catalog, sync_temp_file, sync_parent_dir)
        .expect("publish should succeed");
    assert!(cache.is_file(), "the cache file must exist after publish");
    let leftovers: Vec<_> = std::fs::read_dir(&dir)
        .expect("parent must list")
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with(".llm-catalog-")
                && entry.path().extension().is_some_and(|ext| ext == "tmp")
        })
        .collect();
    assert!(leftovers.is_empty(), "no temp must remain: {leftovers:?}");
    let (loaded, error) = load_cached_external(&config);
    assert!(error.is_none(), "published cache must reload");
    assert_eq!(
        loaded.fetched_at, catalog.fetched_at,
        "published data must round-trip"
    );
    assert_eq!(
        loaded.fingerprint.as_deref(),
        Some(config_fingerprint(&config).as_str()),
        "publish must stamp the current fingerprint"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn failed_publish_removes_owned_temp() {
    // F09-03: when the atomic rename fails after the temp is written,
    // the owned temp is removed so no `.llm-catalog-*.tmp` leaks.
    let dir = temp_catalog_dir("publish-fail-cleanup");
    // The cache target is a directory, so the temp writes fine and the
    // rename of a file onto a directory fails deterministically.
    let target = dir.join("target");
    std::fs::create_dir_all(&target).expect("cache target directory");
    let config = CatalogConfig {
        cache: Some(target.to_string_lossy().into_owned()),
        refresh_seconds: 60,
        source: Vec::new(),
    };
    let catalog = ExternalCatalog {
        fetched_at: Some(chrono::Utc::now().to_rfc3339()),
        ..ExternalCatalog::default()
    };
    let error = write_cache(&config, &catalog, sync_temp_file, sync_parent_dir)
        .expect_err("rename must fail");
    assert!(error.contains("cache"), "{error}");
    let leftovers: Vec<_> = std::fs::read_dir(&dir)
        .expect("parent must list")
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with(".llm-catalog-")
                && entry.path().extension().is_some_and(|ext| ext == "tmp")
        })
        .collect();
    assert!(
        leftovers.is_empty(),
        "the owned temp must be removed after publish failure: {leftovers:?}"
    );
    assert!(target.is_dir(), "the cache target directory must remain");
    let _ = std::fs::remove_dir_all(&dir);
}

fn leftover_temps(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(dir)
        .expect("parent must list")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with(".llm-catalog-"))
                && path.extension().is_some_and(|ext| ext == "tmp")
        })
        .collect()
}

#[test]
fn file_sync_failure_stops_before_rename_with_static_write_error() {
    // File `sync_all` failure must stop before the rename: the previous
    // cache stays in place, the error is a static write error without
    // OS details, and the owned temp is removed.
    fn fail_file_sync(_: &std::fs::File) -> std::io::Result<()> {
        Err(std::io::Error::other("injected file sync failure"))
    }
    let dir = temp_catalog_dir("file-sync-fail");
    let cache = dir.join("cache.json");
    let config = CatalogConfig {
        cache: Some(cache.to_string_lossy().into_owned()),
        refresh_seconds: 60,
        source: Vec::new(),
    };
    let mut old_providers = BTreeMap::new();
    old_providers.insert(
        "old-model".to_string(),
        ModelSpec {
            id: "old-model".to_string(),
            ..ModelSpec::default()
        },
    );
    let old = ExternalCatalog {
        fetched_at: Some("2026-01-01T00:00:00Z".to_string()),
        fingerprint: None,
        providers: BTreeMap::from([("openai".to_string(), old_providers)]),
        ..ExternalCatalog::default()
    };
    write_cache(&config, &old, sync_temp_file, sync_parent_dir).expect("old cache must publish");
    let before = std::fs::read(&cache).expect("old cache must read");
    let mut new_providers = BTreeMap::new();
    new_providers.insert(
        "new-model".to_string(),
        ModelSpec {
            id: "new-model".to_string(),
            ..ModelSpec::default()
        },
    );
    let new = ExternalCatalog {
        fetched_at: Some("2026-02-01T00:00:00Z".to_string()),
        fingerprint: None,
        providers: BTreeMap::from([("openai".to_string(), new_providers)]),
        ..ExternalCatalog::default()
    };
    let error = write_cache(&config, &new, fail_file_sync, sync_parent_dir)
        .expect_err("file sync failure must fail");
    assert_eq!(error, "catalog cache could not be written");
    assert!(
        !error.contains("injected"),
        "dynamic sync details must not leak: {error}"
    );
    assert_eq!(
        std::fs::read(&cache).expect("cache must remain"),
        before,
        "the previous cache must stay in place when file sync fails"
    );
    let (loaded, load_error) = load_cached_external(&config);
    assert!(load_error.is_none(), "old cache must still reload");
    assert!(
        loaded.providers["openai"].contains_key("old-model"),
        "old data must be preserved"
    );
    assert!(
        !loaded.providers["openai"].contains_key("new-model"),
        "new data must not be published"
    );
    assert!(
        leftover_temps(&dir).is_empty(),
        "the owned temp must be removed after file sync failure"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn dir_sync_failure_reports_durability_error_and_retains_snapshot() {
    // After the atomic rename the complete new cache is on disk, so a
    // parent-directory open/sync failure must not roll it back and must
    // not claim the previous file remained. The error is a static
    // durability error and `refresh` keeps its previous in-memory
    // snapshot instead of advertising data it could not make durable.
    fn fail_parent_sync(_: &std::path::Path) -> std::io::Result<()> {
        Err(std::io::Error::other("injected parent sync failure"))
    }
    let dir = temp_catalog_dir("dir-sync-fail");
    let source = dir.join("api.json");
    write_models_dev(&source, "gpt-old");
    let cache = dir.join("cache.json");
    let config = file_source_config(&cache, &source);
    let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");
    service
        .refresh()
        .await
        .expect("initial refresh should succeed");
    assert!(
        service
            .read_snapshot()
            .external
            .providers
            .get("openai")
            .is_some_and(|models| models.contains_key("gpt-old")),
        "old snapshot must publish"
    );
    write_models_dev(&source, "gpt-new");
    let error = service
        .refresh_with_sync(sync_temp_file, fail_parent_sync)
        .await
        .expect_err("parent sync failure must fail refresh");
    assert_eq!(error, "catalog cache could not be made durable");
    assert!(
        !error.contains("injected"),
        "dynamic sync details must not leak: {error}"
    );
    {
        let snapshot = service.read_snapshot();
        assert!(
            snapshot
                .external
                .providers
                .get("openai")
                .is_some_and(|models| models.contains_key("gpt-old")),
            "refresh must retain its previous snapshot on durability failure"
        );
        assert!(
            !snapshot
                .external
                .providers
                .get("openai")
                .is_some_and(|models| models.contains_key("gpt-new")),
            "un-durable data must not publish in memory"
        );
        assert!(
            snapshot
                .sources
                .iter()
                .any(|status| status.kind == "cache" && status.error.is_some()),
            "the durability failure must stay visible per source"
        );
    }
    // The rename already published the complete new cache; it is kept on
    // disk (not rolled back) even though the in-memory snapshot stayed old.
    let bytes = std::fs::read(&cache).expect("new cache must remain on disk");
    let stored: ExternalCatalog =
        serde_json::from_slice(&bytes).expect("new cache must be complete JSON");
    assert!(
        stored.providers["openai"].contains_key("gpt-new"),
        "the complete new cache must remain after parent sync failure"
    );
    assert!(
        leftover_temps(&dir).is_empty(),
        "no temp must remain after parent sync failure"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn catalog_source_rejects_loopback_prefix_impersonation() {
    for url in [
        "http://localhost.evil.com/models",
        "http://127.0.0.1.evil.com/models",
    ] {
        let config = CatalogConfig {
            source: vec![CatalogSourceSpec {
                kind: CatalogSourceKind::ModelsDev,
                url: Some(url.into()),
                file: None,
                sha256: None,
            }],
            ..CatalogConfig::default()
        };
        assert!(config.validate().is_err(), "accepted {url}");
    }
    for url in [
        "https://catalog.example.test/models",
        "http://localhost:8080/models",
        "http://127.0.0.1/models",
    ] {
        let config = CatalogConfig {
            source: vec![CatalogSourceSpec {
                kind: CatalogSourceKind::ModelsDev,
                url: Some(url.into()),
                file: None,
                sha256: None,
            }],
            ..CatalogConfig::default()
        };
        config
            .validate()
            .unwrap_or_else(|error| panic!("rejected {url}: {error}"));
    }
}

#[cfg(test)]
mod env_process {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/test-support/environment.rs"
    ));
}
