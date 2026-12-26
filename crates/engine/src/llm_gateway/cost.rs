use crate::StepError;
use contract::{ModelRef, NodeDef};
use llm::{CacheRetention, PromptCacheRetention, TokenUsage};

use super::types::LlmGateway;

/// A settled charge plus whether any billed share lacks exact pricing. When the
/// provider omitted a cache split, the unattributed residual inside
/// `usage.input` could be billed at any candidate rate (the ordinary
/// input rate or the omitted split's own rate), so the residual settles
/// at the dearest configured candidate: never below the possible charge
/// with respect to configured prices, exact when the configured
/// candidates agree. An unconfigured candidate stays estimated and may
/// settle below the provider's actual charge.
#[derive(Debug)]
pub(super) struct SettledCost {
    pub microusd: u64,
    pub estimated: bool,
}

#[derive(Debug)]
pub(super) enum CostError {
    Invalid(StepError),
    Unrepresentable(StepError),
}

impl From<StepError> for CostError {
    fn from(error: StepError) -> Self {
        Self::Invalid(error)
    }
}

impl From<CostError> for StepError {
    fn from(error: CostError) -> Self {
        match error {
            CostError::Invalid(error) | CostError::Unrepresentable(error) => error,
        }
    }
}

fn bounded_microusd(amount: f64, round_up: bool) -> Option<u64> {
    if !amount.is_finite() || amount < 0.0 {
        return None;
    }
    let rounded = if round_up {
        amount.ceil()
    } else {
        amount.round()
    };
    // `u64::MAX as f64` rounds up to 2^64, which is already outside the
    // representable integer range. Reject it rather than saturating a charge.
    (rounded.is_finite() && rounded < u64::MAX as f64).then_some(rounded as u64)
}

pub(super) fn checked_microusd(
    node: &NodeDef,
    amount: f64,
    round_up: bool,
) -> Result<u64, StepError> {
    bounded_microusd(amount, round_up)
        .ok_or_else(|| StepError::failed(&node.id, "model cost is not representable in microusd"))
}

impl<'a> LlmGateway<'a> {
    /// Price the requested TTL from provider/model configuration; streaming
    /// usage may omit its breakdown. `PromptCacheRetention` stays
    /// protocol/request metadata: only the configured multiplier prices TTL
    /// writes, and `retention_24h` keeps the configured cache-write rate.
    pub(super) fn cache_write_multiplier(
        &self,
        provider: &str,
        model: &str,
        retention: Option<CacheRetention>,
    ) -> Option<f64> {
        if retention != Some(CacheRetention::Extended) {
            return None;
        }
        match self.provider.prompt_cache_retention_for(provider, model)? {
            PromptCacheRetention::Ttl1h | PromptCacheRetention::Ttl12h => self
                .provider
                .prompt_cache_ttl_write_multiplier_for(provider, model),
            PromptCacheRetention::Retention24h => None,
        }
    }

    /// True when an `extended` request selects a TTL mechanism but the
    /// provider/model row names no write multiplier. There is no default:
    /// callers refuse under required pricing and settle conservatively as
    /// estimated under optional pricing.
    pub(super) fn extended_ttl_multiplier_missing(
        &self,
        provider: &str,
        model: &str,
        retention: Option<CacheRetention>,
    ) -> bool {
        if retention != Some(CacheRetention::Extended) {
            return false;
        }
        if !matches!(
            self.provider.prompt_cache_retention_for(provider, model),
            Some(PromptCacheRetention::Ttl1h | PromptCacheRetention::Ttl12h)
        ) {
            return false;
        }
        self.provider
            .prompt_cache_ttl_write_multiplier_for(provider, model)
            .is_none()
    }

    /// The route that bills this call: the contract's routes first, then
    /// the gateway's priced models. The selection rule lives in the policy
    /// crate, so the meter and the pre-call reservation pick the same row.
    pub(super) fn selected_route<'b>(
        &'b self,
        routes: &'b [ModelRef],
        provider: &str,
        model: &str,
    ) -> Option<&'b ModelRef> {
        let entries: Vec<&ModelRef> = routes.iter().chain(&self.pricing).collect();
        let rows: Vec<policy::PricingRow<'_>> = entries
            .iter()
            .map(|entry| policy::PricingRow {
                provider: entry.provider.as_str(),
                model: entry.model.as_str(),
                input_cost_per_million_usd: entry.input_cost_per_million_usd,
                cache_creation_input_cost_per_million_usd: entry
                    .cache_creation_input_cost_per_million_usd,
                cache_read_input_cost_per_million_usd: entry.cache_read_input_cost_per_million_usd,
                output_cost_per_million_usd: entry.output_cost_per_million_usd,
                web_search_call_cost_usd: entry.web_search_call_cost_usd,
            })
            .collect();
        let index = policy::select_pricing(&rows, provider, model)?;
        entries.get(index).copied()
    }

    /// The hosted-search charge of one response, in microusd. `None` means
    /// its count or a positive count's price is unknown; a known zero count
    /// has a known zero charge.
    pub(crate) fn web_search_cost_microusd(
        &self,
        routes: &[ModelRef],
        provider: &str,
        model: &str,
        calls: Option<u64>,
    ) -> Option<u64> {
        let calls = calls?;
        if calls == 0 {
            return Some(0);
        }
        let price = self
            .selected_route(routes, provider, model)
            .and_then(|route| route.web_search_call_cost_usd)?;
        if !price.is_finite() || price < 0.0 {
            return None;
        }
        bounded_microusd(calls as f64 * price * 1_000_000.0, false)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn cost_microusd(
        &self,
        node: &NodeDef,
        routes: &[ModelRef],
        provider: &str,
        model: &str,
        usage: &TokenUsage,
        retention: Option<CacheRetention>,
        web_search_calls: Option<u64>,
    ) -> Result<SettledCost, CostError> {
        // Validate the disjoint cache subsets before metering: they must
        // fit in `usage.input`, with omitted splits counting as zero here
        // (their share stays inside the residual priced below).
        usage
            .ordinary_input()
            .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
        let Some(route) = self.selected_route(routes, provider, model) else {
            if self.budget.require_pricing {
                return Err(StepError::failed(
                    &node.id,
                    format!("model `{provider}/{model}` has no pricing for the run cost budget"),
                )
                .into());
            }
            return Ok(SettledCost {
                microusd: 0,
                estimated: usage.input > 0 || usage.output > 0,
            });
        };
        // The tier is decided by whole prompt input (ordinary plus the
        // disjoint cache subsets); the selected tier prices the request.
        // The validation above proved the reported subsets fit in
        // `usage.input`; all three categories therefore total this exact value.
        let prompt_input = usage.input;
        let tier = policy::select_cost_tier(&route.cost_tiers, prompt_input);
        let base = route.rates();
        let mut rates = base.resolve(tier);
        // Extended TTL uses the tier's input rate times the configured
        // multiplier, never the cache-write rate.
        let ttl_factor = self.cache_write_multiplier(provider, model, retention);
        if let Some(factor) = ttl_factor {
            if !factor.is_finite() || factor < 0.0 {
                return Err(StepError::failed(&node.id, "invalid model pricing").into());
            }
            rates.cache_creation = rates.input.map(|rate| rate * factor);
        }
        let ttl_multiplier_missing =
            self.extended_ttl_multiplier_missing(provider, model, retention);
        if self.budget.require_pricing && ttl_multiplier_missing {
            return Err(StepError::failed(
                &node.id,
                format!(
                    "model `{provider}/{model}` lacks an extended cache TTL write multiplier for the run cost budget"
                ),
            )
            .into());
        }
        // An omitted split still needs its rate under required pricing: the
        // unattributed residual may be billed at that rate, so settling
        // without it would be blind spend, not a known charge.
        if self.budget.require_pricing
            && (rates.input.is_none()
                || rates.output.is_none()
                || (usage.cached_input > 0 && rates.cache_read.is_none())
                || (usage.cache_creation_input > 0 && rates.cache_creation.is_none())
                || (usage.cached_input_omitted && rates.cache_read.is_none())
                || (usage.cache_creation_input_omitted && rates.cache_creation.is_none()))
        {
            return Err(StepError::failed(
                &node.id,
                format!(
                    "model `{provider}/{model}` has incomplete pricing for the run cost budget"
                ),
            )
            .into());
        }
        if rates.invalid_rate().is_some() {
            return Err(StepError::failed(&node.id, "invalid model pricing").into());
        }
        let input = rates.input.unwrap_or_default();
        let output = rates.output.unwrap_or_default();
        let read = rates.cache_read.unwrap_or_default();
        let creation = rates.cache_creation.unwrap_or_default();
        // Explicitly reported splits settle at their own rates. Omitted
        // splits left no counter, so the whole unattributed residual (input
        // minus the reported splits, which includes the true ordinary share
        // plus whatever the omitted splits really were) settles at the
        // dearest configured candidate rate. The settlement stays
        // conservative with respect to configured prices in both
        // directions: omitted tokens priced above ordinary, and omitted
        // tokens masked as ordinary when the split rate sits below it (the
        // residual then settles at the ordinary rate, which is the maximum
        // configured charge but still only one point of the true range).
        // Each omitted share is estimated whenever any of its candidate
        // rates differs from the ordinary rate or any candidate rate for
        // that share is unconfigured (missing under optional pricing, with
        // an inherited ordinary fallback counting as unconfigured); equal
        // configured candidates price the share at the ordinary rate, which
        // is exact. Amounts use the configured-candidate maximum with a
        // missing rate substituted as zero, as today.
        let cached_billed = if usage.cached_input_omitted {
            0
        } else {
            usage.cached_input
        };
        let creation_billed = if usage.cache_creation_input_omitted {
            0
        } else {
            usage.cache_creation_input
        };
        // `ordinary_input` already proved the reported splits fit in `input`.
        let residual = usage.input - cached_billed - creation_billed;
        let mut candidate = input;
        if usage.cached_input_omitted {
            candidate = candidate.max(read);
        }
        if usage.cache_creation_input_omitted {
            candidate = candidate.max(creation);
        }
        // Per-share estimate marker: a residual containing an omitted
        // share is estimated when that share's candidate set disagrees
        // ({ordinary, read} for an omitted read split, {ordinary, creation}
        // for an omitted creation split), in either price direction, or
        // when any candidate rate for that share is unconfigured. A
        // cheaper split still collapses to the ordinary rate via `candidate`
        // above, which is the conservative configured maximum but not the
        // true charge; an unconfigured candidate may settle below the
        // provider's actual charge. Missingness is read from the configured
        // rates (`None` under optional pricing), not the substituted zeros
        // above: an inherited ordinary fallback for a missing split rate
        // counts as unconfigured, while an explicitly configured zero is
        // exact when the candidates agree. Under extended TTL the write
        // rate derives from the ordinary rate, so its configuredness
        // follows the ordinary rate.
        let input_unconfigured = rates.input.is_none();
        let read_configured = tier
            .and_then(|tier| tier.cache_read_input_cost_per_million_usd)
            .or(base.cache_read)
            .is_some();
        let creation_configured = if ttl_factor.is_some() {
            !input_unconfigured
        } else {
            tier.and_then(|tier| tier.cache_creation_input_cost_per_million_usd)
                .or(base.cache_creation)
                .is_some()
        };
        let residual_inexact = input_unconfigured
            || (usage.cached_input_omitted && (read != input || !read_configured))
            || (usage.cache_creation_input_omitted && (creation != input || !creation_configured));
        // Optional pricing keeps the priced subtotal. A configured zero is
        // exact; a missing rate on a billed share is not.
        let estimated = (usage.output > 0 && rates.output.is_none())
            || (cached_billed > 0 && rates.cache_read.is_none())
            || (creation_billed > 0 && rates.cache_creation.is_none())
            || (residual > 0 && residual_inexact)
            // Without a TTL multiplier the fallback write price may differ
            // from the provider's actual TTL charge: any billed creation
            // share (explicit or omitted inside a non-empty residual) stays
            // estimated under optional pricing.
            || (ttl_multiplier_missing
                && (creation_billed > 0
                    || (usage.cache_creation_input_omitted && residual > 0)));
        let mut microusd = cached_billed as f64 * read
            + creation_billed as f64 * creation
            + residual as f64 * candidate
            + usage.output as f64 * output;
        // The count is provider-specific and contains only billable units.
        // Unpriced search stays out of this priced portion. The completion
        // path journals it explicitly as null before enforcing required pricing.
        if let Some(calls) = web_search_calls.filter(|calls| *calls > 0)
            && let Some(price) = route.web_search_call_cost_usd
        {
            if !price.is_finite() || price < 0.0 {
                return Err(StepError::failed(&node.id, "invalid model pricing").into());
            }
            microusd += calls as f64 * price * 1_000_000.0;
        }
        let microusd = bounded_microusd(microusd, false).ok_or_else(|| {
            CostError::Unrepresentable(StepError::failed(
                &node.id,
                "model cost is not representable in microusd",
            ))
        })?;
        Ok(SettledCost {
            microusd,
            estimated,
        })
    }
}
