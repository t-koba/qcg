use crate::{JournalWriter, ResultExt, StepError};
use contract::{ModelRef, NodeDef};
use llm::{ChatRequest, TokenUsage};
use serde_json::json;
use std::sync::Mutex;

use super::complete::checked_budget_add;
use super::types::LlmGateway;

/// Per-journal pending LLM reservations shared across parallel tasks using
/// the same journal. Tracks estimated tokens and cost that have not yet
/// settled into the journal budget. Reservations are estimated preflight
/// admission: they reduce (but do not bound) joint parallel overspend.
/// Enforcement is post-hoc from reported usage, not a hard upstream
/// spending cap.
#[derive(Debug, Default)]
pub(crate) struct LlmReservations {
    pub(super) pending: PendingReservation,
    pub(super) unresolved_cost_writes: u64,
    pub(super) unresolved_cost_poisoned: bool,
    pub(super) reservation_overflowed: bool,
    /// Test probe: records whether the transient unresolved-cost gate was
    /// active immediately before the first durable write of an
    /// unrepresentable failed charge.
    #[cfg(test)]
    pub(super) gate_probe: Option<bool>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct PendingReservation {
    pub(super) tokens: u64,
    pub(super) cost_microusd: u64,
}

impl LlmReservations {
    pub(super) fn unresolved_gate(&self) -> bool {
        self.unresolved_cost_writes > 0
            || self.unresolved_cost_poisoned
            || self.reservation_overflowed
    }

    pub(super) fn begin_unresolved_cost_write(&mut self) -> bool {
        if let Some(count) = self.unresolved_cost_writes.checked_add(1) {
            self.unresolved_cost_writes = count;
            true
        } else {
            self.unresolved_cost_poisoned = true;
            false
        }
    }

    pub(super) fn finish_unresolved_cost_write(&mut self, tracked: bool, durable: bool) {
        if tracked {
            if let Some(count) = self.unresolved_cost_writes.checked_sub(1) {
                self.unresolved_cost_writes = count;
            } else {
                self.unresolved_cost_poisoned = true;
            }
        }
        if !durable {
            self.unresolved_cost_poisoned = true;
        }
    }

    pub(super) fn release_pending(&mut self, reservation: &PendingReservation) {
        self.pending.tokens = self.pending.tokens.saturating_sub(reservation.tokens);
        self.pending.cost_microusd = self
            .pending
            .cost_microusd
            .saturating_sub(reservation.cost_microusd);
    }

    #[cfg(test)]
    pub(super) fn record_gate_probe(&mut self) {
        self.gate_probe = Some(self.unresolved_gate());
    }

    #[cfg(test)]
    pub(super) fn take_gate_probe(&mut self) -> Option<bool> {
        self.gate_probe.take()
    }

    #[cfg(test)]
    pub(super) fn unresolved_gate_active(&self) -> bool {
        self.unresolved_gate()
    }
}

pub(super) fn lock_reservations(
    journal: &JournalWriter,
) -> std::sync::MutexGuard<'_, LlmReservations> {
    journal
        .llm_reservations
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(super) struct DecisionReservationGuard<'a> {
    pub(super) reservations: &'a Mutex<LlmReservations>,
    pub(super) reservation: PendingReservation,
}

impl Drop for DecisionReservationGuard<'_> {
    fn drop(&mut self) {
        self.reservations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .release_pending(&self.reservation);
    }
}

impl<'a> LlmGateway<'a> {
    /// Estimated admission for one call: prompt bytes/4 input tokens plus
    /// the full requested max output. The selected row's highest input-category
    /// rate prices the estimate; input bytes/4 is not a worst-case bound:
    /// token-dense input can exceed it, a pricier fallback route can exceed
    /// the initial-route price, and retries can incur unreported usage.
    /// Required row pricing is checked before dispatch; unknown pricing
    /// with a cost cap also fails closed. Reservations cannot guarantee
    /// upstream spend; caps remain post-hoc.
    pub(super) fn estimate_reservation(
        &self,
        node: &NodeDef,
        request: &ChatRequest,
        routes: &[ModelRef],
    ) -> Result<Option<PendingReservation>, StepError> {
        let bounded = self.budget.max_tokens.is_some() || self.budget.max_cost_microusd.is_some();
        if !bounded && !self.budget.require_pricing {
            return Ok(None);
        }
        // Non-finite floats (NaN temperature and friends) fail
        // serialization: under-reserving budget as zero would overspend,
        // so fail the reservation instead.
        let prompt_bytes = serde_json::to_vec(request)
            .map(|bytes| bytes.len())
            .map_err(|error| {
                StepError::failed("budget", format!("request is not serializable: {error}"))
            })?;
        let input_est = (prompt_bytes as u64).div_ceil(4);
        let max_output = u64::from(request.max_tokens);
        let tokens = checked_budget_add("estimated token reservation", input_est, max_output)?;
        let mut cost_microusd = 0;
        // Required cache completeness is independent of reservation limits.
        if self.budget.require_pricing || self.budget.max_cost_microusd.is_some() {
            let provider = &request.provider;
            let model = &request.model;
            let unpriced = |detail: &str| {
                StepError::failed(
                    &node.id,
                    format!("model `{provider}/{model}` {detail}; refusing blind spend"),
                )
            };
            let route = self
                .selected_route(routes, provider, model)
                .ok_or_else(|| unpriced("has no priced entry"))?;
            // Reserve at the dearest rate: tier and cache split are unknown.
            let base = route.rates();
            let ttl = self.cache_write_multiplier(provider, model, request.cache_retention);
            if self.budget.require_pricing
                && self.extended_ttl_multiplier_missing(provider, model, request.cache_retention)
            {
                return Err(unpriced("lacks extended cache TTL write multiplier"));
            }
            for tier in std::iter::once(None).chain(route.cost_tiers.iter().map(Some)) {
                let row = base.resolve(tier);
                if self.budget.require_pricing
                    && (row.cache_read.is_none() || (ttl.is_none() && row.cache_creation.is_none()))
                {
                    return Err(unpriced("lacks cache input pricing in a base or tier row"));
                }
                // TTL writes require ordinary input in each row, not a cache price.
                if let Some(multiplier) = ttl {
                    if !multiplier.is_finite() || multiplier < 0.0 {
                        return Err(StepError::failed(&node.id, "invalid model pricing"));
                    }
                    let input = row.input.ok_or_else(|| {
                        unpriced("lacks ordinary input pricing for extended cache TTL")
                    })?;
                    if !input.is_finite() || input < 0.0 || !(input * multiplier).is_finite() {
                        return Err(StepError::failed(&node.id, "invalid model pricing"));
                    }
                }
                // Every selectable row needs its own ordinary rates under
                // required pricing or a cost cap: the token count is unknown
                // pre-dispatch, so any row may price the request, and a tier
                // maximum cannot supply a price missing from another row.
                // Explicit zeroes stay configured.
                if (self.budget.require_pricing || self.budget.max_cost_microusd.is_some())
                    && (row.input.is_none() || row.output.is_none())
                {
                    return Err(unpriced("lacks pricing in a base or tier row"));
                }
            }
            let mut rates = policy::max_cost_rates(&base, &route.cost_tiers);
            if let Some(multiplier) = ttl {
                rates.cache_creation = rates.input.map(|input| input * multiplier);
            }
            let (Some(input_rate), Some(output)) = (rates.max_input_rate(), rates.output) else {
                return Err(unpriced("lacks pricing"));
            };
            if [input_rate, output]
                .into_iter()
                .any(|rate| !rate.is_finite() || rate < 0.0)
            {
                return Err(StepError::failed(&node.id, "invalid model pricing"));
            }
            if self.budget.max_cost_microusd.is_some() {
                cost_microusd = super::cost::checked_microusd(
                    node,
                    input_est as f64 * input_rate + max_output as f64 * output,
                    true,
                )?;
            }
        }
        Ok(bounded.then_some(PendingReservation {
            tokens,
            cost_microusd,
        }))
    }

    fn check_pending_budget(
        &self,
        reservations: &LlmReservations,
        pending: PendingReservation,
    ) -> Result<(), StepError> {
        if reservations.reservation_overflowed {
            return Err(StepError::failed(
                "budget",
                "run has overflowed LLM reservation accounting; refusing further spend",
            ));
        }
        if reservations.unresolved_gate() {
            return Err(StepError::failed(
                "budget",
                "run has unresolved LLM cost liability; refusing further spend",
            ));
        }
        // Read the fold while holding the reservation lock: a marker can be
        // durably appended and its transient poison cleared between an
        // earlier state read and admission otherwise.
        let state = self.journal.state();
        if state.terminal.is_some() {
            return Err(StepError::failed(
                "budget",
                "run is terminal; refusing further LLM spend",
            ));
        }
        if state.budget.unresolved_llm_cost {
            return Err(StepError::failed(
                "budget",
                "run has unresolved LLM cost liability; refusing further spend",
            ));
        }
        if self.budget.require_pricing && state.budget.unresolved_search_cost {
            return Err(StepError::failed(
                "budget",
                "run has unresolved hosted search cost; refusing blind spend",
            ));
        }
        let spent_tokens = checked_budget_add(
            "settled token usage",
            state.budget.tokens_input,
            state.budget.tokens_output,
        )?;
        let projected_tokens =
            checked_budget_add("projected token usage", spent_tokens, pending.tokens)?;
        let projected_cost = checked_budget_add(
            "projected cost usage",
            state.budget.cost_microusd,
            pending.cost_microusd,
        )?;
        self.check_budget_values(projected_tokens, projected_cost)
    }

    pub(super) fn try_reserve(
        &self,
        reservation: Option<PendingReservation>,
    ) -> Result<(), StepError> {
        let mut reservations = lock_reservations(self.journal);
        let next = if let Some(reservation) = reservation {
            PendingReservation {
                tokens: checked_budget_add(
                    "pending token reservations",
                    reservations.pending.tokens,
                    reservation.tokens,
                )?,
                cost_microusd: checked_budget_add(
                    "pending cost reservations",
                    reservations.pending.cost_microusd,
                    reservation.cost_microusd,
                )?,
            }
        } else {
            reservations.pending
        };
        self.check_pending_budget(&reservations, next)?;
        reservations.pending = next;
        Ok(())
    }

    /// Add a known failed attempt to this call's held reservation before the
    /// router can dispatch its next same-route attempt. The existing estimate
    /// then covers that next attempt; the known charge remains held until the
    /// gateway journals it and releases the call reservation.
    pub(super) fn add_retry_usage_reservation(
        &self,
        held: &mut Option<PendingReservation>,
        observed: PendingReservation,
    ) -> Result<(), StepError> {
        let mut reservations = lock_reservations(self.journal);
        let previous = held.unwrap_or_default();
        let others = PendingReservation {
            tokens: reservations.pending.tokens.saturating_sub(previous.tokens),
            cost_microusd: reservations
                .pending
                .cost_microusd
                .saturating_sub(previous.cost_microusd),
        };
        // Exact per-call subtraction is impossible after aggregate overflow.
        // Poison admission and detach this hold so release cannot reopen it.
        let mut overflow = || {
            reservations.reservation_overflowed = true;
            reservations.pending = PendingReservation {
                tokens: u64::MAX,
                cost_microusd: u64::MAX,
            };
            *held = None;
            StepError::failed(
                "budget",
                "retry usage reservation overflowed; refusing further spend",
            )
        };
        let Some(tokens) = previous.tokens.checked_add(observed.tokens) else {
            return Err(overflow());
        };
        let Some(cost_microusd) = previous.cost_microusd.checked_add(observed.cost_microusd) else {
            return Err(overflow());
        };
        let combined = PendingReservation {
            tokens,
            cost_microusd,
        };
        let Some(pending_tokens) = others.tokens.checked_add(combined.tokens) else {
            return Err(overflow());
        };
        let Some(pending_cost) = others.cost_microusd.checked_add(combined.cost_microusd) else {
            return Err(overflow());
        };
        reservations.pending = PendingReservation {
            tokens: pending_tokens,
            cost_microusd: pending_cost,
        };
        *held = Some(combined);
        self.check_pending_budget(&reservations, reservations.pending)
    }

    /// Fallback admission with transfer semantics: the segment-held estimate
    /// covers the next route instead of adding to it. The held amount is
    /// excluded from the projection and replaced by the fallback estimate
    /// atomically, so settled + next (not settled + held + next) is checked.
    /// Both admitted and rejected outcomes leave exact accounting: admitted
    /// swaps held for next, rejected leaves held untouched.
    pub(super) fn transfer_reservation(
        &self,
        held: &mut Option<PendingReservation>,
        next: Option<PendingReservation>,
    ) -> Result<(), StepError> {
        let mut reservations = lock_reservations(self.journal);
        let current = reservations.pending;
        let next_pending = match (*held, next) {
            (None, None) | (Some(_), None) => {
                return self.check_pending_budget(&reservations, current);
            }
            (None, Some(next)) => PendingReservation {
                tokens: checked_budget_add(
                    "pending token reservations",
                    current.tokens,
                    next.tokens,
                )?,
                cost_microusd: checked_budget_add(
                    "pending cost reservations",
                    current.cost_microusd,
                    next.cost_microusd,
                )?,
            },
            (Some(previous), Some(next)) => PendingReservation {
                tokens: checked_budget_add(
                    "pending token reservations",
                    current.tokens.saturating_sub(previous.tokens),
                    next.tokens,
                )?,
                cost_microusd: checked_budget_add(
                    "pending cost reservations",
                    current.cost_microusd.saturating_sub(previous.cost_microusd),
                    next.cost_microusd,
                )?,
            },
        };
        self.check_pending_budget(&reservations, next_pending)?;
        reservations.pending = next_pending;
        *held = next;
        Ok(())
    }

    pub(super) fn release_reservation(&self, reservation: Option<PendingReservation>) {
        let Some(reservation) = reservation else {
            return;
        };
        lock_reservations(self.journal).release_pending(&reservation);
    }

    pub(super) fn write_unresolved_liability_event(
        &self,
        node: &NodeDef,
        provider: &str,
        model: &str,
        usage: &TokenUsage,
        liability: &str,
        unknown_search: bool,
    ) -> Result<(), StepError> {
        let mut payload = json!({
            "node": node.id,
            "provider": provider,
            "model": model,
            "tokens": usage,
            "liability": liability
        });
        // A combined failure carries both liabilities in the first durable
        // record: the token charge plus the hosted-search marker, mirroring
        // the `llm_route_failed` representation (`null` units, `null`
        // charge). The success path never requests search, so its marker
        // stays absent.
        if unknown_search {
            payload["web_search"] = json!({"calls": null, "cost_microusd": null});
        }
        #[cfg(test)]
        lock_reservations(self.journal).record_gate_probe();
        self.journal
            .event("llm_cost_unresolved", payload)
            .step_err(&node.id)
    }

    fn record_unresolved_liability(
        &self,
        node: &NodeDef,
        provider: &str,
        model: &str,
        usage: &TokenUsage,
        liability: &str,
        failure_context: &str,
    ) -> Result<(), StepError> {
        let tracked = lock_reservations(self.journal).begin_unresolved_cost_write();
        let write_result =
            self.write_unresolved_liability_event(node, provider, model, usage, liability, false);
        lock_reservations(self.journal).finish_unresolved_cost_write(tracked, write_result.is_ok());
        if let Err(error) = write_result {
            let liability_kind = match liability {
                "actual_cost_unrepresentable" => "unknown-cost",
                "retry_usage_unrepresentable" => "retry-usage",
                _ => "unresolved budget",
            };
            return Err(StepError::failed(
                &node.id,
                format!(
                    "{failure_context}; unable to durably record {liability_kind} liability: {error}"
                ),
            ));
        }
        Ok(())
    }

    pub(super) fn record_unrepresentable_liability(
        &self,
        node: &NodeDef,
        provider: &str,
        model: &str,
        usage: &TokenUsage,
    ) -> Result<(), StepError> {
        self.record_unresolved_liability(
            node,
            provider,
            model,
            usage,
            "actual_cost_unrepresentable",
            "reported LLM usage has an unrepresentable actual charge",
        )
    }

    pub(super) fn record_unrepresentable_retry_usage(
        &self,
        node: &NodeDef,
        provider: &str,
        model: &str,
    ) -> Result<(), StepError> {
        // The aggregate cannot be represented by the journal's u64 counters;
        // store no fabricated partial count and make the budget unresolved.
        self.record_unresolved_liability(
            node,
            provider,
            model,
            &TokenUsage::default(),
            "retry_usage_unrepresentable",
            "validated LLM retry usage cannot be represented in the run budget",
        )
    }
}
