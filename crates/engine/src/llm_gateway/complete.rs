use crate::{JournalWriter, ResultExt, SecretStore, StepError};
use api::{LlmInferenceEventData, LlmInferenceOperation};
use contract::{ModelRef, NodeDef};
use llm::{
    ChatRequest, ChatResponse, ChatStreamEvent, LlmError, LlmErrorKind, LlmProvider, TokenUsage,
};
use policy::LlmCostBudget;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;
use tokio_util::sync::CancellationToken;

/// Per-run pending LLM reservations shared across parallel tasks in this
/// process. Each entry tracks estimated tokens and cost that have not yet
/// settled into the journal budget. Reservations are estimated preflight
/// admission: they reduce (but do not bound) joint parallel overspend.
/// Enforcement is post-hoc from reported usage, not a hard upstream
/// spending cap.
#[derive(Debug, Default, Clone)]
struct PendingReservation {
    tokens: u64,
    cost_microusd: u64,
    unresolved_cost_writes: u64,
    unresolved_cost_poisoned: bool,
}

fn reservations() -> &'static Mutex<BTreeMap<String, PendingReservation>> {
    static RESERVATIONS: OnceLock<Mutex<BTreeMap<String, PendingReservation>>> = OnceLock::new();
    RESERVATIONS.get_or_init(|| Mutex::new(BTreeMap::new()))
}

#[cfg(test)]
pub(super) fn has_unresolved_reservation_for_test(run_id: &str) -> bool {
    reservations()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(run_id)
        .is_some_and(|entry| entry.unresolved_cost_writes > 0 || entry.unresolved_cost_poisoned)
}

fn begin_unresolved_cost_write(run_id: &str) -> bool {
    let mut map = reservations()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let entry = map.entry(run_id.to_owned()).or_default();
    if let Some(count) = entry.unresolved_cost_writes.checked_add(1) {
        entry.unresolved_cost_writes = count;
        true
    } else {
        entry.unresolved_cost_poisoned = true;
        false
    }
}

fn finish_unresolved_cost_write(run_id: &str, tracked: bool, durable: bool) {
    let mut map = reservations()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(entry) = map.get_mut(run_id) else {
        return;
    };
    if tracked {
        if let Some(count) = entry.unresolved_cost_writes.checked_sub(1) {
            entry.unresolved_cost_writes = count;
        } else {
            entry.unresolved_cost_poisoned = true;
        }
    }
    if !durable {
        entry.unresolved_cost_poisoned = true;
    }
    if entry.tokens == 0
        && entry.cost_microusd == 0
        && entry.unresolved_cost_writes == 0
        && !entry.unresolved_cost_poisoned
    {
        map.remove(run_id);
    }
}

/// Test probe: records whether the transient unresolved-cost gate was active
/// immediately before the first durable write of an unrepresentable failed
/// charge. Keyed by run id so concurrent tests never observe each other.
/// Production builds compile this away entirely.
#[cfg(test)]
static UNREPRESENTABLE_GATE_PROBE: OnceLock<Mutex<BTreeMap<String, bool>>> = OnceLock::new();

#[cfg(test)]
fn unrepresentable_gate_probe() -> &'static Mutex<BTreeMap<String, bool>> {
    UNREPRESENTABLE_GATE_PROBE.get_or_init(|| Mutex::new(BTreeMap::new()))
}

#[cfg(test)]
fn record_unrepresentable_gate_probe_for_test(run_id: &str) {
    let active = reservations()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(run_id)
        .is_some_and(|entry| entry.unresolved_cost_writes > 0 || entry.unresolved_cost_poisoned);
    unrepresentable_gate_probe()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(run_id.to_owned(), active);
}

#[cfg(test)]
pub(super) fn take_unrepresentable_gate_probe_for_test(run_id: &str) -> Option<bool> {
    unrepresentable_gate_probe()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(run_id)
}

pub(super) fn release_terminal_reservations(journal: &JournalWriter) {
    let state = journal.state();
    if state.terminal.is_some()
        && let Some(run_id) = state.run_id
    {
        reservations()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&run_id);
    }
}

/// A route owns its retries and backoff; accounting and journal writes happen after it returns.
async fn timed_route<T>(
    operation: LlmInferenceOperation,
    route: impl Future<Output = T>,
) -> (T, Option<LlmInferenceEventData>) {
    let started_at = chrono::Utc::now();
    let start = Instant::now();
    let result = route.await;
    let timing = u64::try_from(start.elapsed().as_nanos())
        .ok()
        .map(|duration_ns| LlmInferenceEventData {
            operation,
            started_at: started_at.to_rfc3339(),
            duration_ns: Some(duration_ns),
        });
    (result, timing)
}

struct DecisionReservationGuard {
    run_id: String,
    reservation: PendingReservation,
}

/// Per-route stream state: unverified text stays pending, while the published
/// tail retains the joint-scan window for boundary-spanning secrets.
#[derive(Default)]
struct StreamAccumulator {
    provider_event_seen: bool,
    index: usize,
    pending: String,
    published_tail: String,
    response: Option<ChatResponse>,
    rejection: Option<LlmError>,
    canceled: bool,
}

impl StreamAccumulator {
    fn reject(&mut self, error: StepError) {
        self.pending.clear();
        self.published_tail.clear();
        self.rejection = Some(LlmError {
            message: error.to_string(),
            kind: LlmErrorKind::PartialStream,
            ..Default::default()
        });
    }
}

impl Drop for DecisionReservationGuard {
    fn drop(&mut self) {
        release_pending(&self.run_id, &self.reservation);
    }
}

fn release_pending(run_id: &str, reservation: &PendingReservation) {
    let mut map = reservations()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(entry) = map.get_mut(run_id) {
        entry.tokens = entry.tokens.saturating_sub(reservation.tokens);
        entry.cost_microusd = entry
            .cost_microusd
            .saturating_sub(reservation.cost_microusd);
        if entry.tokens == 0
            && entry.cost_microusd == 0
            && entry.unresolved_cost_writes == 0
            && !entry.unresolved_cost_poisoned
        {
            map.remove(run_id);
        }
    }
}

fn run_id_of(journal: &JournalWriter) -> String {
    // Pre-admission journals carry no run id yet; reservations then share
    // the empty key. That only over-accounts (fail-closed toward earlier
    // BudgetExceeded), never under-accounts across runs.
    journal.state().run_id.clone().unwrap_or_default()
}

use super::merge::merge_event_extra;
use super::retry::RetryTrace;
use super::types::{LLM_STREAM_CHANNEL_CAPACITY, LlmGateway};

fn checked_budget_add(resource: &str, left: u64, right: u64) -> Result<u64, StepError> {
    left.checked_add(right).ok_or_else(|| {
        StepError::failed(
            "budget",
            format!("{resource} accounting overflowed; refusing further spend"),
        )
    })
}

/// One gateway completion plus its reuse provenance.
///
/// `reused` is true only when every Messages segment was served from
/// the reuse memo without dispatching the provider. Any provider
/// dispatch that succeeds reports `reused: false`, including a resumed
/// turn that replays one memo segment and freshly dispatches the next.
/// Errors never produce an outcome: pre-attempt refusals (request scan,
/// reuse-digest failure, estimated token/cost admission) and
/// provider-attempt failures (transport/provider errors after dispatch,
/// post-usage budget enforcement, response scan rejection) all surface
/// as `Err(StepError)` from [`LlmGateway::complete_with_reuse`], whose
/// variants do not reliably distinguish the two — `BudgetExceeded` and
/// `Failed` both arise on either side of dispatch, and the per-attempt
/// dispatch evidence (`RetryTrace`) never leaves the gateway. Callers
/// that must act only on fresh provider exposure therefore gate on `Ok`
/// with `reused == false` and treat every `Err` identically, without
/// claiming whether the provider was reached. Callers that must also
/// account for exposure from a failed multi-segment turn use
/// [`LlmGateway::complete_with_reuse_and_exposure`], which reports the
/// same outcome on success and a [`CompletionFailure`] on error.
#[derive(Debug)]
pub struct CompletionOutcome {
    pub response: ChatResponse,
    pub reused: bool,
    /// Failed-attempt usage settled into the run budget while reaching the
    /// successful response (stream usage from superseded fallback routes).
    /// Local per-node token ceilings must count this alongside
    /// `response.usage`: the provider spent it even though the terminal
    /// attempt succeeded. `None` means a replayed memo predates the field
    /// and its charge is unknown — ceilings must fail closed (exhaustion,
    /// no provider dispatch, no journal double-settle), never count zero.
    pub failed_usage: Option<TokenUsage>,
}

/// A failed gateway completion plus whether fresh provider exposure
/// already happened.
///
/// A fresh response or stream delta confirms exposure even if the stream
/// disconnects, local settlement rejects the response, or a continuation
/// fails; so does validated positive input usage attached to a failed
/// stream, which is the provider accounting for this request. Memo hits,
/// pre-attempt refusals and unanswered dispatches do not establish remote
/// receipt.
#[derive(Debug)]
pub struct CompletionFailure {
    /// The failure that stopped the completion; retry semantics are
    /// unchanged from the `Err(StepError)` of `complete_with_reuse`.
    pub error: StepError,
    /// Whether any fresh provider response or delta arrived before failure.
    pub fresh_segment_received: bool,
}

impl std::fmt::Display for CompletionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}

impl std::error::Error for CompletionFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl From<CompletionFailure> for StepError {
    fn from(failure: CompletionFailure) -> Self {
        failure.error
    }
}

impl<'a> LlmGateway<'a> {
    pub fn new(
        provider: Arc<dyn LlmProvider>,
        secrets: &'a SecretStore,
        journal: &'a JournalWriter,
        cancellation: CancellationToken,
        budget: LlmCostBudget,
        pricing: Vec<ModelRef>,
    ) -> Self {
        Self {
            provider,
            secrets,
            journal,
            cancellation,
            budget,
            pricing,
            reuse: None,
        }
    }

    pub async fn decide(
        &self,
        node: &NodeDef,
        request: llm::DecisionRequest,
        model: &ModelRef,
        max_tokens: u32,
    ) -> Result<llm::DecisionResponse, StepError> {
        request.validate().step_err(&node.id)?;
        if request.provider != model.provider || request.model != model.model || max_tokens == 0 {
            return Err(StepError::failed(
                &node.id,
                "invalid decision model or token budget",
            ));
        }
        // The contract owns the price rule, so the decision path rejects
        // exactly the prices the manifest rejects.
        if let Some(field) = model.invalid_price() {
            return Err(StepError::failed(
                &node.id,
                format!(
                    "model `{}/{}` {field} must be finite and non-negative",
                    model.provider, model.model
                ),
            ));
        }
        self.assert_value_absent(node, &serde_json::to_value(&request)?)?;
        let routes = std::slice::from_ref(model);
        let tokens = u64::from(max_tokens);
        let worst_usage = TokenUsage {
            input: tokens,
            output: tokens,
            ..TokenUsage::default()
        };
        let settled = self.cost_microusd(
            node,
            routes,
            &model.provider,
            &model.model,
            &worst_usage,
            None,
            None,
        )?;
        let reservation = PendingReservation {
            tokens,
            cost_microusd: settled.microusd,
            unresolved_cost_writes: 0,
            unresolved_cost_poisoned: false,
        };
        self.try_reserve(Some(reservation.clone()))?;
        let _guard = DecisionReservationGuard {
            run_id: run_id_of(self.journal),
            reservation,
        };
        let trace = RetryTrace::default();
        let (response, inference) = timed_route(LlmInferenceOperation::Decision, async {
            tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => Err(LlmError { kind: LlmErrorKind::Canceled, message: "LLM decision canceled".into(), ..Default::default() }),
                result = self.provider.decide_observed(request.clone(), trace.observer()) => result,
            }
        }).await;
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                let inference = inference.filter(|_| trace.proves_dispatch(&error));
                let error = trace.finish_error(self.provider.as_ref(), error, false);
                self.record_route_failure(node, routes, 0, &error, false, inference, None, &[])?;
                if error.kind == LlmErrorKind::Canceled {
                    return Err(StepError::Cancelled);
                }
                return Err(error).step_err(&node.id);
            }
        };
        let usage = response.token_usage();
        let settled = match self.cost_microusd(
            node,
            routes,
            &model.provider,
            &model.model,
            &usage,
            None,
            None,
        ) {
            Ok(settled) => settled,
            Err(super::cost::CostError::Invalid(error)) => return Err(error),
            Err(super::cost::CostError::Unrepresentable(error)) => {
                self.record_unrepresentable_liability(node, &model.provider, &model.model, &usage)?;
                return Err(error);
            }
        };
        let mut decision_event = json!({
            "node": node.id, "provider": model.provider, "model": model.model,
            "max_tokens": max_tokens, "tokens": usage, "cost_microusd": settled.microusd,
            "retry_decisions": trace.decisions(), "inference": inference
        });
        if settled.estimated {
            decision_event["cost_estimated"] = json!(true);
        }
        self.journal
            .event("llm_call", decision_event)
            .step_err(&node.id)?;
        let used = checked_budget_add("completion token usage", usage.input, usage.output)?;
        if used > tokens {
            return Err(StepError::BudgetExceeded {
                resource: "tokens",
                used,
                limit: tokens,
            });
        }
        self.check_budget()?;
        response.validate(&request).step_err(&node.id)?;
        self.assert_value_absent(node, &serde_json::to_value(&response)?)?;
        Ok(response)
    }

    pub async fn complete<F>(
        &self,
        node: &NodeDef,
        request: ChatRequest,
        routes: &[ModelRef],
        event_extra: F,
    ) -> Result<ChatResponse, StepError>
    where
        F: FnOnce(&TokenUsage) -> Value,
    {
        self.complete_with_reuse(node, request, routes, event_extra)
            .await
            .map(|outcome| outcome.response)
    }

    /// Like [`Self::complete`], but also reports whether the response was
    /// served from the reuse memo. Memo hits return before estimated
    /// token/cost admission and before any provider dispatch, so `reused`
    /// is exactly the "no new provider exposure" signal: true means no
    /// provider call happened for any segment of this completion.
    pub async fn complete_with_reuse<F>(
        &self,
        node: &NodeDef,
        request: ChatRequest,
        routes: &[ModelRef],
        event_extra: F,
    ) -> Result<CompletionOutcome, StepError>
    where
        F: FnOnce(&TokenUsage) -> Value,
    {
        self.complete_with_reuse_and_exposure(node, request, routes, event_extra)
            .await
            .map_err(|failure| failure.error)
    }

    /// Like [`Self::complete_with_reuse`], but also reports fresh response
    /// evidence across all segments on failure. See [`CompletionFailure`].
    pub async fn complete_with_reuse_and_exposure<F>(
        &self,
        node: &NodeDef,
        request: ChatRequest,
        routes: &[ModelRef],
        event_extra: F,
    ) -> Result<CompletionOutcome, CompletionFailure>
    where
        F: FnOnce(&TokenUsage) -> Value,
    {
        // Settle and memoize each Messages segment before dispatching the next.
        // A resume consumes the same receipts rather than repeating completed searches.
        let mut accumulated: Option<ChatResponse> = None;
        let mut reused_all = true;
        let mut failed_usage: Option<TokenUsage> = Some(TokenUsage::default());
        let mut fresh_segment_received = false;
        let mut request = request;
        let mut pinned_route = None;
        let mut continuation = request.provider_web_search.is_some()
            && self
                .provider
                .hosted_search_dispatch_guard(&request.provider)
            && request
                .messages
                .last()
                .is_some_and(|message| message.role == "tool" || message.has_open_anthropic_turn());
        let mut event_extra = Some(event_extra);
        // Every fallible exit below carries the exposure observed so far:
        // a failure can also surface while pinning the continuation route
        // or merging a received segment, after the provider definitely
        // received the prompt.
        loop {
            let mut received = false;
            // A replayed memo without `failed_usage` leaves the local
            // ceiling unknown: the next segment may only proceed as a
            // dispatch-free memo hit. Pass the poisoned state into the
            // segment so a fresh dispatch aborts before spending.
            let failed_usage_unknown = failed_usage.is_none();
            let segment_result = self
                .complete_segment(
                    node,
                    &request,
                    pinned_route.as_ref().map_or(routes, std::slice::from_ref),
                    continuation || pinned_route.is_some(),
                    |response| {
                        if response.stop == llm::StopReason::PauseTurn {
                            return Value::Null;
                        }
                        let totals;
                        let usage = if let Some(prior) = &accumulated {
                            let Ok(total) = prior.usage.checked_add(&response.usage) else {
                                return Value::Null;
                            };
                            totals = total;
                            &totals
                        } else {
                            &response.usage
                        };
                        event_extra.take().map_or(Value::Null, |f| f(usage))
                    },
                    &mut received,
                    failed_usage_unknown,
                )
                .await;
            // Preserve partial stream output and pre-settlement receipt on error.
            fresh_segment_received |= received;
            let (next, reused, segment_failed) =
                segment_result.map_err(|error| CompletionFailure {
                    error,
                    fresh_segment_received,
                })?;
            failed_usage = match (failed_usage, segment_failed) {
                (Some(known), Some(segment)) => {
                    Some(known.checked_add(&segment).map_err(|_| CompletionFailure {
                        error: StepError::failed(&node.id, "LLM token accounting overflowed"),
                        fresh_segment_received,
                    })?)
                }
                // An unknown memo charge poisons the whole completion: local
                // ceilings cannot sum what they cannot see.
                _ => None,
            };
            // A memo hit replays an already-recorded exposure without
            // dispatching, so only a fresh segment marks exposure. `received`
            // above already covers the fresh-segment case, including
            // received-but-settlement-failed segments that never reach here.
            fresh_segment_received |= !reused;
            reused_all &= reused;
            let paused = next.stop == llm::StopReason::PauseTurn;
            if paused {
                let (provider, model, items) = next
                    .paused_anthropic_route()
                    .ok_or_else(|| {
                        StepError::failed(
                            &node.id,
                            "paused Anthropic turn did not include server state",
                        )
                    })
                    .map_err(|error| CompletionFailure {
                        error,
                        fresh_segment_received,
                    })?;
                let route = routes
                    .iter()
                    .find(|route| route.provider == provider && route.model == model)
                    .ok_or_else(|| {
                        StepError::failed(
                            &node.id,
                            "paused Anthropic turn's original route is unavailable",
                        )
                    })
                    .map_err(|error| CompletionFailure {
                        error,
                        fresh_segment_received,
                    })?;
                request.provider.clone_from(&route.provider);
                request.model.clone_from(&route.model);
                request
                    .messages
                    .push(llm::ChatMessage::provider_state(items.to_vec()));
                pinned_route = Some(route.clone());
                continuation = true;
            }
            if let Some(response) = &mut accumulated {
                response
                    .append_anthropic_segment(next)
                    .step_err(&node.id)
                    .map_err(|error| CompletionFailure {
                        error,
                        fresh_segment_received,
                    })?;
            } else if paused {
                accumulated = Some(next);
            } else {
                return Ok(CompletionOutcome {
                    response: next,
                    reused: reused_all,
                    failed_usage,
                });
            }
            if !paused {
                return Ok(CompletionOutcome {
                    response: accumulated.expect("turn has a completed segment"),
                    reused: reused_all,
                    failed_usage,
                });
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn complete_segment<F>(
        &self,
        node: &NodeDef,
        request: &ChatRequest,
        routes: &[ModelRef],
        continuation: bool,
        event_extra: F,
        received: &mut bool,
        failed_usage_unknown: bool,
    ) -> Result<(ChatResponse, bool, Option<TokenUsage>), StepError>
    where
        F: FnOnce(&ChatResponse) -> Value,
    {
        // `received` stays false for memo hits and for refusals before any
        // provider dispatch; `complete_inner` sets it at receipt, before
        // local settlement of that response.
        self.scan_request(node, request)?;
        let digest = self.reuse_digest(node, request)?;
        if let Some(digest) = &digest
            && let Some((response, failed_usage)) = self.reuse_response(node, digest)?
        {
            return Ok((response, true, failed_usage));
        }
        // Fail closed before any fresh spend: a replayed memo without
        // `failed_usage` leaves the local ceiling unknown, so a further
        // fresh segment must not dispatch, reserve, or settle anything.
        // Memo hits (above) stay dispatch-free and still proceed; only a
        // miss — or reuse disabled — aborts here, before admission and
        // before any journal write for the continuation.
        if failed_usage_unknown {
            return Err(StepError::failed(
                &node.id,
                "replayed memo has unknown failed-attempt usage; refusing fresh continuation dispatch without a known local ceiling",
            ));
        }
        // Estimated preflight admission before spending: hold estimated
        // tokens and cost so parallel calls are less likely to jointly
        // exceed the budget. Post-hoc enforcement alone lets N parallel
        // calls each pass and overspend N-fold; the estimate itself is not
        // a bound on real spend.
        let mut reservation = self.estimate_reservation(node, request, routes)?;
        self.try_reserve(reservation.clone())?;
        let complete_result = self
            .complete_inner(
                node,
                request,
                routes,
                event_extra,
                received,
                &mut reservation,
            )
            .await;
        self.release_reservation(reservation);
        if let (Some(digest), Ok((response, failed_usage))) = (&digest, &complete_result) {
            let continuation = continuation
                || response.stop == llm::StopReason::PauseTurn
                || (request.provider_web_search.is_some()
                    && self
                        .provider
                        .hosted_search_dispatch_guard(&request.provider)
                    && response.stop == llm::StopReason::ToolUse);
            if let Err(error) = self.record_response(
                node,
                digest,
                response,
                Some(failed_usage),
                None,
                continuation,
            ) {
                if continuation {
                    return Err(error);
                }
                let (failure_kind, os_code) = match error {
                    StepError::Io(e) => {
                        (crate::engine::io_failure_kind(e.kind()), e.raw_os_error())
                    }
                    StepError::Json(_) => ("serialization", None),
                    _ => ("memo_journal_append", None),
                };
                tracing::warn!(
                    diagnostic_code = "model_response_record_failed",
                    operation = "record_response",
                    run_id = %policy::sanitize_diagnostic_value(&self.journal.run_id),
                    journal_path = %policy::sanitize_diagnostic_value(self.journal.journal_path.as_str()),
                    node = %policy::sanitize_diagnostic_value(node.id.as_str()),
                    failure_kind, os_code = ?os_code,
                    "model response was not recorded for reuse"
                );
            }
        }
        complete_result.map(|(response, failed_usage)| (response, false, Some(failed_usage)))
    }

    /// Estimated admission for one call: prompt bytes/4 input tokens plus
    /// the full requested max output. The selected row's highest input-category
    /// rate prices the estimate; input bytes/4 is not a worst-case bound:
    /// token-dense input can exceed it, a pricier fallback route can exceed
    /// the initial-route price, and retries can incur unreported usage.
    /// Required row pricing is checked before dispatch; unknown pricing
    /// with a cost cap also fails closed. Reservations cannot guarantee
    /// upstream spend; caps remain post-hoc.
    fn estimate_reservation(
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
            unresolved_cost_writes: 0,
            unresolved_cost_poisoned: false,
        }))
    }

    fn try_reserve(&self, reservation: Option<PendingReservation>) -> Result<(), StepError> {
        let run_id = run_id_of(self.journal);
        let mut map = reservations()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let current = map.get(&run_id).cloned().unwrap_or_default();
        if current.unresolved_cost_writes > 0 || current.unresolved_cost_poisoned {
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
        let Some(reservation) = reservation else {
            return Ok(());
        };
        let spent_tokens = checked_budget_add(
            "settled token usage",
            state.budget.tokens_input,
            state.budget.tokens_output,
        )?;
        let spent_cost = state.budget.cost_microusd;
        let next_tokens = checked_budget_add(
            "pending token reservations",
            current.tokens,
            reservation.tokens,
        )?;
        let next_cost = checked_budget_add(
            "pending cost reservations",
            current.cost_microusd,
            reservation.cost_microusd,
        )?;
        let projected_tokens =
            checked_budget_add("projected token usage", spent_tokens, next_tokens)?;
        let projected_cost = checked_budget_add("projected cost usage", spent_cost, next_cost)?;
        self.check_budget_values(projected_tokens, projected_cost)?;
        if next_tokens == 0 && next_cost == 0 {
            map.remove(&run_id);
        } else {
            map.insert(
                run_id,
                PendingReservation {
                    tokens: next_tokens,
                    cost_microusd: next_cost,
                    unresolved_cost_writes: 0,
                    unresolved_cost_poisoned: false,
                },
            );
        }
        Ok(())
    }

    /// Fallback admission with transfer semantics: the segment-held estimate
    /// covers the next route instead of adding to it. The held amount is
    /// excluded from the projection and replaced by the fallback estimate
    /// atomically, so settled + next (not settled + held + next) is checked.
    /// Both admitted and rejected outcomes leave exact accounting: admitted
    /// swaps held for next, rejected leaves held untouched.
    fn transfer_reservation(
        &self,
        held: &mut Option<PendingReservation>,
        next: Option<PendingReservation>,
    ) -> Result<(), StepError> {
        let run_id = run_id_of(self.journal);
        let mut map = reservations()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let current = map.get(&run_id).cloned().unwrap_or_default();
        if current.unresolved_cost_writes > 0 || current.unresolved_cost_poisoned {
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
        let (held_snapshot, next_snapshot) = (held.clone(), next.clone());
        match (held_snapshot, next_snapshot) {
            (None, None) => Ok(()),
            (None, Some(next_reservation)) => {
                let spent_tokens = checked_budget_add(
                    "settled token usage",
                    state.budget.tokens_input,
                    state.budget.tokens_output,
                )?;
                let spent_cost = state.budget.cost_microusd;
                let next_tokens = checked_budget_add(
                    "pending token reservations",
                    current.tokens,
                    next_reservation.tokens,
                )?;
                let next_cost = checked_budget_add(
                    "pending cost reservations",
                    current.cost_microusd,
                    next_reservation.cost_microusd,
                )?;
                let projected_tokens =
                    checked_budget_add("projected token usage", spent_tokens, next_tokens)?;
                let projected_cost =
                    checked_budget_add("projected cost usage", spent_cost, next_cost)?;
                self.check_budget_values(projected_tokens, projected_cost)?;
                if next_tokens == 0 && next_cost == 0 {
                    map.remove(&run_id);
                } else {
                    map.insert(
                        run_id,
                        PendingReservation {
                            tokens: next_tokens,
                            cost_microusd: next_cost,
                            unresolved_cost_writes: 0,
                            unresolved_cost_poisoned: false,
                        },
                    );
                }
                *held = next;
                Ok(())
            }
            (Some(_), None) => Ok(()),
            (Some(held_reservation), Some(next_reservation)) => {
                let other_tokens = current.tokens.saturating_sub(held_reservation.tokens);
                let other_cost = current
                    .cost_microusd
                    .saturating_sub(held_reservation.cost_microusd);
                let new_tokens = checked_budget_add(
                    "pending token reservations",
                    other_tokens,
                    next_reservation.tokens,
                )?;
                let new_cost = checked_budget_add(
                    "pending cost reservations",
                    other_cost,
                    next_reservation.cost_microusd,
                )?;
                let spent_tokens = checked_budget_add(
                    "settled token usage",
                    state.budget.tokens_input,
                    state.budget.tokens_output,
                )?;
                let spent_cost = state.budget.cost_microusd;
                let projected_tokens =
                    checked_budget_add("projected token usage", spent_tokens, new_tokens)?;
                let projected_cost =
                    checked_budget_add("projected cost usage", spent_cost, new_cost)?;
                self.check_budget_values(projected_tokens, projected_cost)?;
                if new_tokens == 0 && new_cost == 0 {
                    map.remove(&run_id);
                } else {
                    map.insert(
                        run_id,
                        PendingReservation {
                            tokens: new_tokens,
                            cost_microusd: new_cost,
                            unresolved_cost_writes: 0,
                            unresolved_cost_poisoned: false,
                        },
                    );
                }
                *held = next;
                Ok(())
            }
        }
    }

    fn release_reservation(&self, reservation: Option<PendingReservation>) {
        let Some(reservation) = reservation else {
            return;
        };
        release_pending(&run_id_of(self.journal), &reservation);
    }

    async fn complete_inner<F>(
        &self,
        node: &NodeDef,
        request: &ChatRequest,
        routes: &[ModelRef],
        event_extra: F,
        received: &mut bool,
        held: &mut Option<PendingReservation>,
    ) -> Result<(ChatResponse, TokenUsage), StepError>
    where
        F: FnOnce(&ChatResponse) -> Value,
    {
        let provider_id = request.provider.clone();
        let model_id = request.model.clone();
        if routes
            .first()
            .is_none_or(|route| route.provider != provider_id || route.model != model_id)
        {
            return Err(StepError::failed(
                &node.id,
                "LLM route policy does not start with the request model",
            ));
        }
        let mut response = None;
        let mut failed_usage = TokenUsage::default();
        for (attempt, route) in routes.iter().enumerate() {
            let provider = &route.provider;
            let model = &route.model;
            let mut routed_request = request.clone();
            routed_request.provider.clone_from(provider);
            routed_request.model.clone_from(model);
            self.scan_request(node, &routed_request)?;
            if attempt > 0 && self.budget.require_pricing {
                self.estimate_reservation(node, &routed_request, routes)?;
            }
            let trace = RetryTrace::default();
            let validation = if attempt == 0 {
                Ok(())
            } else {
                llm::validate_route_capabilities(self.provider.as_ref(), &routed_request)
            };
            let mut acc = StreamAccumulator::default();
            let (result, inference) = match validation {
                Ok(()) => {
                    timed_route(
                        LlmInferenceOperation::Chat,
                        self.complete_route(node, routed_request, trace.observer(), &mut acc),
                    )
                    .await
                }
                Err(error) => (Err(error), None),
            };
            match result {
                Ok(completed) => {
                    response = Some((
                        provider.clone(),
                        model.clone(),
                        completed,
                        trace,
                        inference,
                        acc.rejection,
                        acc.canceled,
                    ));
                    break;
                }
                Err(mut error) => {
                    // Only TextDelta and Completed reach record_stream_event;
                    // dispatch alone can establish timing, not exposure.
                    *received |= acc.provider_event_seen;
                    let canceled = error.kind == LlmErrorKind::Canceled;
                    let usage = error
                        .stream_usage
                        .take()
                        .filter(|usage| request.stream && usage.ordinary_input().is_ok());
                    // Validated usage the failed stream attached is itself
                    // fresh provider evidence: the provider accounted for
                    // this request's input even though no delta arrived.
                    *received |= usage.as_ref().is_some_and(|usage| usage.input > 0);
                    let unknown_search = error.unresolved_hosted_search
                        || (acc.rejection.is_some() && request.provider_web_search.is_some());
                    let inference = inference.filter(|_| {
                        acc.provider_event_seen || usage.is_some() || trace.proves_dispatch(&error)
                    });
                    let mut error = acc.rejection.unwrap_or(error);
                    error.stream_usage = usage;
                    let error = trace.finish_error(self.provider.as_ref(), error, request.stream);
                    let attempt_usages = trace.attempt_usages();
                    self.record_route_failure(
                        node,
                        routes,
                        attempt,
                        &error,
                        unknown_search,
                        inference,
                        request.cache_retention,
                        &attempt_usages,
                    )?;
                    if let Some(usage) = error.stream_usage.as_deref() {
                        failed_usage = failed_usage.checked_add(usage).map_err(|_| {
                            StepError::failed(&node.id, "LLM token accounting overflowed")
                        })?;
                    }
                    if canceled {
                        return Err(StepError::Cancelled);
                    }
                    if !error.allows_next_route() || attempt + 1 == routes.len() {
                        return Err(error).step_err(&node.id);
                    }
                    // Settled failed usage joins the run budget; a fallback must
                    // not dispatch past an exhausted budget. Admit the next
                    // route with transfer semantics: the segment-held estimate
                    // covers the fallback instead of adding to it, so the
                    // projection is settled + next, not settled + held + next.
                    // The failed charge stays settled exactly once; a shortfall
                    // surfaces the budget error instead of dispatching further.
                    // An unresolved cost liability also blocks here via the
                    // same gate that blocks fresh spend.
                    if error.stream_usage.is_some() {
                        self.check_budget()?;
                        let next = &routes[attempt + 1];
                        let mut next_request = request.clone();
                        next_request.provider.clone_from(&next.provider);
                        next_request.model.clone_from(&next.model);
                        self.scan_request(node, &next_request)?;
                        let next_reservation =
                            self.estimate_reservation(node, &next_request, routes)?;
                        self.transfer_reservation(held, next_reservation)?;
                    }
                }
            }
        }
        let (provider_id, model_id, response, trace, inference, rejection, canceled) =
            response.ok_or_else(|| StepError::failed(&node.id, "no LLM route was available"))?;
        // Receipt boundary: a fresh provider segment response has arrived.
        // Everything below is local settlement (journaling, scan, pricing
        // and post-usage budget enforcement) and must not erase exposure.
        *received = true;
        let usage = response.usage.clone();
        // A requested search remains visible even if the provider omitted usage.
        let web_search = response.web_search.clone().or_else(|| {
            request
                .provider_web_search
                .as_ref()
                .map(|_| Default::default())
        });
        let web_search_calls = web_search.as_ref().and_then(|outcome| outcome.calls);
        let search_cost =
            self.web_search_cost_microusd(routes, &provider_id, &model_id, web_search_calls);
        let settled = match self.cost_microusd(
            node,
            routes,
            &provider_id,
            &model_id,
            &usage,
            request.cache_retention,
            web_search_calls,
        ) {
            Ok(settled) => settled,
            Err(super::cost::CostError::Invalid(error)) => return Err(error),
            Err(super::cost::CostError::Unrepresentable(error)) => {
                self.record_unrepresentable_liability(node, &provider_id, &model_id, &usage)?;
                return Err(error);
            }
        };
        let mut event = json!({
            "node": node.id,
            "provider": provider_id,
            "model": model_id,
            "seed": request.seed,
            "reasoning_effort": request.reasoning_effort,
            "temperature": request.temperature,
            "top_p": request.top_p,
            "max_tokens": request.max_tokens,
            "stop_sequences": request.stop_sequences,
            "structured_output": request.structured_output,
            "tool_choice": request.tool_choice,
            "parallel_tool_calls": request.parallel_tool_calls,
            "verbosity": request.verbosity,
            "stream": request.stream,
            "tokens": usage,
            "stop_reason": response.stop,
            "cost_microusd": settled.microusd,
        });
        // A conservative settlement is replay-visible as an estimate: the
        // journaled figure is exact-or-higher, never an exact metering.
        // Absent on exact calls so older journals keep decoding as exact.
        if settled.estimated {
            event["cost_estimated"] = json!(true);
        }
        // The requested cache policy is the TTL cost basis: usage totals may
        // omit the TTL breakdown, so the requested tier rides with the call.
        // Defaults stay absent so older journals keep decoding.
        if request.cache_write == llm::CacheWritePolicy::Forbid {
            event["cache_write_policy"] = json!("forbid");
        }
        if request.cache_retention == Some(llm::CacheRetention::Extended) {
            event["cache_retention"] = json!("extended");
        }
        // Hosted-search usage carries a provider-specific count and charge;
        // unknown or unpriced usage remains unmetered, never free.
        if let Some(outcome) = &web_search {
            event["web_search"] = json!({"calls": outcome.calls, "cost_microusd": search_cost});
            // Omit secret-bearing strings without dropping numeric accounting.
            for (field, v) in [
                ("events", json!(outcome.events)),
                ("citations", json!(outcome.citations)),
            ] {
                if self.assert_value_absent(node, &v).is_ok() {
                    event["web_search"][field] = v;
                }
            }
        }
        merge_event_extra(&mut event, event_extra(&response));
        event["retry_decisions"] = json!(trace.decisions());
        if let Some(usage) = trace.failed_retry_tokens() {
            event["failed_retry_tokens"] = json!(usage);
        } else if let Some(fields) = event.as_object_mut() {
            fields.remove("failed_retry_tokens");
        }
        event["inference"] = json!(inference);
        self.journal.event("llm_call", event).step_err(&node.id)?;
        if canceled {
            return Err(StepError::Cancelled);
        }
        // A rejected delta remains terminal even if the completion is clean.
        if let Some(error) = rejection {
            return Err(error).step_err(&node.id);
        }
        // Rejected payloads are still billable; report the scan after journaling.
        if response.stop != llm::StopReason::ModelContextWindowExceeded {
            self.scan_response(node, &response)?;
        }
        if self.budget.require_pricing && web_search.is_some() && search_cost.is_none() {
            let detail = web_search_calls.map_or(
                "unknown billable hosted search usage",
                |_| "billable hosted search units without a `web_search_call_cost_usd` price",
            );
            return Err(StepError::failed(
                &node.id,
                format!("model `{provider_id}/{model_id}` has {detail} for the run cost budget"),
            ));
        }
        self.check_budget()?;
        if response.stop == llm::StopReason::ModelContextWindowExceeded {
            return Err(StepError::ProviderContextExhausted {
                node: node.id.clone(),
            });
        }
        Ok((response, failed_usage))
    }

    fn write_unrepresentable_liability_event(
        &self,
        node: &NodeDef,
        provider: &str,
        model: &str,
        usage: &TokenUsage,
        unknown_search: bool,
    ) -> Result<(), StepError> {
        let mut payload = json!({
            "node": node.id,
            "provider": provider,
            "model": model,
            "tokens": usage,
            "liability": "actual_cost_unrepresentable"
        });
        // A combined failure carries both liabilities in the first durable
        // record: the token charge plus the hosted-search marker, mirroring
        // the `llm_route_failed` representation (`null` units, `null`
        // charge). The success path never requests search, so its marker
        // stays absent.
        if unknown_search {
            payload["web_search"] = json!({"calls": null, "cost_microusd": null});
        }
        self.journal
            .event("llm_cost_unresolved", payload)
            .step_err(&node.id)
    }

    fn record_unrepresentable_liability(
        &self,
        node: &NodeDef,
        provider: &str,
        model: &str,
        usage: &TokenUsage,
    ) -> Result<(), StepError> {
        let run_id = run_id_of(self.journal);
        let tracked = begin_unresolved_cost_write(&run_id);
        let write_result =
            self.write_unrepresentable_liability_event(node, provider, model, usage, false);
        finish_unresolved_cost_write(&run_id, tracked, write_result.is_ok());
        if let Err(error) = write_result {
            return Err(StepError::failed(
                &node.id,
                format!(
                    "reported LLM usage has an unrepresentable actual charge; unable to durably record unknown-cost liability: {error}"
                ),
            ));
        }
        Ok(())
    }

    fn check_budget(&self) -> Result<(), StepError> {
        let state = self.journal.state();
        let used = checked_budget_add(
            "settled token usage",
            state.budget.tokens_input,
            state.budget.tokens_output,
        )?;
        self.check_budget_values(used, state.budget.cost_microusd)
    }

    fn check_budget_values(&self, tokens: u64, cost: u64) -> Result<(), StepError> {
        for (resource, used, limit) in [
            ("tokens", tokens, self.budget.max_tokens),
            ("cost_microusd", cost, self.budget.max_cost_microusd),
        ] {
            if let Some(limit) = limit
                && used > limit
            {
                return Err(StepError::BudgetExceeded {
                    resource,
                    used,
                    limit,
                });
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn record_route_failure(
        &self,
        node: &NodeDef,
        routes: &[ModelRef],
        index: usize,
        error: &LlmError,
        unknown_search: bool,
        inference: Option<LlmInferenceEventData>,
        retention: Option<llm::CacheRetention>,
        attempt_usages: &[llm::TokenUsage],
    ) -> Result<(), StepError> {
        let route = &routes[index];
        let attempt = index + 1;
        let routes_total = routes.len();
        let mut event = json!({
            "node": node.id,
            "provider": route.provider,
            "model": route.model,
            "attempt": attempt,
            "fallback_index": index,
            "routes_total": routes_total,
            "kind": error.kind,
            "retry_decisions": error.decisions,
            "fallback_taken": attempt < routes_total && error.allows_next_route(),
        });
        if let Some(inference) = inference {
            event["inference"] = json!(inference);
        }
        // Pricing classification mirrors the success path: `Invalid` (missing,
        // incomplete or malformed pricing, or malformed usage) leaves the
        // charge absent so `runs costs` flags it as unpriced; only
        // `Unrepresentable` (a well-priced charge that does not fit in u64
        // microUSD, including a per-attempt overflow or a summation overflow)
        // is an unknown-cost liability that must block further budgeted spend.
        // Honestly-unpriceable usage (no pricing and no required pricing) still
        // prices to zero via `cost_microusd` and journals that zero charge.
        let mut unrepresentable_tokens: Option<TokenUsage> = None;
        if let Some(tokens) = &error.stream_usage {
            let aggregate: TokenUsage = (**tokens).clone();
            // A conservative per-attempt settlement marks the failed charge
            // estimated exactly like the success path: the journaled figure
            // is exact-or-higher, never an exact metering.
            let mut estimated = false;
            let priced: Option<u64> = if attempt_usages.is_empty() {
                match self.cost_microusd(
                    node,
                    routes,
                    &route.provider,
                    &route.model,
                    tokens,
                    retention,
                    None,
                ) {
                    Ok(settled) => {
                        estimated |= settled.estimated;
                        Some(settled.microusd)
                    }
                    Err(super::cost::CostError::Unrepresentable(_)) => {
                        unrepresentable_tokens = Some(aggregate.clone());
                        None
                    }
                    Err(super::cost::CostError::Invalid(_)) => None,
                }
            } else {
                let mut total = 0u64;
                let mut priced = true;
                let mut unrepresentable = false;
                for usage in attempt_usages {
                    match self.cost_microusd(
                        node,
                        routes,
                        &route.provider,
                        &route.model,
                        usage,
                        retention,
                        None,
                    ) {
                        Ok(settled) => {
                            estimated |= settled.estimated;
                            if let Some(sum) = total.checked_add(settled.microusd) {
                                total = sum;
                            } else {
                                unrepresentable = true;
                                break;
                            }
                        }
                        Err(super::cost::CostError::Unrepresentable(_)) => {
                            unrepresentable = true;
                            break;
                        }
                        Err(super::cost::CostError::Invalid(_)) => {
                            priced = false;
                            break;
                        }
                    }
                }
                if unrepresentable {
                    unrepresentable_tokens = Some(aggregate.clone());
                    None
                } else {
                    priced.then_some(total)
                }
            };
            if unrepresentable_tokens.is_none() {
                event["tokens"] = json!(tokens);
                if let Some(cost) = priced {
                    event["cost_microusd"] = json!(cost);
                    if estimated {
                        event["cost_estimated"] = json!(true);
                    }
                }
                if retention == Some(llm::CacheRetention::Extended) {
                    event["cache_retention"] = json!("extended");
                }
            }
        }
        if unknown_search {
            event["web_search"] = json!({"calls": null, "cost_microusd": null});
        }
        // Crash/concurrent ordering (seq913, seq916): an unrepresentable failed
        // charge journals the success-path liability FIRST, then its audit
        // record. The transient gate is established before the first durable
        // write and held across both appends, so concurrent admission cannot
        // slip in during either write. Every durable prefix is replay-safe:
        // the liability alone already sets `unresolved_llm_cost` (spend
        // refused) and settles the tokens, and carries the hosted-search
        // marker when the failure also leaves search unmetered (so the first
        // prefix already sets `unresolved_search_cost` too). The token-less
        // audit record that follows folds to no budget state beyond the
        // idempotent search flag, so tokens settle exactly once. This mirrors
        // the success path, which journals only the liability for an
        // unrepresentable charge and never a call record before it.
        if let Some(aggregate) = unrepresentable_tokens {
            let run_id = run_id_of(self.journal);
            let tracked = begin_unresolved_cost_write(&run_id);
            #[cfg(test)]
            record_unrepresentable_gate_probe_for_test(&run_id);
            let liability_result = self.write_unrepresentable_liability_event(
                node,
                &route.provider,
                &route.model,
                &aggregate,
                unknown_search,
            );
            let liability_durable = liability_result.is_ok();
            if let Err(error) = liability_result {
                finish_unresolved_cost_write(&run_id, tracked, false);
                return Err(StepError::failed(
                    &node.id,
                    format!(
                        "reported LLM usage has an unrepresentable actual charge; unable to durably record unknown-cost liability: {error}"
                    ),
                ));
            }
            let route_result = self
                .journal
                .durable_event("llm_route_failed", event)
                .step_err(&node.id);
            // The gate clears once the liability is durable: the folded
            // `unresolved_llm_cost` flag then refuses spend on its own. A
            // failed audit append still surfaces, but cannot re-admit spend.
            finish_unresolved_cost_write(&run_id, tracked, liability_durable);
            route_result?;
            return Ok(());
        }
        // Ordinary failures remain optional audit records; a usage-bearing
        // failure or search liability settles into the run budget and must
        // survive audit filtering and replay.
        if unknown_search || event.get("tokens").is_some() {
            self.journal.durable_event("llm_route_failed", event)
        } else {
            self.journal.event("llm_route_failed", event)
        }
        .step_err(&node.id)?;
        Ok(())
    }

    async fn complete_route(
        &self,
        node: &NodeDef,
        request: ChatRequest,
        observer: llm::RetryObserver,
        acc: &mut StreamAccumulator,
    ) -> Result<ChatResponse, LlmError> {
        let unresolved_hosted_search = request.provider_web_search.is_some()
            && self
                .provider
                .hosted_search_dispatch_guard(&request.provider);
        if !request.stream {
            return tokio::select! {
                _ = self.cancellation.cancelled() => Err(LlmError {
                    message: "LLM call canceled".into(),
                    kind: LlmErrorKind::Canceled,
                    unresolved_hosted_search,
                    ..Default::default()
                }),
                response = self.provider.complete_observed(request, observer) => response,
            };
        }
        let provider_id = request.provider.clone();
        let model_id = request.model.clone();
        let (events, mut receiver) = tokio::sync::mpsc::channel(LLM_STREAM_CHANNEL_CAPACITY);
        let stream = self.provider.stream_observed(request, events, observer);
        tokio::pin!(stream);
        let record = |event, acc: &mut StreamAccumulator| {
            self.record_stream_event(node, &provider_id, &model_id, event, acc)
        };
        loop {
            tokio::select! {
                _ = self.cancellation.cancelled() => {
                    // Cancellation can beat a buffered completion, even before rejection;
                    // drain queued events first so available usage is settled before aborting.
                    receiver.close();
                    while let Ok(event) = receiver.try_recv() {
                        record(event, acc)?;
                    }
                    if let Some(response) = acc.response.take() {
                        acc.canceled = true;
                        return Ok(response);
                    }
                    return Err(LlmError {
                        message: "LLM stream canceled".into(),
                        kind: LlmErrorKind::Canceled,
                    unresolved_hosted_search,
                    ..Default::default()
                    });
                }
                result = &mut stream => {
                    let canceled = result
                        .as_ref()
                        .err()
                        .is_some_and(|error| error.kind == LlmErrorKind::Canceled);
                    receiver.close();
                    while let Ok(event) = receiver.try_recv() {
                        record(event, acc)?;
                    }
                    if acc.rejection.is_some() && let Some(response) = acc.response.take() {
                        acc.canceled = canceled;
                        return Ok(response);
                    }
                    if let Err(error) = result {
                        if acc.index > 0 {
                            return Err(LlmError {
                                message: format!(
                                    "LLM stream failed after {} emitted deltas; route fallback is unsafe: {error}", acc.index
                                ),
                                kind: LlmErrorKind::PartialStream,
                                facts: error.facts,
                                stream_usage: error.stream_usage,
                                unresolved_hosted_search: error.unresolved_hosted_search,
                                ..Default::default()
                            });
                        }
                        return Err(error);
                    }
                    return acc.response.take().ok_or_else(|| LlmError::new("LLM stream ended without a completed response"));
                }
                event = receiver.recv() => {
                    match event {
                        Some(event) => record(event, acc)?,
                        None => {
                            return acc.response.take().ok_or_else(|| LlmError::new("LLM stream channel closed before completion"));
                        }
                    }
                }
            }
        }
    }

    /// Scan events before publication, withholding any unverified suffix.
    fn record_stream_event(
        &self,
        node: &NodeDef,
        provider: &str,
        model: &str,
        event: ChatStreamEvent,
        acc: &mut StreamAccumulator,
    ) -> Result<(), LlmError> {
        acc.provider_event_seen = true;
        // The first completion settles this operation; queued duplicates and
        // post-completion deltas cannot publish or settle it again.
        if acc.response.is_some() {
            return Ok(());
        }
        match event {
            ChatStreamEvent::TextDelta { text } => {
                if acc.rejection.is_some() {
                    return Ok(());
                }
                if self.secrets.is_empty() {
                    self.scan_text(node, &text)
                        .map_err(|error| LlmError::new(error.to_string()))?;
                    self.publish_delta(node, provider, model, &text, &mut acc.index)?;
                    return Ok(());
                }
                // Buffered publication: only a prefix that no future text
                // can complete into a registered secret becomes visible.
                // Split secrets can bypass per-delta checks while the
                // concatenated journal and SSE stream stay recoverable, so
                // the unverified suffix is withheld until the completed
                // response passes its final scan. Every arrival is examined
                // jointly with the published tail so secrets spanning a
                // publish boundary are still detected before the bytes that
                // complete them become visible.
                acc.pending.push_str(&text);
                let holdback = self.secrets.max_value_len().saturating_sub(1);
                let mut window = acc.published_tail.clone();
                window.push_str(&acc.pending);
                if let Err(error) = self.scan_text(node, &window) {
                    acc.reject(error);
                    return Ok(());
                }
                let mut publish_len = acc.pending.len().saturating_sub(holdback);
                while publish_len > 0 && !acc.pending.is_char_boundary(publish_len) {
                    publish_len = publish_len.saturating_sub(1);
                }
                if publish_len == 0 {
                    return Ok(());
                }
                let publish = acc.pending[..publish_len].to_string();
                // Drain before I/O so a journal failure cannot double
                // publish the same bytes on retry.
                acc.pending.drain(..publish_len);
                self.publish_delta(node, provider, model, &publish, &mut acc.index)?;
                acc.published_tail.push_str(&publish);
                let trimmed = holdback_tail(acc.published_tail.as_str(), holdback);
                acc.published_tail = trimmed;
            }
            ChatStreamEvent::Completed {
                response: completed,
            } => {
                if acc.rejection.is_none()
                    && !self.secrets.is_empty()
                    && completed.stop != llm::StopReason::ModelContextWindowExceeded
                {
                    // Final gate: withheld suffix stays unpublished and visible
                    // prefixes were jointly verified, so nothing recoverable remains.
                    // Rejected completions still need accounting via the common path.
                    if self.scan_response(node, &completed).is_err() {
                        acc.response = Some(completed);
                        return Ok(());
                    }
                    if !acc.pending.is_empty() {
                        let mut window = acc.published_tail.clone();
                        window.push_str(&acc.pending);
                        if let Err(error) = self.scan_text(node, &window) {
                            acc.reject(error);
                            acc.response = Some(completed);
                            return Ok(());
                        }
                        let flush = std::mem::take(&mut acc.pending);
                        self.publish_delta(node, provider, model, &flush, &mut acc.index)?;
                        acc.published_tail.clear();
                    }
                }
                acc.response = Some(completed);
            }
        }
        Ok(())
    }

    fn publish_delta(
        &self,
        node: &NodeDef,
        provider: &str,
        model: &str,
        text: &str,
        index: &mut usize,
    ) -> Result<(), LlmError> {
        self.journal
            .event(
                "llm_delta",
                json!({
                    "node": node.id,
                    "provider": provider,
                    "model": model,
                    "index": *index,
                    "text": text,
                }),
            )
            .map_err(|error| LlmError::new(error.to_string()))?;
        *index = index.saturating_add(1);
        Ok(())
    }
}

/// Last `holdback` bytes of published text at a UTF-8 boundary, used as the
/// joint-scan window for boundary-spanning secrets.
fn holdback_tail(published: &str, holdback: usize) -> String {
    if published.len() <= holdback {
        return published.to_string();
    }
    let mut start = published.len() - holdback;
    while start < published.len() && !published.is_char_boundary(start) {
        start = start.saturating_add(1);
    }
    published[start..].to_string()
}

#[cfg(test)]
mod decision_tests {
    use super::*;
    use camino::Utf8PathBuf;
    use llm::{DecisionRequest, LlmRouter};

    struct Fixture {
        journal: JournalWriter,
        root: Utf8PathBuf,
        provider: Arc<dyn LlmProvider>,
        credential_env: String,
        secrets: SecretStore,
        node: NodeDef,
        model: ModelRef,
    }

    impl Fixture {
        fn new() -> Self {
            let id = uuid::Uuid::now_v7().simple().to_string().to_uppercase();
            let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
                .unwrap()
                .join(format!("decision-gateway-{id}"));
            let credential_env = format!("DECISION_MISSING_{id}");
            assert!(std::env::var_os(&credential_env).is_none());
            let provider = Arc::new(
                LlmRouter::parse_text(&format!(
                    r#"
[[provider]]
id = "decisions"
api = "system_one"
base_url = "https://example.invalid/v1"
api_key_env = "{credential_env}"
"#
                ))
                .unwrap(),
            );
            Self {
                journal: JournalWriter::create(&root.join("journal.jsonl"), id, false, None)
                    .unwrap(),
                root,
                provider,
                credential_env,
                secrets: SecretStore::from_values(BTreeMap::from([(
                    "generator".into(),
                    "generator-secret-value".into(),
                )])),
                node: serde_json::from_value(json!({"id": "decide", "type": "llm.decide"}))
                    .unwrap(),
                model: ModelRef {
                    provider: "decisions".into(),
                    model: "decision-model".into(),
                    input_cost_per_million_usd: Some(1.0),
                    cache_creation_input_cost_per_million_usd: None,
                    cache_read_input_cost_per_million_usd: None,
                    output_cost_per_million_usd: Some(1.0),
                    web_search_call_cost_usd: None,
                    cost_tiers: Vec::new(),
                },
            }
        }

        fn gateway(&self) -> LlmGateway<'_> {
            LlmGateway::new(
                self.provider.clone(),
                &self.secrets,
                &self.journal,
                CancellationToken::new(),
                LlmCostBudget {
                    max_tokens: Some(16),
                    max_cost_microusd: Some(32),
                    require_pricing: true,
                },
                vec![],
            )
        }

        fn request(&self) -> DecisionRequest {
            serde_json::from_value(json!({
                "provider": self.model.provider, "model": self.model.model,
                "state": {"ready": true},
                "questions": {"accept": {"type": "noul", "instructions": "Accept?"}}
            }))
            .unwrap()
        }

        fn assert_released(&self) {
            assert!(
                !reservations()
                    .lock()
                    .unwrap()
                    .contains_key(&run_id_of(&self.journal))
            );
        }

        fn assert_no_events(&self) {
            assert_eq!(
                std::fs::metadata(self.root.join("journal.jsonl"))
                    .unwrap()
                    .len(),
                0
            );
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.root).unwrap();
        }
    }

    #[tokio::test]
    async fn precancelled_decision_releases_reservation() {
        let fixture = Fixture::new();
        let gateway = fixture.gateway();
        gateway.cancellation.cancel();
        for _ in 0..2 {
            assert!(matches!(
                gateway
                    .decide(&fixture.node, fixture.request(), &fixture.model, 16)
                    .await,
                Err(StepError::Cancelled)
            ));
            fixture.assert_released();
        }
        fixture.assert_no_events();
    }

    #[tokio::test]
    async fn insufficient_run_tokens_reject_before_transport() {
        let fixture = Fixture::new();
        let mut gateway = fixture.gateway();
        gateway.budget.max_tokens = Some(15);
        assert!(matches!(
            gateway
                .decide(&fixture.node, fixture.request(), &fixture.model, 16)
                .await,
            Err(StepError::BudgetExceeded {
                resource: "tokens",
                used: 16,
                limit: 15
            })
        ));
        fixture.assert_no_events();
    }

    #[tokio::test]
    async fn unpriced_decision_refuses_cost_cap() {
        let fixture = Fixture::new();
        for (input, output) in [(None, None), (Some(1.0), None), (None, Some(1.0))] {
            let mut model = fixture.model.clone();
            model.input_cost_per_million_usd = input;
            model.output_cost_per_million_usd = output;
            let error = fixture
                .gateway()
                .decide(&fixture.node, fixture.request(), &model, 16)
                .await
                .unwrap_err();
            assert!(
                matches!(error, StepError::Failed { message, .. } if message.contains("pricing"))
            );
            fixture.assert_released();
        }
        fixture.assert_no_events();
    }

    #[tokio::test]
    async fn nonfinite_decision_prices_reject_before_transport() {
        let fixture = Fixture::new();
        for price in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            for input in [true, false] {
                let mut model = fixture.model.clone();
                if input {
                    model.input_cost_per_million_usd = Some(price);
                } else {
                    model.output_cost_per_million_usd = Some(price);
                }
                let error = fixture
                    .gateway()
                    .decide(&fixture.node, fixture.request(), &model, 16)
                    .await
                    .unwrap_err();
                let field = if input {
                    "input_cost_per_million_usd"
                } else {
                    "output_cost_per_million_usd"
                };
                assert!(
                    matches!(error, StepError::Failed { message, .. } if !message.contains(&fixture.credential_env)
                        && message.contains(field)
                        && message.contains("must be finite and non-negative"))
                );
                fixture.assert_released();
                fixture.assert_no_events();
            }
        }
    }

    #[tokio::test]
    async fn generator_secrets_reject_nested_state_keys_and_questions() {
        let fixture = Fixture::new();
        let secret = "generator-secret-value";
        for (pointer, value) in [
            ("/state", json!({"nested": [{"value": secret}]})),
            ("/state", json!({"nested": [{(secret): "safe"}]})),
            (
                "/questions/accept/instructions",
                json!({"nested": [secret]}),
            ),
            ("/questions/accept/instructions", json!({(secret): "safe"})),
            (
                "/questions",
                json!({(secret): {"type": "noul", "instructions": "Accept?"}}),
            ),
            (
                "/questions/accept",
                json!({"type": "noul", "instructions": "Accept?", "criteria": {"true": secret}}),
            ),
        ] {
            let mut value_request = serde_json::to_value(fixture.request()).unwrap();
            *value_request.pointer_mut(pointer).unwrap() = value;
            let request: DecisionRequest = serde_json::from_value(value_request).unwrap();
            request.validate().unwrap();
            let error = fixture
                .gateway()
                .decide(&fixture.node, request, &fixture.model, 16)
                .await
                .unwrap_err();
            assert!(matches!(error, StepError::Failed { message, .. }
                if message == "secret `generator` value was found in LLM context"));
            fixture.assert_released();
        }
        fixture.assert_no_events();
    }

    #[tokio::test]
    async fn provider_configuration_failures_release_shared_reservations() {
        let fixture = Fixture::new();
        let gateways = [fixture.gateway(), fixture.gateway()];
        for gateway in gateways.iter().cycle().take(4) {
            let error = gateway
                .decide(&fixture.node, fixture.request(), &fixture.model, 16)
                .await
                .unwrap_err();
            assert!(matches!(error, StepError::Failed { message, .. }
                if message.contains(&format!("set `{}` before running the generator", fixture.credential_env))));
            fixture.assert_released();
        }
        let budget = fixture.journal.state().budget;
        assert_eq!(
            (
                budget.tokens_input,
                budget.tokens_output,
                budget.cost_microusd
            ),
            (0, 0, 0)
        );
    }
}

#[cfg(test)]
mod budget_overflow_tests {
    use super::*;
    use camino::Utf8PathBuf;

    struct UnusedProvider;

    #[async_trait::async_trait]
    impl LlmProvider for UnusedProvider {
        fn id(&self) -> &str {
            "unused-budget-test"
        }

        fn capabilities(&self) -> llm::Capabilities {
            Default::default()
        }

        async fn complete(&self, _request: ChatRequest) -> Result<ChatResponse, LlmError> {
            unreachable!("budget accounting tests do not invoke the provider")
        }
    }

    #[test]
    fn settled_and_pending_budget_overflow_fail_closed() {
        let run_id = format!("budget-overflow-{}", uuid::Uuid::now_v7());
        let root = Utf8PathBuf::from_path_buf(
            std::env::temp_dir().join(format!("llm-{run_id}-{}", std::process::id())),
        )
        .expect("temporary path must be UTF-8");
        let journal = JournalWriter::create(&root.join("journal.jsonl"), &run_id, false, None)
            .expect("test journal should open");
        journal.state.lock().unwrap().run_id = Some(run_id.clone());
        let secrets = SecretStore::default();
        let gateway = LlmGateway::new(
            Arc::new(UnusedProvider),
            &secrets,
            &journal,
            CancellationToken::new(),
            LlmCostBudget {
                max_tokens: Some(u64::MAX),
                max_cost_microusd: Some(u64::MAX),
                require_pricing: false,
            },
            Vec::new(),
        );

        {
            let mut state = journal.state.lock().unwrap();
            state.budget.tokens_input = u64::MAX;
            state.budget.tokens_output = 1;
        }
        assert!(gateway.check_budget().is_err());

        journal.state.lock().unwrap().budget.tokens_output = 0;
        assert!(
            gateway
                .try_reserve(Some(PendingReservation {
                    tokens: 1,
                    cost_microusd: 0,
                    unresolved_cost_writes: 0,
                    unresolved_cost_poisoned: false,
                }))
                .is_err()
        );
        assert!(!reservations().lock().unwrap().contains_key(&run_id));
        journal.state.lock().unwrap().budget.tokens_input = 0;

        for (first, second) in [
            (
                PendingReservation {
                    tokens: u64::MAX,
                    cost_microusd: 0,
                    unresolved_cost_writes: 0,
                    unresolved_cost_poisoned: false,
                },
                PendingReservation {
                    tokens: 1,
                    cost_microusd: 0,
                    unresolved_cost_writes: 0,
                    unresolved_cost_poisoned: false,
                },
            ),
            (
                PendingReservation {
                    tokens: 0,
                    cost_microusd: u64::MAX,
                    unresolved_cost_writes: 0,
                    unresolved_cost_poisoned: false,
                },
                PendingReservation {
                    tokens: 0,
                    cost_microusd: 1,
                    unresolved_cost_writes: 0,
                    unresolved_cost_poisoned: false,
                },
            ),
        ] {
            gateway
                .try_reserve(Some(first.clone()))
                .expect("exactly representable cap is allowed");
            assert!(gateway.try_reserve(Some(second)).is_err());
            gateway.release_reservation(Some(first));
            assert!(!reservations().lock().unwrap().contains_key(&run_id));
        }

        drop(gateway);
        drop(journal);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn rejected_fallback_transfer_leaves_concurrent_reservations_intact() {
        let run_id = format!("transfer-reject-{}", uuid::Uuid::now_v7());
        let root = Utf8PathBuf::from_path_buf(
            std::env::temp_dir().join(format!("llm-{run_id}-{}", std::process::id())),
        )
        .expect("temporary path must be UTF-8");
        let journal = JournalWriter::create(&root.join("journal.jsonl"), &run_id, false, None)
            .expect("test journal should open");
        journal.state.lock().unwrap().run_id = Some(run_id.clone());
        let secrets = SecretStore::default();
        let mut gateway = LlmGateway::new(
            Arc::new(UnusedProvider),
            &secrets,
            &journal,
            CancellationToken::new(),
            LlmCostBudget {
                max_tokens: Some(90),
                max_cost_microusd: None,
                require_pricing: false,
            },
            Vec::new(),
        );

        let held = || PendingReservation {
            tokens: 40,
            cost_microusd: 0,
            unresolved_cost_writes: 0,
            unresolved_cost_poisoned: false,
        };
        let aggregate_tokens = || {
            reservations()
                .lock()
                .unwrap()
                .get(&run_id)
                .map(|entry| (entry.tokens, entry.cost_microusd))
        };

        // Two segments on the same run each hold 40 tokens (aggregate 80).
        gateway
            .try_reserve(Some(held()))
            .expect("first segment reserves");
        gateway
            .try_reserve(Some(held()))
            .expect("second segment reserves");
        assert_eq!(aggregate_tokens(), Some((80, 0)));
        let mut held_a = Some(held());
        let held_b = Some(held());

        // Segment A settles 20 tokens, then probes a 40-token fallback.
        // Transfer semantics exclude the held 40 from the projection, so
        // settled 20 + other 40 + next 40 = 100 exceeds the limit of 90.
        journal.state.lock().unwrap().budget.tokens_input = 20;
        let rejected = gateway.transfer_reservation(&mut held_a, Some(held()));
        assert!(
            matches!(
                rejected,
                Err(StepError::BudgetExceeded {
                    resource: "tokens",
                    used: 100,
                    limit: 90,
                })
            ),
            "transfer over budget must be rejected, got {rejected:?}"
        );
        // Rejection leaves the concurrent reservation byte-identical.
        assert_eq!(aggregate_tokens(), Some((80, 0)));
        assert!(
            matches!(
                &held_a,
                Some(held) if held.tokens == 40 && held.cost_microusd == 0
            ),
            "rejected transfer must leave the segment holding unchanged"
        );

        // The same transfer is admitted once the limit covers the projection.
        gateway.budget.max_tokens = Some(120);
        gateway
            .transfer_reservation(&mut held_a, Some(held()))
            .expect("transfer within budget is admitted");
        assert_eq!(aggregate_tokens(), Some((80, 0)));
        assert!(
            matches!(
                &held_a,
                Some(held) if held.tokens == 40 && held.cost_microusd == 0
            ),
            "admitted transfer replaces the segment holding"
        );

        // Normal release drains each segment exactly once.
        gateway.release_reservation(held_a);
        assert_eq!(aggregate_tokens(), Some((40, 0)));
        gateway.release_reservation(held_b);
        assert!(!reservations().lock().unwrap().contains_key(&run_id));

        drop(gateway);
        drop(journal);
        let _ = std::fs::remove_dir_all(root);
    }
}
