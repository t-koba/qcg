use crate::{JournalWriter, ResultExt, SecretStore, StepError};
use api::{LlmInferenceEventData, LlmInferenceOperation};
use contract::{ModelRef, NodeDef};
use llm::{
    ChatRequest, ChatResponse, ChatStreamEvent, LlmError, LlmErrorKind, LlmProvider, TokenUsage,
};
use policy::LlmCostBudget;
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio_util::sync::CancellationToken;

/// Step-owned fields on the final segment. Provider and accounting facts
/// always come from the gateway.
#[derive(Clone, Copy)]
pub enum CompletionContext<'a> {
    Attempt(usize),
    Turn { turn: usize, agent: Option<&'a str> },
    Repair,
}

/// Snapshot of the caller's allowance. Only known usage counts here; the
/// run-wide reservation and durable settlement remain independent.
#[derive(Clone, Copy)]
pub struct LocalTokenBudget<'a> {
    pub used: u64,
    pub allowed: u64,
    pub message: &'a str,
}

impl LocalTokenBudget<'_> {
    fn after(mut self, usage: &TokenUsage) -> Self {
        self.used = self
            .used
            .saturating_add(usage.input)
            .saturating_add(usage.output);
        self
    }

    pub fn admit(self, node: &NodeDef) -> Result<(), StepError> {
        if self.used < self.allowed {
            return Ok(());
        }
        Err(local_exhaustion(
            &node.id,
            self.message,
            ("tokens_total", self.used, self.allowed),
        ))
    }
}

pub fn local_exhaustion(node: &str, prefix: &str, facts: (&'static str, u64, u64)) -> StepError {
    let (resource, used, allowed) = facts;
    StepError::LocalResourceExhausted {
        node: node.into(),
        resource,
        used,
        allowed,
        message: if used == allowed {
            prefix.into()
        } else {
            format!("{prefix}: {used} > {allowed}")
        },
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

use super::reservations::{DecisionReservationGuard, PendingReservation, lock_reservations};
use super::retry::RetryTrace;
use super::types::{LLM_STREAM_CHANNEL_CAPACITY, LlmGateway};

pub(super) fn checked_budget_add(resource: &str, left: u64, right: u64) -> Result<u64, StepError> {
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
    /// Exact failed-route and failed-retry usage settled while reaching the
    /// successful response (including zero); local token ceilings count it
    /// alongside `response.usage`.
    pub failed_usage: TokenUsage,
}

/// A failed gateway completion plus whether fresh provider exposure
/// already happened.
///
/// A fresh response or stream delta confirms exposure even if the stream
/// disconnects, local settlement rejects the response, or a continuation
/// fails; so does validated positive input usage attached to a failed
/// attempt, which is the provider accounting for this request. Memo hits,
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

/// One reservation across a segment's routes. An enclosing parallel step
/// can abort a sibling without ever polling its cancellation token again.
/// Keep the evidence needed for synchronous settlement beside the hold.
struct ChatSegment<'a> {
    gateway: &'a LlmGateway<'a>,
    node: &'a NodeDef,
    request: &'a ChatRequest,
    routes: &'a [ModelRef],
    local: Option<LocalTokenBudget<'a>>,
    context: Option<CompletionContext<'a>>,
    received: &'a mut bool,
    failed_usage: TokenUsage,
    held: Mutex<Option<PendingReservation>>,
    active: Option<usize>,
    trace: RetryTrace,
    acc: StreamAccumulator,
}

impl Drop for ChatSegment<'_> {
    fn drop(&mut self) {
        let gateway = self.gateway;
        if let Some(attempt) = self.active.take() {
            let guarded = self.request.provider_web_search.is_some()
                && gateway
                    .provider
                    .hosted_search_dispatch_guard(&self.routes[attempt].provider);
            // Do not invent a charge for an unanswered ordinary request.
            // A buffered completion, observed retries or possible search must
            // reach the journal before another task can reuse this capacity.
            if self.acc.response.is_some()
                || guarded
                || self.acc.rejection.is_some()
                || !matches!(self.trace.failed_retry_tokens(), Ok(None))
            {
                self.acc.canceled = true;
                let result = self.acc.response.take().ok_or_else(|| LlmError {
                    kind: LlmErrorKind::Canceled,
                    unresolved_hosted_search: guarded,
                    ..Default::default()
                });
                let tracked = lock_reservations(gateway.journal).begin_unresolved_cost_write();
                let settled = gateway.settle_chat_route(self, attempt, result, None);
                // No caller remains to propagate a settlement error. Keep
                // admission closed if the write could not be confirmed.
                lock_reservations(gateway.journal).finish_unresolved_cost_write(
                    tracked,
                    matches!(settled, Err(StepError::Cancelled)),
                );
            }
        }
        gateway.release_reservation(
            *self
                .held
                .get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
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
        };
        self.try_reserve(Some(reservation))?;
        let _guard = DecisionReservationGuard {
            reservations: &self.journal.llm_reservations,
            reservation,
        };
        let trace = RetryTrace::default();
        // Retry admission mirrors chat: a same-route decision retry may start
        // only while the known failed usage stays within this call's total
        // ceiling and the run budget still covers the remaining allowance.
        // The held reservation already covers the whole ceiling, so admission
        // rechecks that projection (including parallel holds) without
        // mutating it; the actual failed charge replaces part of the held
        // worst case at settlement.
        let admission = trace.observer_with_admission(|_, _| {
            if self.cancellation.is_cancelled() {
                return Err(StepError::Cancelled);
            }
            let Some(failed) = trace
                .failed_retry_tokens()
                .map_err(|_| StepError::failed(&node.id, "LLM token accounting overflowed"))?
            else {
                return Ok(());
            };
            LocalTokenBudget {
                used: 0,
                allowed: tokens,
                message: "llm.decide token ceiling exhausted",
            }
            .after(&failed)
            .admit(node)?;
            if self.budget.max_tokens.is_none() && self.budget.max_cost_microusd.is_none() {
                return Ok(());
            }
            let failed_tokens =
                checked_budget_add("failed decision token usage", failed.input, failed.output)?;
            let remaining = tokens.saturating_sub(failed_tokens);
            let projected_cost = if self.budget.max_cost_microusd.is_some() {
                let failed_cost = self.cost_microusd(
                    node,
                    routes,
                    &model.provider,
                    &model.model,
                    &failed,
                    None,
                    None,
                )?;
                let worst_remaining = self.cost_microusd(
                    node,
                    routes,
                    &model.provider,
                    &model.model,
                    &TokenUsage {
                        input: remaining,
                        output: remaining,
                        ..TokenUsage::default()
                    },
                    None,
                    None,
                )?;
                checked_budget_add(
                    "projected decision cost",
                    failed_cost.microusd,
                    worst_remaining.microusd,
                )?
            } else {
                0
            };
            let reservations = lock_reservations(self.journal);
            let others = PendingReservation {
                tokens: reservations
                    .pending
                    .tokens
                    .saturating_sub(reservation.tokens),
                cost_microusd: reservations
                    .pending
                    .cost_microusd
                    .saturating_sub(reservation.cost_microusd),
            };
            self.check_pending_budget(
                &reservations,
                PendingReservation {
                    tokens: checked_budget_add(
                        "pending token reservations",
                        others.tokens,
                        tokens,
                    )?,
                    cost_microusd: checked_budget_add(
                        "pending cost reservations",
                        others.cost_microusd,
                        projected_cost,
                    )?,
                },
            )
        });
        let mut request_started = false;
        let (response, inference) = timed_route(LlmInferenceOperation::Decision, async {
            tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => {
                    let mut error = LlmError {
                        kind: LlmErrorKind::Canceled,
                        message: "LLM decision canceled".into(),
                        ..Default::default()
                    };
                    if !request_started {
                        error.facts.dispatch = llm::RequestDispatch::NotSent;
                    }
                    Err(error)
                },
                result = async {
                    request_started = true;
                    self.provider.decide_observed(request.clone(), admission).await
                } => result,
            }
        })
        .await;
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                let inference = inference.filter(|_| trace.proves_dispatch(&error));
                let attempt_usages = trace.attempt_usages();
                let error = trace.finish_error(self.provider.as_ref(), error, false);
                if error.kind == LlmErrorKind::Canceled
                    && error.facts.dispatch == llm::RequestDispatch::NotSent
                    && error.failed_usage.is_none()
                    && attempt_usages.is_empty()
                    && !trace.has_unreported_usage()
                    && !error.unresolved_hosted_search
                {
                    if let Some(admission_error) = trace.take_admission_error() {
                        return Err(admission_error);
                    }
                    return Err(StepError::Cancelled);
                }
                let usage_unreported = trace.has_unreported_usage()
                    || (error.facts.dispatch != llm::RequestDispatch::NotSent
                        && error
                            .failed_usage
                            .as_deref()
                            .is_none_or(|usage| usage.ordinary_input().is_err()));
                self.settle_route_failure(
                    node,
                    routes,
                    0,
                    &error,
                    false,
                    usage_unreported,
                    inference,
                    None,
                    &attempt_usages,
                )?;
                if let Some(admission_error) = trace.take_admission_error() {
                    return Err(admission_error);
                }
                if error.kind == LlmErrorKind::Canceled {
                    return Err(StepError::Cancelled);
                }
                return Err(error).step_err(&node.id);
            }
        };
        let usage = response.token_usage();
        // Failed same-route attempts that reported usage are settled with the
        // successful reply, exactly as on the chat path: their tokens count
        // toward this call's total ceiling and the run budget, priced per
        // attempt, instead of vanishing behind the final response.
        let failed_retry_tokens = match trace.failed_retry_tokens() {
            Ok(usage) => usage,
            Err(()) => {
                self.record_unrepresentable_retry_usage(node, &model.provider, &model.model)?;
                return Err(StepError::failed(
                    &node.id,
                    "failed retry token usage cannot be represented in the run budget",
                ));
            }
        };
        let total_call_usage = match &failed_retry_tokens {
            Some(failed) => match usage.checked_add(failed) {
                Ok(total) => total,
                Err(_) => {
                    self.record_unrepresentable_retry_usage(node, &model.provider, &model.model)?;
                    return Err(StepError::failed(
                        &node.id,
                        "successful and failed retry token usage cannot be represented in the run budget",
                    ));
                }
            },
            None => usage.clone(),
        };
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
                self.record_unrepresentable_liability(
                    node,
                    &model.provider,
                    &model.model,
                    &total_call_usage,
                )?;
                return Err(error);
            }
        };
        let retry_attempt_usages = trace.attempt_usages();
        let mut retry_cost = if retry_attempt_usages.is_empty() {
            None
        } else {
            Some(0_u64)
        };
        let mut retry_cost_estimated = false;
        for attempt_usage in &retry_attempt_usages {
            match self.cost_microusd(
                node,
                routes,
                &model.provider,
                &model.model,
                attempt_usage,
                None,
                None,
            ) {
                Ok(attempt_cost) => {
                    retry_cost_estimated |= attempt_cost.estimated;
                    let Some(total) =
                        retry_cost.and_then(|total| total.checked_add(attempt_cost.microusd))
                    else {
                        self.record_unrepresentable_liability(
                            node,
                            &model.provider,
                            &model.model,
                            &total_call_usage,
                        )?;
                        return Err(StepError::failed(
                            &node.id,
                            "failed retry cost is not representable in microusd",
                        ));
                    };
                    retry_cost = Some(total);
                }
                Err(super::cost::CostError::Invalid(_)) => {
                    retry_cost = None;
                    retry_cost_estimated = false;
                    break;
                }
                Err(super::cost::CostError::Unrepresentable(error)) => {
                    self.record_unrepresentable_liability(
                        node,
                        &model.provider,
                        &model.model,
                        &total_call_usage,
                    )?;
                    return Err(error);
                }
            }
        }
        let mut decision_event = json!({
            "node": node.id, "provider": model.provider, "model": model.model,
            "max_tokens": max_tokens, "tokens": usage, "cost_microusd": settled.microusd,
            "retry_decisions": trace.decisions(), "inference": inference
        });
        if settled.estimated || retry_cost_estimated || trace.has_unreported_usage() {
            decision_event["cost_estimated"] = json!(true);
        }
        if let Some(cost) = retry_cost {
            decision_event["failed_retry_cost_microusd"] = json!(cost);
        }
        if let Some(failed) = failed_retry_tokens {
            decision_event["failed_retry_tokens"] = json!(failed);
        }
        self.journal
            .event("llm_call", decision_event)
            .step_err(&node.id)?;
        let used = checked_budget_add(
            "completion token usage",
            total_call_usage.input,
            total_call_usage.output,
        )?;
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

    pub async fn complete(
        &self,
        node: &NodeDef,
        request: ChatRequest,
        routes: &[ModelRef],
    ) -> Result<ChatResponse, StepError> {
        self.complete_with_reuse(node, request, routes)
            .await
            .map(|outcome| outcome.response)
    }

    /// Like [`Self::complete`], but also reports whether the response was
    /// served from the reuse memo. Memo hits return before estimated
    /// token/cost admission and before any provider dispatch, so `reused`
    /// is exactly the "no new provider exposure" signal: true means no
    /// provider call happened for any segment of this completion.
    pub async fn complete_with_reuse(
        &self,
        node: &NodeDef,
        request: ChatRequest,
        routes: &[ModelRef],
    ) -> Result<CompletionOutcome, StepError> {
        self.complete_with_reuse_and_exposure(node, request, routes, None, None)
            .await
            .map_err(|failure| failure.error)
    }

    /// Like [`Self::complete_with_reuse`], but also reports fresh response
    /// evidence across all segments on failure. See [`CompletionFailure`].
    pub async fn complete_with_reuse_and_exposure(
        &self,
        node: &NodeDef,
        request: ChatRequest,
        routes: &[ModelRef],
        mut local: Option<LocalTokenBudget<'_>>,
        context: Option<CompletionContext<'_>>,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        // Settle and memoize each Messages segment before dispatching the next.
        // A resume consumes the same receipts rather than repeating completed searches.
        let mut accumulated: Option<ChatResponse> = None;
        let mut reused_all = true;
        let mut failed_usage = TokenUsage::default();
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
        // Every fallible exit below carries the exposure observed so far:
        // a failure can also surface while pinning the continuation route
        // or merging a received segment, after the provider definitely
        // received the prompt.
        loop {
            let mut received = false;
            let segment_result = self
                .complete_segment(
                    node,
                    &request,
                    pinned_route.as_ref().map_or(routes, std::slice::from_ref),
                    local,
                    continuation || pinned_route.is_some(),
                    context,
                    &mut received,
                )
                .await;
            // Preserve partial stream output and pre-settlement receipt on error.
            fresh_segment_received |= received;
            let (next, reused, segment_failed) =
                segment_result.map_err(|error| CompletionFailure {
                    error,
                    fresh_segment_received,
                })?;
            failed_usage =
                failed_usage
                    .checked_add(&segment_failed)
                    .map_err(|_| CompletionFailure {
                        error: StepError::failed(&node.id, "LLM token accounting overflowed"),
                        fresh_segment_received,
                    })?;
            // A memo hit replays an already-recorded exposure without
            // dispatching, so only a fresh segment marks exposure. `received`
            // above already covers the fresh-segment case, including
            // received-but-settlement-failed segments that never reach here.
            fresh_segment_received |= !reused;
            reused_all &= reused;
            let paused = next.stop == llm::StopReason::PauseTurn;
            if paused {
                local = local.map(|limit| limit.after(&segment_failed).after(&next.usage));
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
    async fn complete_segment(
        &self,
        node: &NodeDef,
        request: &ChatRequest,
        routes: &[ModelRef],
        local: Option<LocalTokenBudget<'_>>,
        continuation: bool,
        context: Option<CompletionContext<'_>>,
        received: &mut bool,
    ) -> Result<(ChatResponse, bool, TokenUsage), StepError> {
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
        let complete_result = self
            .complete_inner(node, request, routes, local, context, received)
            .await;
        if let (Some(digest), Ok((response, failed_usage))) = (&digest, &complete_result) {
            let continuation = continuation
                || response.stop == llm::StopReason::PauseTurn
                || (request.provider_web_search.is_some()
                    && self
                        .provider
                        .hosted_search_dispatch_guard(&request.provider)
                    && response.stop == llm::StopReason::ToolUse);
            if let Err(error) =
                self.record_response(node, digest, response, failed_usage, None, continuation)
            {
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
        complete_result.map(|(response, failed_usage)| (response, false, failed_usage))
    }

    async fn complete_inner(
        &self,
        node: &NodeDef,
        request: &ChatRequest,
        routes: &[ModelRef],
        local: Option<LocalTokenBudget<'_>>,
        context: Option<CompletionContext<'_>>,
        received: &mut bool,
    ) -> Result<(ChatResponse, TokenUsage), StepError> {
        if routes
            .first()
            .is_none_or(|route| route.provider != request.provider || route.model != request.model)
        {
            return Err(StepError::failed(
                &node.id,
                "LLM route policy does not start with the request model",
            ));
        }
        let mut segment = ChatSegment {
            gateway: self,
            node,
            request,
            routes,
            local,
            context,
            received,
            failed_usage: TokenUsage::default(),
            held: Mutex::default(),
            active: None,
            trace: RetryTrace::default(),
            acc: StreamAccumulator::default(),
        };
        for (attempt, route) in routes.iter().enumerate() {
            let route_limit = local.map(|limit| limit.after(&segment.failed_usage));
            if let Some(limit) = route_limit {
                limit.admit(node)?;
            }
            let provider = &route.provider;
            let model = &route.model;
            let mut routed_request = request.clone();
            if attempt > 0 {
                routed_request.provider.clone_from(provider);
                routed_request.model.clone_from(model);
                self.scan_request(node, &routed_request)?;
            }
            // Replace the segment estimate at each route's own rates, even
            // when the previous attempt reported no usage. Any known charges
            // from that route have already settled into the journal.
            let estimate = self.estimate_reservation(node, &routed_request, routes)?;
            self.transfer_reservation(
                segment
                    .held
                    .get_mut()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
                estimate,
            )?;
            let trace = &segment.trace;
            let validation = if attempt == 0 {
                Ok(())
            } else {
                llm::validate_route_capabilities(self.provider.as_ref(), &routed_request)
            };
            let (result, inference) = match validation {
                Ok(()) => {
                    segment.active = Some(attempt);
                    let admission_request = routed_request.clone();
                    let admission = trace.observer_with_admission(|_, usage| {
                        // A zero-delay retry may start within the same poll.
                        if self.cancellation.is_cancelled() {
                            return Err(StepError::Cancelled);
                        }
                        if let Some(limit) = route_limit {
                            let retries = trace.failed_retry_tokens().map_err(|_| {
                                StepError::failed(&node.id, "LLM token accounting overflowed")
                            })?;
                            if let Some(total) = retries {
                                limit.after(&total).admit(node)?;
                            }
                        }
                        let observed = usage
                            .map(|usage| {
                                self.retry_usage_reservation(
                                    node,
                                    routes,
                                    &admission_request,
                                    usage,
                                )
                            })
                            .transpose()?
                            .flatten()
                            .unwrap_or_default();
                        let mut held = segment
                            .held
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        self.add_retry_usage_reservation(&mut held, observed)
                    });
                    timed_route(
                        LlmInferenceOperation::Chat,
                        self.complete_route(node, routed_request, admission, &mut segment.acc),
                    )
                    .await
                }
                Err(mut error) => {
                    // This validation path precedes any provider poll, so its
                    // dispatch fact is known-not-sent rather than unknown.
                    error.facts.dispatch = llm::RequestDispatch::NotSent;
                    (Err(error), None)
                }
            };
            segment.active = None;
            if let Some(completion) =
                self.settle_chat_route(&mut segment, attempt, result, inference)?
            {
                return Ok(completion);
            }
        }
        Err(StepError::failed(&node.id, "no LLM route was available"))
    }

    /// None selects a fallback. No await separates receipt and settlement.
    fn settle_chat_route(
        &self,
        segment: &mut ChatSegment<'_>,
        attempt: usize,
        result: Result<ChatResponse, LlmError>,
        inference: Option<LlmInferenceEventData>,
    ) -> Result<Option<(ChatResponse, TokenUsage)>, StepError> {
        let node = segment.node;
        let request = segment.request;
        let routes = segment.routes;
        let provider = &routes[attempt].provider;
        let model = &routes[attempt].model;
        let trace = &segment.trace;
        let acc = std::mem::take(&mut segment.acc);
        let received = &mut *segment.received;
        let failed_usage = &mut segment.failed_usage;
        let mut response = match result {
            Ok(response) => response,
            Err(mut error) => {
                // Only TextDelta and Completed reach record_stream_event;
                // dispatch alone can establish timing, not exposure.
                *received |= acc.provider_event_seen;
                let canceled = error.kind == LlmErrorKind::Canceled;
                let usage = error
                    .failed_usage
                    .take()
                    .filter(|usage| usage.ordinary_input().is_ok());
                let usage_unreported = trace.has_unreported_usage()
                    || ((error.facts.dispatch != llm::RequestDispatch::NotSent
                        || acc.provider_event_seen)
                        && usage.is_none());
                // Cancellation can discard the router result. A missing
                // aggregate can also mean the terminal attempt overflowed
                // the total. Recover all observations, not just retries.
                let attempt_usages = trace.attempt_usages();
                let usage = if usage.is_none()
                    && let Some((first, rest)) = attempt_usages.split_first()
                {
                    let Ok(total) = rest
                        .iter()
                        .try_fold(first.clone(), |sum, u| sum.checked_add(u))
                    else {
                        self.record_unrepresentable_retry_usage(node, provider, model)?;
                        return Err(StepError::failed(
                            &node.id,
                            "failed retry token usage cannot be represented in the run budget",
                        ));
                    };
                    Some(Box::new(total))
                } else {
                    usage
                };
                *received |= usage.as_ref().is_some_and(|usage| usage.input > 0);
                let unknown_search = error.unresolved_hosted_search
                    || (acc.rejection.is_some() && request.provider_web_search.is_some());
                let inference = inference.filter(|_| {
                    acc.provider_event_seen || usage.is_some() || trace.proves_dispatch(&error)
                });
                let mut error = acc.rejection.unwrap_or(error);
                error.failed_usage = usage;
                let error = trace.finish_error(self.provider.as_ref(), error, request.stream);
                let admission_error = trace.take_admission_error();
                let fallback = self.settle_route_failure(
                    node,
                    routes,
                    attempt,
                    &error,
                    unknown_search,
                    usage_unreported,
                    inference,
                    request.cache_retention,
                    &attempt_usages,
                )?;
                if let Some(usage) = error.failed_usage.as_deref() {
                    *failed_usage = failed_usage.checked_add(usage).map_err(|_| {
                        StepError::failed(&node.id, "LLM token accounting overflowed")
                    })?;
                }
                if let Some(error) = admission_error {
                    return Err(error);
                }
                if canceled {
                    return Err(StepError::Cancelled);
                }
                if !fallback {
                    return Err(error).step_err(&node.id);
                }
                segment.trace = RetryTrace::default();
                return Ok(None);
            }
        };
        let rejection = acc.rejection;
        let canceled = acc.canceled;
        let context = segment.context;
        let local = segment.local;
        // Receipt boundary: a fresh provider segment response has arrived.
        // Everything below is local settlement (journaling, scan, pricing
        // and post-usage budget enforcement) and must not erase exposure.
        *received = true;
        let usage = response.usage.clone();
        let retry_attempt_usages = trace.attempt_usages();
        let failed_retry_tokens = match trace.failed_retry_tokens() {
            Ok(usage) => usage,
            Err(()) => {
                self.record_unrepresentable_retry_usage(node, provider, model)?;
                return Err(StepError::failed(
                    &node.id,
                    "failed retry token usage cannot be represented in the run budget",
                ));
            }
        };
        let total_failed_usage = if let Some(retry_usage) = &failed_retry_tokens {
            match failed_usage.checked_add(retry_usage) {
                Ok(total) => total,
                Err(_) => {
                    self.record_unrepresentable_retry_usage(node, provider, model)?;
                    return Err(StepError::failed(
                        &node.id,
                        "failed retry token usage cannot be represented in the run budget",
                    ));
                }
            }
        } else {
            failed_usage.clone()
        };
        let total_call_usage = if let Some(retry_usage) = &failed_retry_tokens {
            match usage.checked_add(retry_usage) {
                Ok(total) => total,
                Err(_) => {
                    self.record_unrepresentable_retry_usage(node, provider, model)?;
                    return Err(StepError::failed(
                        &node.id,
                        "successful and failed retry token usage cannot be represented in the run budget",
                    ));
                }
            }
        } else {
            usage.clone()
        };
        // A requested search remains visible even if the provider omitted usage.
        let web_search = response.web_search.clone().or_else(|| {
            request
                .provider_web_search
                .as_ref()
                .map(|_| Default::default())
        });
        let web_search_calls = web_search.as_ref().and_then(|outcome| outcome.calls);
        let search_cost = self.web_search_cost_microusd(routes, provider, model, web_search_calls);
        let settled = match self.cost_microusd(
            node,
            routes,
            provider,
            model,
            &usage,
            request.cache_retention,
            web_search_calls,
        ) {
            Ok(settled) => settled,
            Err(super::cost::CostError::Invalid(error)) => return Err(error),
            Err(super::cost::CostError::Unrepresentable(error)) => {
                self.record_unrepresentable_liability(node, provider, model, &total_call_usage)?;
                return Err(error);
            }
        };
        let mut retry_cost = if retry_attempt_usages.is_empty() {
            None
        } else {
            Some(0_u64)
        };
        let mut retry_cost_estimated = false;
        for attempt_usage in &retry_attempt_usages {
            match self.cost_microusd(
                node,
                routes,
                provider,
                model,
                attempt_usage,
                request.cache_retention,
                None,
            ) {
                Ok(attempt_cost) => {
                    retry_cost_estimated |= attempt_cost.estimated;
                    let Some(total) =
                        retry_cost.and_then(|total| total.checked_add(attempt_cost.microusd))
                    else {
                        self.record_unrepresentable_liability(
                            node,
                            provider,
                            model,
                            &total_call_usage,
                        )?;
                        return Err(StepError::failed(
                            &node.id,
                            "failed retry cost is not representable in microusd",
                        ));
                    };
                    retry_cost = Some(total);
                }
                Err(super::cost::CostError::Invalid(_)) => {
                    retry_cost = None;
                    retry_cost_estimated = false;
                    break;
                }
                Err(super::cost::CostError::Unrepresentable(error)) => {
                    self.record_unrepresentable_liability(
                        node,
                        provider,
                        model,
                        &total_call_usage,
                    )?;
                    return Err(error);
                }
            }
        }
        let mut event = json!({
            "node": node.id,
            "provider": provider,
            "model": model,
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
        if settled.estimated || retry_cost_estimated || trace.has_unreported_usage() {
            event["cost_estimated"] = json!(true);
        }
        if let Some(cost) = retry_cost {
            event["failed_retry_cost_microusd"] = json!(cost);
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
        if response.stop != llm::StopReason::PauseTurn
            && let Some(context) = context
        {
            match context {
                CompletionContext::Attempt(attempt) => event["attempt"] = json!(attempt),
                CompletionContext::Turn { turn, agent } => {
                    event["turn"] = json!(turn);
                    if let Some(agent) = agent {
                        event["agent"] = json!(agent);
                    }
                }
                CompletionContext::Repair => event["repair"] = json!(true),
            }
        }
        if let Some(limit) = local {
            let settled_limit = limit.after(&total_failed_usage).after(&usage);
            event["tokens_total"] = json!(settled_limit.used);
            event["max_tokens_total"] = json!(settled_limit.allowed);
        }
        event["retry_decisions"] = json!(trace.decisions());
        if let Some(usage) = failed_retry_tokens {
            event["failed_retry_tokens"] = json!(usage);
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
            response.coalesce_text();
            self.scan_response(node, &response)?;
        }
        if self.budget.require_pricing && web_search.is_some() && search_cost.is_none() {
            let detail = web_search_calls.map_or(
                "unknown billable hosted search usage",
                |_| "billable hosted search units without a `web_search_call_cost_usd` price",
            );
            return Err(StepError::failed(
                &node.id,
                format!("model `{provider}/{model}` has {detail} for the run cost budget"),
            ));
        }
        self.check_budget()?;
        if response.stop == llm::StopReason::ModelContextWindowExceeded {
            return Err(StepError::ProviderContextExhausted {
                node: node.id.clone(),
            });
        }
        Ok(Some((response, total_failed_usage)))
    }

    fn retry_usage_reservation(
        &self,
        node: &NodeDef,
        routes: &[ModelRef],
        request: &ChatRequest,
        usage: &TokenUsage,
    ) -> Result<Option<PendingReservation>, StepError> {
        if self.budget.max_tokens.is_none() && self.budget.max_cost_microusd.is_none() {
            return Ok(None);
        }
        let tokens = if self.budget.max_tokens.is_some() {
            checked_budget_add("retry token usage", usage.input, usage.output)?
        } else {
            0
        };
        let cost_microusd = if self.budget.max_cost_microusd.is_some() {
            match self.cost_microusd(
                node,
                routes,
                &request.provider,
                &request.model,
                usage,
                request.cache_retention,
                None,
            ) {
                Ok(settled) => settled.microusd,
                Err(
                    super::cost::CostError::Invalid(error)
                    | super::cost::CostError::Unrepresentable(error),
                ) => return Err(error),
            }
        } else {
            0
        };
        Ok(Some(PendingReservation {
            tokens,
            cost_microusd,
        }))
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

    pub(super) fn check_budget_values(&self, tokens: u64, cost: u64) -> Result<(), StepError> {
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
    fn settle_route_failure(
        &self,
        node: &NodeDef,
        routes: &[ModelRef],
        index: usize,
        error: &LlmError,
        unknown_search: bool,
        usage_unreported: bool,
        inference: Option<LlmInferenceEventData>,
        retention: Option<llm::CacheRetention>,
        attempt_usages: &[llm::TokenUsage],
    ) -> Result<bool, StepError> {
        let route = &routes[index];
        let attempt = index + 1;
        // Journal the same selection that goes to admission. Its dispatch
        // cannot be known until after this attempt's charges settle.
        let fallback = attempt < routes.len() && error.allows_next_route();
        let mut event = json!({
            "node": node.id,
            "provider": route.provider,
            "model": route.model,
            "attempt": attempt,
            "fallback_index": index,
            "routes_total": routes.len(),
            "kind": error.kind,
            "retry_decisions": error.decisions,
            "fallback_taken": fallback,
        });
        if let Some(inference) = inference {
            event["inference"] = json!(inference);
        }
        if usage_unreported {
            event["cost_estimated"] = json!(true);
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
        if let Some(tokens) = &error.failed_usage {
            let aggregate: TokenUsage = (**tokens).clone();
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
            let tracked = lock_reservations(self.journal).begin_unresolved_cost_write();
            let liability_result = self.write_unresolved_liability_event(
                node,
                &route.provider,
                &route.model,
                &aggregate,
                "actual_cost_unrepresentable",
                unknown_search,
            );
            let liability_durable = liability_result.is_ok();
            if let Err(error) = liability_result {
                lock_reservations(self.journal).finish_unresolved_cost_write(tracked, false);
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
            lock_reservations(self.journal)
                .finish_unresolved_cost_write(tracked, liability_durable);
            route_result?;
            return Ok(fallback);
        }
        // Ordinary failures with no possible dispatch remain optional audit
        // records. Usage-bearing charges, unresolved search and uncertain
        // provider usage must survive audit filtering and replay.
        if unknown_search
            || event.get("tokens").is_some()
            || event["cost_estimated"].as_bool() == Some(true)
        {
            self.journal.durable_event("llm_route_failed", event)
        } else {
            self.journal.event("llm_route_failed", event)
        }
        .step_err(&node.id)?;
        Ok(fallback)
    }

    async fn run_chat_transport<T>(
        &self,
        guarded_search: bool,
        operation: impl Future<Output = Result<T, LlmError>>,
    ) -> Result<T, LlmError> {
        // Before the first poll we can prove the provider never received the
        // request. After that, cancellation alone cannot rule out a charge.
        let mut started = false;
        tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => {}
            result = async {
                started = true;
                operation.await
            } => return result,
        }
        let mut error = LlmError {
            message: "LLM call canceled".into(),
            kind: LlmErrorKind::Canceled,
            unresolved_hosted_search: started && guarded_search,
            ..Default::default()
        };
        if !started {
            error.facts.dispatch = llm::RequestDispatch::NotSent;
        }
        Err(error)
    }

    async fn complete_route(
        &self,
        node: &NodeDef,
        request: ChatRequest,
        observer: llm::RetryAdmission<'_>,
        acc: &mut StreamAccumulator,
    ) -> Result<ChatResponse, LlmError> {
        let guarded_search = request.provider_web_search.is_some()
            && self
                .provider
                .hosted_search_dispatch_guard(&request.provider);
        if !request.stream {
            return self
                .run_chat_transport(
                    guarded_search,
                    self.provider.complete_observed(request, observer),
                )
                .await;
        }
        let provider_id = request.provider.clone();
        let model_id = request.model.clone();
        let (events, mut receiver) = tokio::sync::mpsc::channel(LLM_STREAM_CHANNEL_CAPACITY);
        let mut events = events.into();
        let stream = self.run_chat_transport(
            guarded_search,
            self.provider
                .stream_observed(request, &mut events, observer),
        );
        tokio::pin!(stream);
        let record = |event, acc: &mut StreamAccumulator| {
            self.record_stream_event(node, &provider_id, &model_id, event, acc)
        };
        let result = loop {
            tokio::select! {
                biased;
                result = &mut stream => break result,
                Some(event) = receiver.recv() => record(event, acc)?,
            }
        };
        // A completion can already be buffered when cancellation or a
        // terminal failure wins. Settle it before surfacing a rejection.
        while let Ok(event) = receiver.try_recv() {
            record(event, acc)?;
        }
        let canceled = result
            .as_ref()
            .is_err_and(|error| error.kind == LlmErrorKind::Canceled);
        if (canceled || acc.rejection.is_some())
            && let Some(response) = acc.response.take()
        {
            acc.canceled = canceled;
            return Ok(response);
        }
        if let Err(error) = result {
            if !canceled && acc.index > 0 {
                return Err(LlmError {
                    message: format!(
                        "LLM stream failed after {} emitted deltas; route fallback is unsafe: {error}",
                        acc.index
                    ),
                    kind: LlmErrorKind::PartialStream,
                    facts: error.facts,
                    failed_usage: error.failed_usage,
                    unresolved_hosted_search: error.unresolved_hosted_search,
                    ..Default::default()
                });
            }
            return Err(error);
        }
        acc.response
            .take()
            .ok_or_else(|| LlmError::new("LLM stream ended without a completed response"))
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
                response: mut completed,
            } => {
                if acc.rejection.is_none()
                    && !self.secrets.is_empty()
                    && completed.stop != llm::StopReason::ModelContextWindowExceeded
                {
                    // Final gate: withheld suffix stays unpublished and visible
                    // prefixes were jointly verified, so nothing recoverable remains.
                    // Rejected completions still need accounting via the common path.
                    completed.coalesce_text();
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
    use std::collections::BTreeMap;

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
            let reservations = self.journal.llm_reservations.lock().unwrap();
            assert_eq!(reservations.pending.tokens, 0);
            assert_eq!(reservations.pending.cost_microusd, 0);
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
        assert!(matches!(
            gateway
                .decide(&fixture.node, fixture.request(), &fixture.model, 16)
                .await,
            Err(StepError::Cancelled)
        ));
        fixture.assert_released();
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
                let expected = format!(
                    "model `{}/{}` {field} must be finite and non-negative",
                    fixture.model.provider, fixture.model.model
                );
                assert!(matches!(error, StepError::Failed { message, .. } if message == expected));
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
        for gateway in &gateways {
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

    fn assert_overflow(result: Result<(), StepError>, resource: &str) {
        let expected = format!("{resource} accounting overflowed; refusing further spend");
        match &result {
            Err(StepError::Failed { message, .. }) => assert_eq!(message, &expected),
            other => panic!("expected `{resource}` overflow refusal, got {other:?}"),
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
        assert_overflow(gateway.check_budget(), "settled token usage");

        journal.state.lock().unwrap().budget.tokens_output = 0;
        assert_overflow(
            gateway.try_reserve(Some(PendingReservation {
                tokens: 1,
                cost_microusd: 0,
            })),
            "projected token usage",
        );
        let pending = || {
            let reservations = journal.llm_reservations.lock().unwrap();
            (
                reservations.pending.tokens,
                reservations.pending.cost_microusd,
            )
        };
        assert_eq!(pending(), (0, 0));
        journal.state.lock().unwrap().budget.tokens_input = 0;

        for (first, second, resource) in [
            (
                PendingReservation {
                    tokens: u64::MAX,
                    cost_microusd: 0,
                },
                PendingReservation {
                    tokens: 1,
                    cost_microusd: 0,
                },
                "pending token reservations",
            ),
            (
                PendingReservation {
                    tokens: 0,
                    cost_microusd: u64::MAX,
                },
                PendingReservation {
                    tokens: 0,
                    cost_microusd: 1,
                },
                "pending cost reservations",
            ),
        ] {
            gateway
                .try_reserve(Some(first))
                .expect("exactly representable cap is allowed");
            assert_overflow(gateway.try_reserve(Some(second)), resource);
            gateway.release_reservation(Some(first));
            assert_eq!(pending(), (0, 0));
        }

        drop(gateway);
        drop(journal);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn fallback_transfer_keeps_exact_reservation_accounting() {
        let run_id = format!("transfer-reject-{}", uuid::Uuid::now_v7());
        let root = Utf8PathBuf::from_path_buf(
            std::env::temp_dir().join(format!("llm-{run_id}-{}", std::process::id())),
        )
        .expect("temporary path must be UTF-8");
        let journal = JournalWriter::create(&root.join("journal.jsonl"), &run_id, false, None)
            .expect("test journal should open");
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
        };
        let aggregate_tokens = || {
            let pending = journal.llm_reservations.lock().unwrap().pending;
            (pending.tokens, pending.cost_microusd)
        };

        // Two segments on the same run each hold 40 tokens (aggregate 80).
        gateway
            .try_reserve(Some(held()))
            .expect("first segment reserves");
        gateway
            .try_reserve(Some(held()))
            .expect("second segment reserves");
        let mut held_a = Some(held());
        let held_b = Some(held());

        // Segment A settles 20 tokens, then probes a 50-token fallback.
        // Transfer semantics exclude the held 40 from the projection, so
        // settled 20 + other 40 + next 50 = 110 exceeds the limit of 90.
        let fallback = PendingReservation {
            tokens: 50,
            cost_microusd: 0,
        };
        journal.state.lock().unwrap().budget.tokens_input = 20;
        let rejected = gateway.transfer_reservation(&mut held_a, Some(fallback));
        assert!(
            matches!(
                rejected,
                Err(StepError::BudgetExceeded {
                    resource: "tokens",
                    used: 110,
                    limit: 90,
                })
            ),
            "transfer over budget must be rejected, got {rejected:?}"
        );
        // Rejection leaves the concurrent reservation byte-identical.
        assert_eq!(aggregate_tokens(), (80, 0));
        assert!(
            matches!(
                &held_a,
                Some(held) if held.tokens == 40 && held.cost_microusd == 0
            ),
            "rejected transfer must leave the segment holding unchanged"
        );

        // The same transfer is admitted once the limit covers the projection,
        // and the segment now holds the fallback estimate instead of its own.
        gateway.budget.max_tokens = Some(120);
        gateway
            .transfer_reservation(&mut held_a, Some(fallback))
            .expect("transfer within budget is admitted");
        assert_eq!(aggregate_tokens(), (90, 0));
        assert!(
            matches!(
                &held_a,
                Some(held) if held.tokens == 50 && held.cost_microusd == 0
            ),
            "admitted transfer replaces the segment holding"
        );

        // Normal release drains each segment exactly once.
        gateway.release_reservation(held_a);
        assert_eq!(aggregate_tokens(), (40, 0));
        gateway.release_reservation(held_b);
        assert_eq!(aggregate_tokens(), (0, 0));

        drop(gateway);
        drop(journal);
        let _ = std::fs::remove_dir_all(root);
    }
}
