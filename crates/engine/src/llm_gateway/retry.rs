use crate::StepError;
use llm::{LlmError, LlmProvider, RetryAction, RetryAdmission, RetryDecision, TokenUsage};
use std::sync::{Arc, Mutex};

/// Per-call, bounded by the provider attempt limits; never stores messages,
/// request data, or credentials. Shared only with the synchronous observer.
#[derive(Default)]
pub(super) struct RetryTrace(Arc<Mutex<Observations>>);

struct Observations {
    decisions: Vec<RetryDecision>,
    failed_retry_tokens: Result<Option<TokenUsage>, ()>,
    attempt_usages: Vec<TokenUsage>,
    unreported_usage: bool,
    admission_error: Option<StepError>,
}

impl Default for Observations {
    fn default() -> Self {
        Self {
            decisions: Vec::new(),
            failed_retry_tokens: Ok(None),
            attempt_usages: Vec::new(),
            unreported_usage: false,
            admission_error: None,
        }
    }
}

impl RetryTrace {
    /// Record each failed attempt and synchronously admit a same-route chat
    /// retry after its validated usage has been added to the run reservation.
    pub fn observer_with_admission<'a>(
        &self,
        admit: impl Fn(&RetryDecision, Option<&TokenUsage>) -> Result<(), StepError> + Send + Sync + 'a,
    ) -> RetryAdmission<'a> {
        let trace = Arc::clone(&self.0);
        Arc::new(move |decision, usage| {
            {
                let mut trace = trace
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                trace.decisions.push(decision.clone());
                // A dispatched attempt without validated usage is an unknown
                // charge, not known zero. Keep that fact even when a later
                // retry succeeds and its usage is settled normally.
                if decision.facts.dispatch != llm::RequestDispatch::NotSent && usage.is_none() {
                    trace.unreported_usage = true;
                }
                // Per-attempt usage for failed-route pricing: every observed
                // attempt (including the terminal one) prices at its own tier,
                // while the aggregate stays journaled as `tokens`.
                if let Some(usage) = usage {
                    trace.attempt_usages.push(usage.clone());
                }
                // A terminal failure can leave a buffered completion for the gateway
                // to settle. Only attempts that the router retried precede that completion.
                if decision.action == RetryAction::Retry
                    && let Some(usage) = usage
                    && let Ok(total) = &mut trace.failed_retry_tokens
                {
                    trace.failed_retry_tokens = match total {
                        None => Ok(Some(usage.clone())),
                        Some(total) => total.checked_add(usage).map(Some).map_err(|_| ()),
                    };
                }
            }
            if decision.action != RetryAction::Retry {
                return true;
            }
            match admit(decision, usage) {
                Ok(()) => true,
                Err(error) => {
                    trace
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .admission_error = Some(error);
                    false
                }
            }
        })
    }

    pub fn take_admission_error(&self) -> Option<StepError> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .admission_error
            .take()
    }

    pub fn decisions(&self) -> Vec<RetryDecision> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .decisions
            .clone()
    }

    pub fn attempt_usages(&self) -> Vec<TokenUsage> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .attempt_usages
            .clone()
    }

    pub fn has_unreported_usage(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .unreported_usage
    }

    pub fn failed_retry_tokens(&self) -> Result<Option<TokenUsage>, ()> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .failed_retry_tokens
            .clone()
    }

    /// Prove at least one dispatch on the route, even if a later retry was not sent.
    /// Check before `finish_error` adds policy/guard decisions, which are not transport observations.
    pub fn proves_dispatch(&self, error: &LlmError) -> bool {
        error.facts.dispatch == llm::RequestDispatch::Sent
            || error
                .decisions
                .iter()
                .any(|d| d.facts.dispatch == llm::RequestDispatch::Sent)
            || self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .decisions
                .iter()
                .any(|d| d.facts.dispatch == llm::RequestDispatch::Sent)
    }

    pub fn finish_error(
        &self,
        provider: &dyn LlmProvider,
        mut error: LlmError,
        stream: bool,
    ) -> LlmError {
        let decisions = self.decisions();
        if error.decisions.is_empty() && !decisions.is_empty() {
            error.decisions = decisions;
        }
        // Direct/custom providers need a terminal decision too. Cancellation
        // or the gateway's partial-stream guard may replace a router error.
        if error
            .decisions
            .last()
            .is_none_or(|decision| decision.kind != error.kind)
        {
            let mut decision = provider.retry_policy().decide(
                &error,
                error.decisions.len() + 1,
                error.decisions.len() + 1,
                stream,
                error.kind == llm::LlmErrorKind::PartialStream,
            );
            if error.kind == llm::LlmErrorKind::Canceled {
                // Cancellation can arrive during backoff OR an active next
                // attempt. The gateway must not invent an exact count.
                decision.attempt = None;
                decision.source = "gateway".into();
            } else if error.kind == llm::LlmErrorKind::PartialStream {
                // This is the router error wrapped by the publication guard,
                // not another provider attempt.
                decision.attempt = error.decisions.last().and_then(|d| d.attempt);
                decision.source = "gateway".into();
                decision.facts = llm::TransportFacts {
                    phase: llm::TransportPhase::Response,
                    dispatch: llm::RequestDispatch::Sent,
                };
            }
            error.decisions.push(decision);
        }
        error
    }
}
