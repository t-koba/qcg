//! Failed-run settlement, extracted from `run_inner`.
//!
//! The family covers everything that happens once the scheduler has stopped
//! with recorded node failures: the elapsed gate, the failure hooks, the
//! terminal journal record and the caller's classified error.

use super::*;

impl Engine {
    /// Settles a run that recorded node failures: gates on the elapsed
    /// budget, runs the failure hooks, closes the elapsed episode, journals
    /// the terminal failure and yields the caller's classified error.
    ///
    /// Returns `Ok(())` when no node failed, so the caller proceeds to
    /// success finalization.
    // One parameter per live run owner (context, journal, value bag, budget,
    // states, elapsed episode): no narrower bundle exists to hand over.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn settle_failed_run(
        &self,
        context: &RunContext,
        journal: &JournalWriter,
        vars: &mut ValueBag,
        budget: &mut BudgetTracker,
        states: &BTreeMap<String, NodeState>,
        episode: &mut Option<crate::engine::elapsed::Episode>,
        first_distinct_error: Option<EngineError>,
    ) -> Result<(), EngineError> {
        let mut failed: Vec<_> = states
            .iter()
            .filter_map(|(id, state)| match state {
                NodeState::Failed(reason) => Some(RunNodeFailureEventData {
                    path: NodePath::root(id),
                    failure: reason.clone(),
                }),
                _ => None,
            })
            .collect();
        // The elapsed gate also precedes failure finalization: settling a
        // failure after the deadline must record the overrun instead of
        // journaling an on-budget failure. The proximate causes are kept;
        // the elapsed breach is appended so settlement shows both (E11).
        // Only append when the terminal outcome isn't already determined:
        // a canceled checkpoint never appends an elapsed breach (E11), and
        // only an elapsed checkpoint appends, in either scope (a `Canceled`
        // checkpoint means the run already settled as canceled).
        if !failed.is_empty() {
            match context.run_checkpoint() {
                Ok(()) => {}
                Err(
                    error @ EngineError::Step(
                        crate::StepError::ElapsedExceeded { limit_secs, .. }
                        | crate::StepError::ElapsedExpiredBeforeStart { limit_secs, .. },
                    ),
                ) => {
                    failed.push(RunNodeFailureEventData {
                        path: NodePath::root("runtime"),
                        failure: FailureDetail {
                            message: format!("run elapsed budget exceeded before finalization (limit {limit_secs}s)"),
                            ..failure_detail_for_error(&error)
                        },
                    });
                }
                Err(EngineError::Canceled)
                | Err(EngineError::Step(crate::StepError::Cancelled)) => {
                    // The run already settled as canceled; do not append an
                    // elapsed breach on top of it (E11).
                }
                Err(_) => {
                    // Any other checkpoint failure (for example a poisoned
                    // lock) does not prove an elapsed overrun; keep the
                    // proximate failures without appending.
                }
            }
        }
        if !failed.is_empty() {
            // step_failed hooks observe the failures once during failed
            // settlement, before the final run_failed report. The failure
            // list is published under the reserved `hook_failures` step so a
            // hook template can render it.
            vars.set_step_output("hook_failures", json!({ "failures": &failed }));
            // Hook failures append without replacing the original cause; both
            // hooks observe the same original hook_failures output, in order.
            for event in ["step_failed", "run_failed"] {
                if let Err(error) = self.run_hooks(context, journal, vars, budget, event).await {
                    let mut failure = failure_detail_for_error(&error);
                    failure.code = FailureCode::ExecutionFailed;
                    failed.push(RunNodeFailureEventData {
                        path: NodePath::root(format!("hook.{event}")),
                        failure,
                    });
                }
            }
            crate::engine::elapsed::close(episode, journal)?;
            journal.event(
                "run_finished",
                json!({ "status": "failed", "failures": failed }),
            )?;
            // Distinct execution errors keep their classification (E11)
            // after hooks observed the failure (F07-01): hooks ran, the
            // journal shows the failure, but the caller still sees the
            // timeout/elapsed/budget error, not a joined generic failure.
            if let Some(error) = first_distinct_error {
                return Err(error);
            }
            return Err(EngineError::Failed(
                failed
                    .iter()
                    .map(|failure| format!("{}: {}", failure.path, failure.failure))
                    .collect::<Vec<_>>()
                    .join("; "),
            ));
        }
        Ok(())
    }
}
