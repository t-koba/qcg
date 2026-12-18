//! Replayed-run admission, extracted from `run_inner`.
//!
//! The family covers proving a replayed journal may resume: reset evidence
//! against the execution registry, the step-budget baseline, the durable run
//! identity and its contract binding.

use super::*;

impl Engine {
    /// Revalidates reset evidence against the execution registry, derives the
    /// step-budget baseline and resolves the durable run identity against the
    /// requested one.
    ///
    /// Returns the run id, the step-budget baseline and the inherited step
    /// usage.
    pub(super) fn admit_replayed_run(
        &self,
        contract: &Contract,
        replay: &JournalReplay,
        requested_run_id: String,
        metadata_dir: &camino::Utf8Path,
    ) -> Result<(String, api::StepBudgetBaseline, usize), EngineError> {
        // Revalidate private reset evidence against the registry used below for
        // execution, before hooks, resources or preserved outputs are consumed.
        // This point-in-time check is not a lease or TOCTOU closure.
        for (owner, expected) in &replay.state.reset_expected_attestations {
            let proven = contract.graph.nodes.get(owner).is_some_and(|node| {
                self.registry.get(&node.kind).is_some_and(|executor| {
                    StepRegistry::attest_executor(executor.as_ref(), node) == Some(*expected)
                        && matches!(
                            executor.continuation_safety(node),
                            ContinuationSafety::ReadOnly | ContinuationSafety::SettledMetered
                        )
                        && executor.continuation_read_coverage(node)
                            == ContinuationReadCoverage::Complete
                })
            });
            if !proven {
                return Err(EngineError::Failed(
                    "reset executor proof no longer matches the execution registry".into(),
                ));
            }
        }
        let inherited_steps = replay.state.entry_step_usage().map_err(|error| {
            EngineError::Failed(format!(
                "cannot safely resume run `{requested_run_id}`: {error}"
            ))
        })?;
        let step_budget_used = u64::try_from(inherited_steps).map_err(|_| {
            EngineError::Failed("step-budget usage is not representable in the journal".into())
        })?;
        let step_budget_charged =
            u64::try_from(replay.state.budget.budget_charged).map_err(|_| {
                EngineError::Failed(
                    "step-budget charge count is not representable in the journal".into(),
                )
            })?;
        let step_budget_baseline = api::StepBudgetBaseline {
            version: api::STEP_BUDGET_BASELINE_VERSION,
            used: step_budget_used,
            charged: step_budget_charged,
        };
        replay
            .state
            .ensure_resumable_operations(metadata_dir)
            .map_err(EngineError::Failed)?;
        let run_id = match &replay.state.run_id {
            Some(existing) if existing != &requested_run_id => {
                return Err(EngineError::Failed(format!(
                    "run id mismatch: journal has `{existing}`, driver requested `{requested_run_id}`"
                )));
            }
            Some(existing) => existing.clone(),
            None => requested_run_id,
        };
        if let Some(expected) = &replay.state.contract_sha256
            && expected != &contract.sha256
        {
            return Err(EngineError::Failed(format!(
                "contract changed while resuming run `{run_id}`: expected {expected}, got {}",
                contract.sha256
            )));
        }
        Ok((run_id, step_budget_baseline, inherited_steps))
    }
}
