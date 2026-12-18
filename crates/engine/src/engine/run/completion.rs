//! Successful-run completion, extracted from `run_inner`.
//!
//! The family covers everything after scheduling settles without a recorded
//! node failure: the final deadline gate, the success hooks, output
//! collection and manifest persistence, the elapsed episode close and the
//! terminal success record.

use super::*;

impl Engine {
    /// Finalizes a successful run: gates the elapsed deadline, runs the
    /// `run_succeeded` hooks, collects and persists the declared outputs,
    /// closes the elapsed episode and journals the terminal success record.
    // One parameter per live run owner (context, journal, value bag, budget,
    // output directory, elapsed episode): no narrower bundle exists.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn finish_successful_run(
        &self,
        context: &RunContext,
        journal: &JournalWriter,
        vars: &mut ValueBag,
        budget: &mut BudgetTracker,
        metadata_dir: &camino::Utf8Path,
        episode: &mut Option<crate::engine::elapsed::Episode>,
    ) -> Result<OutputManifest, EngineError> {
        // Final deadline gate: a long last step that overran the elapsed
        // budget without hitting a checkpoint must not settle success.
        // Elapsed is hard (Instant-based); token/cost are checkpoint-only
        // by design and enforced at attempt entry (E11). The original
        // error propagates (not folded into a generic failure) so the
        // run keeps its ElapsedExceeded/Canceled code for settlement and
        // observability (E11).
        context.run_checkpoint()?;
        self.run_hooks(context, journal, vars, budget, "run_succeeded")
            .await?;
        sync_live_outcomes(vars, journal);
        let collection_limits = context.read_bounds.output.with_scan_limit(
            &context.contract.manifest.runtime,
            &context.contract.operational_limits,
        )?;
        let outputs = collect_outputs_with_limits(
            &context.workspace,
            &context.contract.manifest,
            vars,
            &context.templates,
            collection_limits,
        )?;
        write_output_manifest_with_bounds(metadata_dir, &outputs, context.read_bounds.output)?;
        for artifact in &outputs.artifacts {
            journal.event("artifact", artifact)?;
        }
        crate::engine::elapsed::close(&mut *episode, journal)?;
        #[cfg(feature = "test-support")]
        crate::test_support::pause_before_success_commit(metadata_dir).await;
        journal.event("run_finished", json!({ "status": "success" }))?;
        Ok(outputs)
    }
}
