//! Re-entry preparation, extracted from `run_inner`.
//!
//! The family covers everything a replayed journal needs before hooks and
//! scheduling run: restoring durable inputs, verifying checkpoints and
//! resource pins, materializing input files, surfacing pending interactions
//! and recording the resume marker.

use super::*;

impl Engine {
    /// Restores the durable inputs of the replayed journal, verifies the
    /// recorded checkpoints and resource pins, materializes the input files,
    /// surfaces pending interactions and journals the resume marker.
    ///
    /// Returns the materialized inputs and whether execution is resuming.
    // One parameter per re-entry input (context, journal, replay, admission
    // inputs, run id, elapsed mode, step-budget baseline): no narrower bundle
    // exists to hand over.
    pub(super) async fn prepare_reentry(
        context: &RunContext,
        journal: &JournalWriter,
        replay: &JournalReplay,
        inputs: BTreeMap<String, serde_json::Value>,
        run_id: &str,
        mode: policy::ElapsedBudgetMode,
        step_budget_baseline: &api::StepBudgetBaseline,
    ) -> Result<(BTreeMap<String, serde_json::Value>, bool), EngineError> {
        // Durable replay inputs win. Admission inputs are only a fallback
        // for fresh journals that recorded none; a resuming journal without
        // durable inputs is corrupt and fails closed instead of silently
        // substituting admission inputs (E06).
        let canonical_inputs = match replay.state.inputs.clone() {
            Some(inputs) => inputs,
            None => {
                if replay.state.execution_started || !replay.steps.is_empty() {
                    return Err(EngineError::Failed(format!(
                        "cannot safely resume run `{run_id}`: journal has no durable inputs"
                    )));
                }
                tracing::warn!(
                    diagnostic_code = "fresh_journal_inputs_missing",
                    operation = "restore_run_inputs",
                    failure_kind = "missing_durable_inputs",
                    run_id = %policy::sanitize_diagnostic_value(run_id),
                    journal_path = %policy::sanitize_diagnostic_value(journal.journal_path.as_str()),
                    "fresh journal has no durable inputs; using admission inputs for a new run"
                );
                inputs
            }
        };
        let resource_hashes = collect_resource_hashes(context).await?;
        if !replay.state.execution_started {
            if !journal.state().execution_started {
                journal.event(
                "run_started",
                json!({
                    "run_id": run_id,
                    "generator": format!("{}@{}", context.contract.manifest.generator.id, context.contract.manifest.generator.version),
                    "generator_path": replay.state.generator_path.as_deref().unwrap_or(context.contract.root.as_str()),
                    "package_sha256": replay.state.package_sha256,
                    "contract_sha256": context.contract.sha256,
                    "inputs": &canonical_inputs,
                    "resource_hashes": resource_hashes,
                    "schema_version": api::JOURNAL_SCHEMA_VERSION,
                    "elapsed_budget_mode": mode,
                    "retention_days": context.contract.manifest.retention.days,
                    "parallel_compatibility": context.parallel_compatibility,
                    "parallel_compatibility_origin": "deployment_policy",
                    "step_budget_baseline": &step_budget_baseline,
                }),
            )?;
            }
            for resource in &resource_hashes {
                journal.event("resource", resource)?;
            }
            journal.event(
                "graph_resolved",
                json!({ "nodes": context.contract.graph.order }),
            )?;
        }

        // E06: verify checkpoints and resources before materializing inputs, then
        // append the resume marker. Failed verification leaves no new writes or
        // repeated markers. Workspace digests come from one FD hash and are
        // reused for input materialization; foreign run_dirs stay outside this path.
        let preverified = replay.verify_files(
            &context.workspace,
            &context.metadata,
            context.read_bounds.output,
            &context.checkpoint_accounting,
        )?;
        verify_resource_pins(&replay.state, &resource_hashes)?;
        // E06: run_queued already sets run_id; execution_started decides resume.
        let resume = replay.state.execution_started;
        let materialized_inputs = super::super::types::materialize_file_inputs_with_preverified(
            &context.contract,
            &canonical_inputs,
            &context.fs,
            resume,
            &replay.state.latest_file_pins,
            &replay.state.historical_file_pins,
            &preverified,
        )
        .await?;
        if !replay.state.pending_interactions.is_empty() && context.cancellation.is_cancelled() {
            return Err(EngineError::Canceled);
        }
        // Surface saved reports in owner order before re-entry; supplied answers keep direct-run behavior.
        for interaction in replay.state.pending_interactions.values() {
            match interaction {
                crate::Interaction::Question { question }
                    if crate::is_private_mcp_question(&replay.state, &question.id)
                        || !context.answers.contains_key(&question.id) =>
                {
                    let question = crate::hydrate_private_mcp_question(
                        &context.metadata,
                        &replay.state,
                        question,
                    )
                    .map_err(|error| crate::JournalError::InvalidEvent(error.into()))?;
                    return Err(EngineError::NeedsUser {
                        question_id: question.id.clone(),
                        question: Box::new(question),
                    });
                }
                crate::Interaction::Confirmation { confirm }
                    if !context.confirmations.contains_key(&confirm.id) =>
                {
                    return Err(EngineError::NeedsConfirm {
                        confirm_id: confirm.id.clone(),
                        confirm: Box::new(confirm.clone()),
                    });
                }
                _ => {}
            }
        }
        if resume {
            journal.event(
                "run_resumed",
                json!({
                    "run_id": run_id,
                    "step_budget_baseline": &step_budget_baseline,
                }),
            )?;
        }
        Ok((materialized_inputs, resume))
    }
}
