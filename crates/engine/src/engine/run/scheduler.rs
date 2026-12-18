//! Node scheduling, extracted from `run_inner`.
//!
//! The family covers the scheduler loop: computing ready nodes, replaying
//! settled ones, running parallel waves and single nodes, and settling each
//! outcome until the run reaches quiescence.

use super::*;

impl Engine {
    /// Schedules ready nodes until none remains pending or running, and
    /// returns the first distinct execution error for failure settlement.
    ///
    /// Every other error (cancellation, yield, HITL, scheduler stall) returns
    /// directly from the loop, exactly as it did inside `run_inner`.
    // One parameter per live run owner (context, journal, value bag, budget,
    // states, replay, scheduler yield, parallel limit, elapsed episode): no
    // narrower bundle exists to hand over.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn schedule_nodes(
        &self,
        context: &RunContext,
        journal: &JournalWriter,
        vars: &mut ValueBag,
        budget: &mut BudgetTracker,
        states: &mut BTreeMap<String, NodeState>,
        replay: &mut JournalReplay,
        scheduler_yield: &tokio_util::sync::CancellationToken,
        max_parallel_steps: usize,
        episode: &mut Option<crate::engine::elapsed::Episode>,
    ) -> Result<Option<EngineError>, EngineError> {
        let mut first_distinct_error: Option<EngineError> = None;
        loop {
            if context.cancellation.is_cancelled() {
                return Err(EngineError::Canceled);
            }
            // Only yield between nodes or complete parallel waves. All started
            // work has checkpointed before re-entry; this is not cancellation
            // and must bypass terminal settlement and failure hooks.
            if scheduler_yield.is_cancelled() {
                context.run_checkpoint()?;
                crate::engine::elapsed::close(&mut *episode, journal)?;
                journal.event("run_yielded", json!({}))?;
                return Err(EngineError::Yielded);
            }
            let mut progressed = false;
            let mut ready = Vec::new();
            for id in context.contract.graph.order.clone() {
                if !matches!(states.get(&id), Some(NodeState::Pending)) {
                    continue;
                }
                let node = context.contract.graph.nodes.get(&id).ok_or_else(|| {
                    StepError::failed("scheduler", format!("node `{id}` disappeared"))
                })?;
                if !crate::journal::traces::overlay::settled(&replay.state.reset_gates, &id, states)
                {
                    continue;
                }
                if let Some(reason) = context
                    .contract
                    .graph
                    .should_skip_by_dependencies(node, states)
                {
                    replay.state.reset_gates.remove(&id);
                    states.insert(id.clone(), NodeState::Skipped(reason.clone()));
                    journal.event("step_skipped", json!({ "node": id, "reason": reason }))?;
                    progressed = true;
                    continue;
                }
                if !context.contract.graph.needs_satisfied(node, states) {
                    continue;
                }
                sync_live_outcomes(&mut *vars, journal);
                let when = vars
                    .eval_bool_scoped(
                        contract::ReadOwner::Node(node.id.clone()),
                        node.when.as_ref(),
                    )
                    .map_err(|message| EngineError::Expr {
                        node: id.clone(),
                        message,
                    })?;
                if !when {
                    replay.state.reset_gates.remove(&id);
                    let reason = FailureDetail::new(
                        FailureCode::WhenFalse,
                        format!("when expression evaluated false: {:?}", node.when),
                    );
                    states.insert(id.clone(), NodeState::Skipped(reason.clone()));
                    journal.event("step_skipped", json!({ "node": id, "reason": reason }))?;
                    progressed = true;
                    continue;
                }
                // The captured predecessor set has served its only purpose once
                // this node is ready to replay or execute.
                replay.state.reset_gates.remove(&id);
                if let Some(replayed) = replay.steps.get(&id) {
                    // Single shared output-name helper (E10): declared
                    // `output` alias wins, otherwise the node id.
                    vars.publish_step_output(
                        &node.id,
                        node.output.as_deref(),
                        &replayed.output,
                        None,
                    );
                    states.insert(id.clone(), NodeState::Success);
                    journal.event(
                        "step_replayed",
                        json!({ "node": id, "status": replayed.status }),
                    )?;
                    progressed = true;
                    continue;
                }
                ready.push(node.clone());
            }

            if ready.len() > 1
                && ready.len() <= max_parallel_steps
                && ready.iter().all(|node| self.is_parallel_safe_node(node))
            {
                // Like the sequential path (F07-01): ordinary wave errors
                // are already journaled per node inside the wave, so the
                // run continues to shared failure settlement for hooks.
                // HITL suspensions and cancellations still propagate.
                sync_live_outcomes(&mut *vars, journal);
                if let Err(error) = self
                    .execute_parallel_wave(
                        context,
                        journal,
                        &mut *vars,
                        &mut *states,
                        &mut *budget,
                        ready,
                    )
                    .await
                {
                    // Do not loop back into unreported executions in this invocation either.
                    if !journal.state().unresolved_tasks.is_empty()
                        || error.is_canceled()
                        || error.is_resumable_agent()
                        || matches!(
                            error,
                            EngineError::NeedsUser { .. } | EngineError::NeedsConfirm { .. }
                        )
                    {
                        return Err(error);
                    }
                    // Per-node failures are already in `states`/journal;
                    // continue scheduling (dependents skip) toward
                    // settlement instead of bypassing failure hooks.
                    // Distinct classifications survive settlement (F07+E11).
                    if is_budget_exhaustion(&error) || is_elapsed_exhaustion(&error) {
                        if first_distinct_error.is_none() {
                            first_distinct_error = Some(error);
                        }
                        break;
                    }
                    if is_distinct_execution_error(&error) && first_distinct_error.is_none() {
                        first_distinct_error = Some(error);
                    }
                }
                progressed = true;
            } else if let Some(node) = ready.first() {
                let id = node.id.clone();
                // E11: check the deadline before recording work that cannot commit.
                // E10: the retry wrapper charges each attempt; start is recorded once.
                context.run_checkpoint()?;
                sync_live_outcomes(&mut *vars, journal);
                states.insert(id.clone(), NodeState::Running);
                // Record start before execution for observability, like parallel waves.
                journal.event(
                    "step_started",
                    json!({ "node": id, "type": node.kind.to_string(), "attempt": 1 }),
                )?;
                tracing::debug!(run_id = %context.run_id, node = %id, "step started");
                // F07-01: ordinary execution errors become node failures so hooks
                // settle them. Cancellation, HITL and explicit continuation
                // errors propagate: only a durable typed interaction can decide
                // replay safety for its continuation; checkpoints alone never
                // authorize replay, so generic errors settle here.
                let outcome = match self
                    .execute_node_with_retry(context, journal, &mut *vars, &mut *budget, node)
                    .await
                {
                    Ok(outcome) => outcome,
                    Err(error)
                        if error.is_canceled()
                            || error.is_resumable_agent()
                            || matches!(
                                error,
                                EngineError::NeedsUser { .. } | EngineError::NeedsConfirm { .. }
                            ) =>
                    {
                        return Err(error);
                    }
                    Err(error) => {
                        let reason = failure_detail_for_error(&error);
                        states.insert(id.clone(), NodeState::Failed(reason.clone()));
                        journal.event(
                            "step_finished",
                            json!({ "node": id, "status": "failed", "reason": reason }),
                        )?;
                        // Budget exhaustion cannot progress further: break
                        // to settlement instead of failing every remaining
                        // node identically.
                        if is_budget_exhaustion(&error) || is_elapsed_exhaustion(&error) {
                            if first_distinct_error.is_none() {
                                first_distinct_error = Some(error);
                            }
                            break;
                        }
                        if is_distinct_execution_error(&error) && first_distinct_error.is_none() {
                            first_distinct_error = Some(error);
                        }
                        // Continue scheduling: the failure is recorded and
                        // dependents skip on the next pass toward shared
                        // settlement. No `progressed` flag is needed here:
                        // `continue` restarts the loop (which recomputes
                        // readiness) instead of falling to the stall check.
                        continue;
                    }
                };
                if matches!(&outcome, StepOutcome::NeedsConfirm { .. }) {
                    // Confirmation suspends before real work; the start
                    // above overstates slightly but keeps seq monotonic.
                    // Keep it: removing would reintroduce the post-hoc gap.
                }
                match outcome {
                    StepOutcome::Success { output, files } => {
                        let file_pins = pin_attempt_files(context, &files)?;
                        let output_name = crate::engine::types::output_name_for(node);
                        states.insert(id.clone(), NodeState::Success);
                        journal.event("step_finished", json!({ "node": id, "status": "success", "files": file_pins, "output": output, "output_name": output_name }))?;
                        vars.publish_step_output(&node.id, node.output.as_deref(), &output, None);
                        sync_live_outcomes(&mut *vars, journal);
                    }
                    StepOutcome::CheckFailed {
                        findings,
                        output,
                        files,
                    } => {
                        let reason = failure_from_findings(&findings, FailureCode::CheckFailed);
                        let failure_file_pins = pin_attempt_files(context, &files)?;
                        let failure_output = output.clone();
                        match &node.on_fail {
                            Some(OnFail::Repair { .. }) => {
                                let env = ExecutionEnv { context, journal };
                                match self
                                    .execute_repair_cycle(
                                        env,
                                        &mut *vars,
                                        &mut *states,
                                        &mut *budget,
                                        node,
                                        findings,
                                    )
                                    .await?
                                {
                                    RepairCycleOutcome::Repaired { output } => {
                                        // Single shared output-name helper
                                        // (E10): declared alias wins.
                                        let output_name = settle_with_output(
                                            &mut *vars,
                                            &mut *states,
                                            node,
                                            &output,
                                        );
                                        journal.event(
                                            "step_finished",
                                            with_failed_evidence(json!({ "node": id, "status": "repaired", "output": output, "output_name": output_name }), &failure_output, &failure_file_pins)?,
                                        )?;
                                    }
                                    RepairCycleOutcome::Routed { to, output } => {
                                        let output_name = settle_with_output(
                                            &mut *vars,
                                            &mut *states,
                                            node,
                                            &Some(output.clone()),
                                        );
                                        journal.event(
                                            "step_finished",
                                            with_failed_evidence(json!({ "node": id, "status": "routed", "to": to, "output": output, "output_name": output_name }), &failure_output, &failure_file_pins)?,
                                        )?;
                                    }
                                    RepairCycleOutcome::Answered { output } => {
                                        let output_name = settle_with_output(
                                            &mut *vars,
                                            &mut *states,
                                            node,
                                            &Some(output.clone()),
                                        );
                                        journal.event(
                                            "step_finished",
                                            with_failed_evidence(json!({ "node": id, "status": "answered_on_fail", "output": output, "output_name": output_name }), &failure_output, &failure_file_pins)?,
                                        )?;
                                    }
                                    RepairCycleOutcome::Failed { reason } => {
                                        states
                                            .insert(id.clone(), NodeState::Failed(reason.clone()));
                                        journal.event(
                                            "step_finished",
                                            with_failed_evidence(json!({ "node": id, "status": "repair_exhausted", "reason": reason }), &failure_output, &failure_file_pins)?,
                                        )?;
                                    }
                                }
                            }
                            Some(OnFail::Route { to }) => {
                                let output = json!({ "routed_to": to, "findings": findings, "failed_output": failure_output, "failed_files": failure_file_pins });
                                let output_name = settle_with_output(
                                    &mut *vars,
                                    &mut *states,
                                    node,
                                    &Some(output.clone()),
                                );
                                journal.event(
                                    "step_finished",
                                    with_failed_evidence(json!({ "node": id, "status": "routed", "to": to, "findings": findings, "output": output, "output_name": output_name }), &failure_output, &failure_file_pins)?,
                                )?;
                            }
                            Some(OnFail::AskUser) => {
                                // One failure-escalation question per node by
                                // construction; the node-scoped id is stable
                                // across resume like single-shot ask_user
                                // (E08).
                                let question_id = format!("{}:on_fail", node.id);
                                if let Some(answer) = context.answers.get(&question_id) {
                                    let output = json!({ "answer": answer, "findings": findings });
                                    let output_name = settle_with_output(
                                        &mut *vars,
                                        &mut *states,
                                        node,
                                        &Some(output.clone()),
                                    );
                                    journal.event(
                                        "step_finished",
                                        with_failed_evidence(json!({ "node": id, "status": "answered_on_fail", "answer": answer, "output": output, "output_name": output_name }), &failure_output, &failure_file_pins)?,
                                    )?;
                                } else {
                                    let question = FormSpec {
                                        id: question_id,
                                        title: format!(
                                            "Resolve check failure for node `{}`",
                                            node.id
                                        ),
                                        mcp_urls: None,
                                        title_i18n: Default::default(),
                                        fields: vec![required_input_field(
                                            "answer",
                                            FieldType::String,
                                            None,
                                            None,
                                            None,
                                        )],
                                    };
                                    journal.event(
                                        "step_finished",
                                        with_failed_evidence(json!({ "node": id, "status": "needs_user", "question": crate::journal_question(&question), "findings": findings }), &failure_output, &failure_file_pins)?,
                                    )?;
                                    return Err(EngineError::NeedsUser {
                                        question_id: question.id.clone(),
                                        question: Box::new(question),
                                    });
                                }
                            }
                            Some(OnFail::Regenerate {
                                max_attempts,
                                on_exhausted,
                            }) => {
                                let env = ExecutionEnv { context, journal };
                                match self
                                    .execute_regenerate(
                                        env,
                                        &mut *vars,
                                        &mut *budget,
                                        node,
                                        *max_attempts,
                                        findings,
                                    )
                                    .await?
                                {
                                    StepOutcome::Success { output, files } => {
                                        let file_pins = pin_attempt_files(context, &files)?;
                                        let output_name =
                                            crate::engine::types::output_name_for(node);
                                        // Single shared helper (E10): no
                                        // manual output-name branch.
                                        vars.publish_step_output(
                                            &node.id,
                                            node.output.as_deref(),
                                            &output,
                                            None,
                                        );
                                        states.insert(id.clone(), NodeState::Success);
                                        journal.event(
                                            "step_finished",
                                            json!({ "node": id, "status": "regenerated", "files": file_pins, "output": output, "output_name": output_name }),
                                        )?;
                                    }
                                    StepOutcome::CheckFailed {
                                        findings,
                                        output: regen_output,
                                        files: regen_files,
                                    } => {
                                        // Pin the final failed revision so
                                        // exhaustion carries the same failed
                                        // evidence as the initial check
                                        // failure (E06): all exhaustion
                                        // paths include failed files via the
                                        // shared helper below.
                                        let regen_failed_pins =
                                            pin_attempt_files(context, &regen_files)?;
                                        match on_exhausted {
                                            ExhaustedAction::Fail => {
                                                let reason = failure_from_findings(
                                                    &findings,
                                                    FailureCode::CheckFailed,
                                                );
                                                states.insert(
                                                    id.clone(),
                                                    NodeState::Failed(reason.clone()),
                                                );
                                                journal.event(
                                                    "step_finished",
                                                    with_failed_evidence(json!({ "node": id, "status": "regenerate_exhausted", "findings": findings, "reason": reason }), &regen_output, &regen_failed_pins)?,
                                                )?;
                                            }
                                            ExhaustedAction::Route { to } => {
                                                let output = json!({
                                                    "status": "regenerate_exhausted",
                                                    "routed_to": to,
                                                    "findings": findings,
                                                });
                                                let output_name =
                                                    crate::engine::types::output_name_for(node);
                                                vars.publish_step_output(
                                                    &node.id,
                                                    node.output.as_deref(),
                                                    &Some(output.clone()),
                                                    None,
                                                );
                                                states.insert(id.clone(), NodeState::Success);
                                                journal.event(
                                                    "step_finished",
                                                    with_failed_evidence(json!({ "node": id, "status": "routed", "to": to, "output": output, "output_name": output_name }), &regen_output, &regen_failed_pins)?,
                                                )?;
                                            }
                                            ExhaustedAction::AskUser { title, fields } => {
                                                let question = exhausted_question(
                                                    node,
                                                    "regenerate",
                                                    title.as_deref(),
                                                    fields,
                                                );
                                                if let Some(answer) =
                                                    context.answers.get(&question.id)
                                                {
                                                    let output = json!({
                                                        "status": "regenerate_exhausted_answered",
                                                        "answer": answer,
                                                        "findings": findings,
                                                    });
                                                    let output_name =
                                                        crate::engine::types::output_name_for(node);
                                                    vars.publish_step_output(
                                                        &node.id,
                                                        node.output.as_deref(),
                                                        &Some(output.clone()),
                                                        None,
                                                    );
                                                    states.insert(id.clone(), NodeState::Success);
                                                    journal.event(
                                                        "step_finished",
                                                        with_failed_evidence(json!({ "node": id, "status": "answered_on_fail", "answer": answer, "output": output, "output_name": output_name }), &regen_output, &regen_failed_pins)?,
                                                    )?;
                                                } else {
                                                    journal.event(
                                                        "step_finished",
                                                        with_failed_evidence(json!({ "node": id, "status": "needs_user", "question": crate::journal_question(&question), "findings": findings }), &regen_output, &regen_failed_pins)?,
                                                    )?;
                                                    return Err(EngineError::NeedsUser {
                                                        question_id: question.id.clone(),
                                                        question: Box::new(question),
                                                    });
                                                }
                                            }
                                        }
                                    }
                                    StepOutcome::NeedsUser { question, files } => {
                                        // The suspended attempt's own files are
                                        // pinned and journaled under `files`,
                                        // like the success path (E06): it
                                        // produced them before it asked, so a
                                        // resume restores them.
                                        const NO_OUTPUT: Option<serde_json::Value> = None;
                                        let file_pins = pin_attempt_files(context, &files)?;
                                        journal.event(
                                            "step_finished",
                                            with_failed_evidence(json!({ "node": id, "status": "needs_user", "question": crate::journal_question(&question), "files": file_pins }), &NO_OUTPUT, &[])?,
                                        )?;
                                        return Err(EngineError::NeedsUser {
                                            question_id: question.id.clone(),
                                            question: Box::new(question),
                                        });
                                    }
                                    StepOutcome::NeedsConfirm { confirm, files } => {
                                        // The suspended attempt's own files are
                                        // pinned and journaled under `files`,
                                        // like the success path (E06).
                                        let file_pins = pin_attempt_files(context, &files)?;
                                        journal.event(
                                            "confirm_request",
                                            json!({ "node": id, "confirm": confirm, "files": file_pins }),
                                        )?;
                                        return Err(EngineError::NeedsConfirm {
                                            confirm_id: confirm.id.clone(),
                                            confirm: Box::new(confirm),
                                        });
                                    }
                                }
                            }
                            Some(OnFail::Fail) | None => {
                                states.insert(id.clone(), NodeState::Failed(reason.clone()));
                                journal.event(
                                    "step_finished",
                                with_failed_evidence(json!({ "node": id, "status": "check_failed", "findings": findings, "reason": reason }), &failure_output, &failure_file_pins)?,
                                )?;
                            }
                        }
                    }
                    StepOutcome::NeedsUser { question, files } => {
                        // E06: direct suspensions use null/empty failed evidence,
                        // while `files` pins writes produced before the question.
                        const NO_OUTPUT: Option<serde_json::Value> = None;
                        let file_pins = pin_attempt_files(context, &files)?;
                        journal.event(
                            "step_finished",
                            with_failed_evidence(
                                json!({ "node": id, "status": "needs_user", "question": crate::journal_question(&question), "files": file_pins }),
                                &NO_OUTPUT,
                                &[],
                            )?,
                        )?;
                        return Err(EngineError::NeedsUser {
                            question_id: question.id.clone(),
                            question: Box::new(question),
                        });
                    }
                    StepOutcome::NeedsConfirm { confirm, files } => {
                        // E06: the strict confirm_request schema carries produced
                        // file pins, but excludes failed-evidence keys.
                        let file_pins = pin_attempt_files(context, &files)?;
                        journal.event(
                            "confirm_request",
                            json!({ "node": id, "confirm": confirm, "files": file_pins }),
                        )?;
                        return Err(EngineError::NeedsConfirm {
                            confirm_id: confirm.id.clone(),
                            confirm: Box::new(confirm),
                        });
                    }
                }
                progressed = true;
            }
            if states
                .values()
                .all(|state| !matches!(state, NodeState::Pending | NodeState::Running))
            {
                break;
            }
            if !progressed {
                return Err(StepError::failed("scheduler", "no runnable node remains").into());
            }
        }
        Ok(first_distinct_error)
    }
}
