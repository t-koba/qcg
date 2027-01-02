//! Direct generator execution for `LocalService`: the shared direct-run
//! pipeline, suspension finishing, and run finishing.
//!
//! Extracted from `lifecycle.rs` as its own submodule; the methods are
//! unchanged except for `pub(super)` visibility where the parent module
//! and its settlement tests call them.

use super::{SpawnRun, lifecycle_failure, terminal_status};

use crate::artifacts::{accepted_direct_events, api_internal};
use crate::queue::{PriorityPermits, queue_head};
use crate::run_dirs::{
    app_registry, direct_run_id, direct_run_meta_dir, lock_direct_run,
    warn_if_shared_runs_dir_owned, write_run_event,
};
use crate::summaries::{read_merged_events_from_meta, read_run_output_manifest};
use crate::types::{
    DirectRun, DirectRunEvents, FinishTransition, LocalService, RunRecord, ServiceError,
    ServiceSnapshotSource,
};
use api::RunEvent;
use api::{AnswerPayload, ApiError, FormSpec, RunStatus};
use camino::{Utf8Path, Utf8PathBuf};
use engine::{Engine, EngineError, Interaction, Progress, RunFailureKind, RunOptions};
use model::{FailureCode, FailureDetail, OutputManifest};
use serde_json::json;
use std::sync::{Arc, Mutex, atomic::AtomicBool};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

/// Drop fallback for direct-run ephemeral records (E05): `Drop` cannot
/// await, so abandonment (panic, early return, shutdown race) spawns a
/// best-effort removal. The normal path removes synchronously via
/// `remove_ephemeral_now` and forgets the guard, so the spawned fallback
/// never double-removes on success. Shutdown must not rely on the fallback
/// alone: it races the same shutdown it cleans up after.
/// Whether a direct execution collects its events or only the output
/// manifest. Both modes run the identical pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DirectEventMode {
    None,
    Collect,
}

async fn no_live_url_consent(_: FormSpec, _: usize) -> Result<AnswerPayload, ApiError> {
    Err(ApiError::invalid(
        "MCP URL consent requires a live terminal on stdin and stderr; repeat the same qcg run without --yes or --json",
    ))
}

/// Result of the shared direct execution pipeline.
enum DirectRunOutput {
    Manifest(OutputManifest),
    Events(DirectRunEvents),
}

struct RemoveEphemeralOnDrop {
    service: LocalService,
    run_id: String,
}

impl Drop for RemoveEphemeralOnDrop {
    fn drop(&mut self) {
        let service = self.service.clone();
        let run_id = self.run_id.clone();
        tokio::spawn(async move {
            service.inner.runs.write().await.remove(&run_id);
            service.inner.queue_notify.notify_waiters();
        });
    }
}

impl LocalService {
    /// Removes a direct-run ephemeral record synchronously (E05): the
    /// single shared removal used by both the normal path and the drop
    /// fallback below, so shutdown races cannot leave divergent cleanup.
    async fn remove_ephemeral_now(&self, run_id: &str) {
        self.inner.runs.write().await.remove(run_id);
        self.inner.queue_notify.notify_waiters();
    }

    /// Runs a generator directly, without the API admission path.
    pub async fn run_generator_path(&self, run: DirectRun) -> Result<OutputManifest, ApiError> {
        self.run_generator_path_with_url_consent(run, no_live_url_consent)
            .await
    }

    /// Runs directly, accepting MCP URL answers only from a live prompt while
    /// the original invocation owns the execution lease. Other interactions
    /// keep the ordinary direct-run behavior.
    pub async fn run_generator_path_with_url_consent(
        &self,
        run: DirectRun,
        prompt: impl AsyncFnMut(FormSpec, usize) -> Result<AnswerPayload, ApiError>,
    ) -> Result<OutputManifest, ApiError> {
        match self
            .execute_direct(run, DirectEventMode::None, prompt)
            .await?
        {
            DirectRunOutput::Manifest(manifest) => Ok(manifest),
            DirectRunOutput::Events(events) => Ok(events.manifest),
        }
    }

    /// Same execution as [`Self::run_generator_path`], additionally returning
    /// the run's events. The two differ only in what they do with the live
    /// tail, so they share one implementation instead of two drifting copies.
    pub async fn run_generator_path_with_events(
        &self,
        run: DirectRun,
    ) -> Result<DirectRunEvents, ApiError> {
        match self
            .execute_direct(run, DirectEventMode::Collect, no_live_url_consent)
            .await?
        {
            DirectRunOutput::Events(events) => Ok(events),
            DirectRunOutput::Manifest(_) => Err(api_internal("direct run collected no events")),
        }
    }

    /// The one direct execution pipeline: contract load, audit floor, input
    /// canonicalization, run lock, run-ref resolution, ephemeral scheduler
    /// record, queue wait, policy resolution, engine run, and cleanup.
    async fn execute_direct(
        &self,
        run: DirectRun,
        mode: DirectEventMode,
        mut prompt: impl AsyncFnMut(FormSpec, usize) -> Result<AnswerPayload, ApiError>,
    ) -> Result<DirectRunOutput, ApiError> {
        crate::runs_api::reject_preprovisioned_mcp_url_answers(&run.answers)?;
        self.inner.read_store.disable_index();
        self.ensure_running()?;
        // Direct-run identities outlive this process invocation. Persist an
        // absolute source path so later readers resolve the same contract
        // from any working directory.
        let generator_path = if run.generator_path.is_absolute() {
            run.generator_path.clone()
        } else {
            let current_dir = std::env::current_dir().map_err(api_internal)?;
            let current_dir = Utf8PathBuf::from_path_buf(current_dir).map_err(|_| {
                api_internal("current working directory is not valid UTF-8 for direct-run identity")
            })?;
            current_dir.join(&run.generator_path)
        };
        let direct_output_dir =
            crate::run_dirs::canonicalized_future_path(&run.output_dir).map_err(api_internal)?;
        let mut contract = crate::catalog::load_contract(
            &generator_path,
            &self.inner.llm_runtime.operational_limits,
        )?;
        contract.apply_audit_floor(self.inner.deployment_policy.audit_floor);
        // Admission canonicalization matches the API path so memory records
        // and journal execution observe identical inputs.
        let canonical_direct_inputs =
            match contract.manifest.resolve_inputs_with_operational_limits(
                run.inputs.clone(),
                &contract.operational_limits,
            ) {
                Ok(resolved) => engine::canonical_file_inputs(&contract, resolved)
                    .map_err(|error| ApiError::invalid_field("inputs", error.to_string()))?,
                Err(contract::ContractError::PayloadTooLarge {
                    actual_bytes,
                    limit_bytes,
                    ..
                }) => {
                    return Err(ApiError::TooLarge {
                        actual_bytes,
                        limit_bytes,
                    });
                }
                Err(error) => return Err(ApiError::invalid_field("inputs", error.to_string())),
            };
        let runtime = Arc::clone(&self.inner.llm_runtime);
        let run_id = direct_run_id(&run.output_dir);
        let metadata_dir = direct_run_meta_dir(&run.output_dir);
        let run_dir = metadata_dir.parent().expect("direct metadata has a parent");
        let admission = crate::run_dirs::lock_run_admission(run_dir, &self.inner.shutdown)
            .await
            .map_err(api_internal)?
            .ok_or_else(|| ApiError::Unavailable {
                detail: "server is shutting down".into(),
            })?;
        // A direct output may share the service's membership lock, and its
        // directory creation can wait behind a long shared-page census.
        // Retain admission ownership while this blocking lock work runs off the
        // executor; cancellation drops both returned guards with the worker.
        let lock_metadata_dir = metadata_dir.clone();
        let (admission, _run_lock) = self
            .blocking_work(move || {
                let run_lock = lock_direct_run(&lock_metadata_dir)?;
                Ok((admission, run_lock))
            })
            .await
            .map_err(api_internal)?;
        drop(admission);
        // Direct runs preserve the underlying API error (including dynamic
        // detail) for the caller; the bounded `run_reference` context is only
        // journaled on the queued path and never alters direct-run behavior.
        let run_refs = crate::run_refs::load_or_resolve_run_refs(
            &self.inner.runs_dir,
            &contract,
            &metadata_dir,
        )
        .map_err(|resolve_error| resolve_error.failure.api)?;
        warn_if_shared_runs_dir_owned(&run.output_dir, &self.inner.runs_dir);
        // Ephemeral direct records share API queue order: priority 0, FIFO.
        let (events, mut receiver) = self.new_live_event_channel();
        let ephemeral_dir = run_dir.to_owned();
        {
            let mut runs = self.inner.runs.write().await;
            // A stale ephemeral from a crashed direct run must not block.
            if runs
                .get(&run_id)
                .is_none_or(|record| record.state.is_terminal())
            {
                runs.insert(
                    run_id.clone(),
                    RunRecord {
                        contract: contract.clone(),
                        contract_sha256: contract.sha256.clone(),
                        package_sha256: None,
                        inputs: canonical_direct_inputs.clone(),
                        answers: run.answers.clone(),
                        confirmations: run.confirmations.clone(),
                        priority: 0,
                        parent_run_id: None,
                        preempted: false,
                        state: RunStatus::Queued,
                        run_dir: ephemeral_dir,
                        artifacts: None,
                        question: None,
                        confirm: None,
                        events: events.clone(),
                        cancellation: run.cancellation.clone(),
                        scheduler_yield: tokio_util::sync::CancellationToken::new(),
                        task: Arc::new(Mutex::new(None)),
                        queued_at: Some(chrono::Utc::now()),
                        owner_id: self.inner.owner_id.clone(),
                        ephemeral: true,
                        // Direct ephemeral runs never report operator
                        // diagnostics: they have no API admission.
                        diagnostics: Vec::new(),
                    },
                );
            }
        }
        let _ephemeral_guard = RemoveEphemeralOnDrop {
            service: self.clone(),
            run_id: run_id.clone(),
        };
        let _permit = loop {
            let notified = self.inner.queue_notify.notified();
            let shutdown = self.inner.shutdown.cancelled();
            let head = {
                let runs = self.inner.runs.read().await;
                queue_head(&runs)
            };
            if head.as_deref() == Some(run_id.as_str())
                && let Some(permit) = PriorityPermits::try_take(
                    &self.inner.execution_permits,
                    Arc::clone(&self.inner.queue_notify),
                )
            {
                break permit;
            }
            #[cfg(all(test, unix))]
            crate::tests::support::queue_checkpoint(run_dir, "waiting").await;
            // Direct runs wait without preempting; shutdown ends the wait (E05).
            tokio::select! {
                _ = shutdown => {
                    return Err(ApiError::Unavailable {
                        detail: "server is shutting down".into(),
                    });
                }
                _ = notified => continue,
            }
        };
        #[cfg(all(test, unix))]
        crate::tests::support::queue_checkpoint(run_dir, "admitted").await;
        {
            let mut runs = self.inner.runs.write().await;
            if let Some(record) = runs.get_mut(&run_id) {
                record.state = RunStatus::Running;
                record.cancellation = run.cancellation.clone();
            }
        }
        self.inner.queue_notify.notify_waiters();
        let policy = crate::types::ResolvedExecutionPolicy::resolve(
            contract.manifest.budget.max_steps,
            self.inner.deployment_policy.max_total_steps,
            self.inner.deployment_policy.max_parallel_steps,
        );
        // The API path journals the resolved ceiling in `run_queued` and
        // recovery reads that event as the authority. Direct runs use the
        // same admission shape so one reader serves both paths. A resumed
        // run keeps the ceiling recorded at admission: re-resolving it from
        // the current deployment policy would let a MAX_TOTAL_STEPS change
        // diverge enforcement from the journal (E04).
        let journal_path = metadata_dir.join("journal.jsonl");
        let run_bounds = crate::run_dirs::resolve_write_bounds(
            run_dir,
            &contract.manifest,
            &contract.operational_limits,
        )
        .map_err(api_internal)?;
        let journal_limits = run_bounds.journal;
        if !journal_path.exists() {
            // `append_single_event_if` needs an existing file; initialize it
            // with the same limits and identity the engine will later open.
            engine::JournalWriter::create_with_limits(
                &journal_path,
                &run_id,
                false,
                None,
                run_bounds,
            )
            .map_err(|error| api_internal(format!("cannot create direct run journal: {error}")))?;
        }
        // One bounded read serves the admission check and the resume ceiling.
        // The direct-run execution lock held above excludes another writer,
        // so no second read is needed to decide whether to journal admission.
        let journaled = engine::read_journal_values(&journal_path, journal_limits)
            .map_err(|error| api_internal(format!("cannot read direct run journal: {error}")))?
            .events;
        let admitted = engine::RunState::fold_admission_values(&journaled)
            .map_err(|error| api_internal(format!("cannot read direct run admission: {error}")))?
            .last_seq
            > 0;
        let max_total_steps = if admitted {
            crate::types::ResolvedExecutionPolicy::for_execution(
                &journaled,
                self.inner.deployment_policy.max_parallel_steps,
            )
            .map_err(|error| api_internal(format!("cannot resume direct run: {error}")))?
            .max_total_steps
        } else {
            policy.max_total_steps
        };
        // The fresh-journal precondition keeps a resumed direct run's original
        // identity and step-budget ledger untouched; an already admitted run
        // skips the append entirely instead of relying on a failed append to
        // leave both intact.
        if !admitted {
            // One blocking closure acquires the membership lease, bumps the
            // generation, and performs the journal append; the lease is never
            // held across an `.await` and ordinary contention waits rather
            // than becoming a new Conflict. Exclusive-only roots without a
            // lock perform the append without creating shared coordination.
            let dir_for_admission = run_dir.to_owned();
            let journal_path_for_admission = journal_path.clone();
            let run_id_for_admission = run_id.clone();
            let contract_for_admission = contract.clone();
            let bounds_for_admission = run_bounds;
            let inputs_for_admission = canonical_direct_inputs.clone();
            let answers_for_admission = run.answers.clone();
            let confirmations_for_admission = run.confirmations.clone();
            let generator_path_for_admission = generator_path.clone();
            let direct_output_dir_for_admission = direct_output_dir.clone();
            let elapsed_for_admission = self.inner.deployment_policy.elapsed_budget_mode;
            let retention_for_admission = contract.manifest.retention.days;
            let max_steps_for_admission = policy.max_total_steps;
            let origin_for_admission = policy.origin.clone();
            let events_for_admission = events.clone();
            self.blocking_work(move || {
                    let _lease =
                        crate::run_dirs::change_run_membership(&dir_for_admission)?;
                    let payload = json!({
                            "generator": format!("{}@{}", contract_for_admission.manifest.generator.id, contract_for_admission.manifest.generator.version),
                            "generator_path": &generator_path_for_admission,
                            "direct_output_dir": direct_output_dir_for_admission.as_str(),
                            "contract_sha256": &contract_for_admission.sha256,
                            "inputs": &inputs_for_admission,
                            "answers": &answers_for_admission,
                            "confirmations": &confirmations_for_admission,
                            "schema_version": api::JOURNAL_SCHEMA_VERSION,
                            "elapsed_budget_mode": elapsed_for_admission,
                            "retention_days": retention_for_admission,
                            "effective_max_total_steps": max_steps_for_admission,
                            "effective_policy_origin": origin_for_admission,
                        });
                    engine::JournalWriter::append_single_event_if(
                        &journal_path_for_admission,
                        &run_id_for_admission,
                        "run_queued",
                        payload,
                        bounds_for_admission,
                        Some(events_for_admission.clone()),
                        |state| {
                            if state.last_seq == 0 {
                                Ok(())
                            } else {
                                Err(engine::JournalError::PreconditionFailed(
                                    "direct run journal already has an admission".into(),
                                ))
                            }
                        },
                    )
                    .map(|_| ())
                    .or_else(|error| match error {
                        engine::JournalError::PreconditionFailed(_) => Ok(()),
                        error => Err(crate::types::ServiceError::Invalid(format!(
                            "cannot journal direct run admission: {error}"
                        ))),
                    })
                })
                .await
                .map_err(api_internal)?;
        }
        let engine = Engine::new(app_registry(Arc::clone(&runtime)))
            .with_container_timeouts(self.inner.deployment_policy.container_timeouts)
            .with_snapshot_source(Arc::new(ServiceSnapshotSource {
                service: self.clone(),
            }));
        let shutdown = self.shutdown_token();
        let options = RunOptions {
            elapsed_budget_mode: self.inner.deployment_policy.elapsed_budget_mode,
            output_dir: run.output_dir,
            json_events: matches!(mode, DirectEventMode::None) && run.json_events,
            event_sender: match mode {
                DirectEventMode::None => None,
                DirectEventMode::Collect => Some(events.clone()),
            },
            interactive: run.interactive,
            answers: run.answers,
            confirmations: run.confirmations,
            max_total_steps,
            max_parallel_steps: policy.max_parallel_steps,
            parallel_compatibility: self.inner.deployment_policy.parallel_compatibility,
            llm_provider: Some(Arc::clone(&runtime.provider)),
            llm_seed_override: run.llm_seed_override,
            run_refs,
            reuse: None,
            cancellation: run.cancellation.clone(),
            shutdown: Some(shutdown.clone()),
            scheduler_yield: tokio_util::sync::CancellationToken::new(),
            // Direct ephemeral runs never report operator diagnostics (no API
            // admission); the flag is still required by `RunOptions` but its
            // signal is discarded with the ephemeral record.
            operation_completion_record_failed: Arc::new(AtomicBool::new(false)),
        };
        let form_limit = journal_limits
            .max_event_bytes
            .unwrap_or(policy::DEFAULT_MAX_JOURNAL_EVENT_BYTES);
        let mut url_answered = false;
        let result = async {
            loop {
                let (question_id, question) = match engine
                    .run_with_id_and_bounds(
                        run_id.clone(),
                        metadata_dir.clone(),
                        contract.clone(),
                        canonical_direct_inputs.clone(),
                        run_bounds,
                        options.clone(),
                    )
                    .await
                {
                    Ok(manifest) => return Ok(manifest),
                    Err(EngineError::NeedsUser { question_id, question })
                        if question.mcp_urls.is_some() => (question_id, *question),
                    Err(error) if error.is_canceled() => return Err(api_internal(error)),
                    Err(error @ (EngineError::NeedsUser { .. } | EngineError::NeedsConfirm { .. })) => return Err(api_internal(format!(
                        "{error}; repeat the original qcg run command with the same generator/output and --answer or --confirm to continue if safe; a paused run can instead be discarded with qcg runs delete {run_id} --runs-dir {:?}",
                        run_dir.parent().expect("direct run has a store").as_str()
                    ))),
                    Err(error) if url_answered => return Err(api_internal(format!(
                        "{error}; the MCP URL choice was recorded and this direct run did not retry the operation"
                    ))),
                    Err(error) => return Err(api_internal(format!(
                        "{error}; repeat the original qcg run command with the same generator/output and --answer or --confirm to continue if safe; a paused run can instead be discarded with qcg runs delete {run_id} --runs-dir {:?}",
                        run_dir.parent().expect("direct run has a store").as_str()
                    ))),
                };
                let response = tokio::select! {
                    biased;
                    _ = run.cancellation.cancelled() => None,
                    _ = shutdown.cancelled() => None,
                    response = async {
                        if run.interactive && mode == DirectEventMode::None && !options.json_events {
                            prompt(question, form_limit)
                            .await
                        } else {
                            no_live_url_consent(question, form_limit)
                            .await
                        }
                    } => Some(response),
                };
                let Some(response) = response.filter(|_| {
                    !run.cancellation.is_cancelled() && !shutdown.is_cancelled()
                }) else {
                    // Re-enter only to use the engine's normal terminal settlement;
                    // it checks cancellation before surfacing a saved interaction.
                    run.cancellation.cancel();
                    continue;
                };
                let answer = json!(response?.values);
                // The lease still belongs to this invocation. The fresh URL
                // question ID identifies the round; validate against the durable
                // prompt and let the journal writer handle the private answer.
                engine::JournalWriter::append_single_event_if(
                    &journal_path,
                    &run_id,
                    "user_answered",
                    json!({"question_id": question_id, "values": answer}),
                    run_bounds,
                    Some(events.clone()),
                    |state| {
                        let Some(Interaction::Question { question }) = state.settled_pending()
                        else {
                            return Err(engine::JournalError::PreconditionFailed("question no longer pending".into()));
                        };
                        if question.id != question_id || question.mcp_urls.is_none() {
                            return Err(engine::JournalError::PreconditionFailed("pending MCP URL question changed".into()));
                        }
                        engine::validate_pending_question_answer(
                            &metadata_dir, state, question, &answer, &contract.manifest.runtime,
                        )
                    },
                ).map_err(api_internal)?;
                url_answered = true;
            }
        }.await;
        let manifest = match result {
            Ok(manifest) => manifest,
            Err(error) => {
                self.remove_ephemeral_now(&run_id).await;
                std::mem::forget(_ephemeral_guard);
                return Err(error);
            }
        };
        let collected = match mode {
            DirectEventMode::None => Vec::new(),
            DirectEventMode::Collect => {
                let mut collected = Vec::new();
                loop {
                    match receiver.try_recv() {
                        Ok(event) => collected.push(event),
                        Err(broadcast::error::TryRecvError::Empty) => break,
                        Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                            // Single lag rule shared with the subscribe path:
                            // never fabricate a cursor from the dropped count
                            // (E12a).
                            let last_seq = collected.last().map_or(0, |event| event.seq);
                            collected.push(RunEvent::lagged(
                                run_id.clone(),
                                crate::runs_api::lagged_resync_seq(last_seq, skipped),
                            ));
                        }
                        Err(broadcast::error::TryRecvError::Closed) => break,
                    }
                }
                let directory = metadata_dir.clone();
                let journal_events = self
                    .blocking_read(move || read_merged_events_from_meta(&directory))
                    .await?
                    .into_iter()
                    .map(|event| RunEvent::from_flat(&event))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(api_internal)?;
                // A tail whose events are all durable in the journal is not
                // a divergence: the writer appends before broadcasting, and
                // a resumed run broadcasts only its own appended events, so
                // offset and order carry no signal (E12). The journal stays
                // authoritative; a streamed event with no durable counterpart
                // still fails the run.
                match accepted_direct_events(collected, journal_events) {
                    Some(events) => events,
                    None => {
                        self.remove_ephemeral_now(&run_id).await;
                        std::mem::forget(_ephemeral_guard);
                        return Err(api_internal(format!(
                            "direct run event stream diverged from journal in `{}`",
                            options.output_dir
                        )));
                    }
                }
            }
        };
        self.remove_ephemeral_now(&run_id).await;
        std::mem::forget(_ephemeral_guard);
        Ok(match mode {
            DirectEventMode::None => DirectRunOutput::Manifest(manifest),
            DirectEventMode::Collect => DirectRunOutput::Events(DirectRunEvents {
                manifest,
                events: collected,
            }),
        })
    }

    /// Publish suspension under the same map lock as answer/confirm acceptance.
    /// Otherwise an accepted answer can requeue between the journal append and
    /// the memory commit, then be overwritten by a stale Waiting transition.
    pub(super) async fn finish_suspension(&self, run_id: &str, interaction: &Interaction) -> bool {
        let mut runs = self.inner.runs.write().await;
        let Some(record) = runs.get_mut(run_id) else {
            return true;
        };
        if matches!(
            record.state,
            RunStatus::Canceled | RunStatus::CancelRequested
        ) {
            return false;
        }
        if record.state.is_terminal() {
            return true;
        }
        let (answered, owner) = match self.authoritative_state(&record.run_dir).await {
            Ok(state) => {
                let answered = match interaction {
                    Interaction::Question { question } => state.answers.contains_key(&question.id),
                    Interaction::Confirmation { confirm } => {
                        state.confirmations.contains_key(&confirm.id)
                    }
                };
                let owner = match interaction {
                    Interaction::Question { .. } => state
                        .pending_interaction_owner(interaction)
                        .map(|owner| owner.as_str().to_owned()),
                    Interaction::Confirmation { .. } => None,
                };
                (answered, owner)
            }
            Err(error) => {
                // No evidence to requeue or identify the pending owner:
                // preserve the suspension and refuse to publish an unbound event.
                lifecycle_failure!(
                    warn,
                    "suspension_race_state_observation_failed",
                    "fold_run_journal",
                    run_id = run_id,
                    error.diagnostic_fields(),
                    "suspend race check failed; keeping suspension",
                    object = "journal.jsonl"
                );
                (false, None)
            }
        };
        let publication = if answered {
            Ok(())
        } else {
            #[cfg(test)]
            crate::tests::support::pause_suspension_commit(&record.run_dir).await;
            match interaction {
                Interaction::Question { question } => match owner.as_deref() {
                    Some(owner) => crate::run_dirs::write_run_event_if(
                        record,
                        "run_waiting",
                        json!({
                            "node": owner,
                            "question_id": question.id,
                            "question": engine::journal_question(question),
                        }),
                        |state| {
                            if state.answers.contains_key(&question.id) {
                                Err(engine::JournalError::PreconditionFailed(
                                    "question already answered".into(),
                                ))
                            } else if state
                                .pending_interaction_owner(interaction)
                                .is_some_and(|current| current.as_str() == owner)
                            {
                                Ok(())
                            } else {
                                Err(engine::JournalError::PreconditionFailed(
                                    "question owner changed".into(),
                                ))
                            }
                        },
                    )
                    .map(drop),
                    None => Err(ServiceError::invalid(
                        "suspended question has no journaled owner",
                    )),
                },
                // The engine already journaled the confirmation and its pins.
                Interaction::Confirmation { .. } => Ok(()),
            }
        };
        if answered || matches!(publication, Err(ServiceError::PreconditionFailed(_))) {
            let run_dir = record.run_dir.clone();
            drop(runs);
            self.requeue_answered_suspension(run_id, &run_dir).await;
        } else if let Err(error) = publication {
            lifecycle_failure!(
                error,
                "suspension_event_publication_failed",
                "publish_suspension",
                run_id = run_id,
                error.diagnostic_fields(),
                "suspension publication failed; memory stays unadvanced"
            );
        } else {
            (record.state, record.question, record.confirm) = match interaction {
                Interaction::Question { question } => (
                    RunStatus::Waiting,
                    Some(engine::journal_question(question).into_owned()),
                    None,
                ),
                Interaction::Confirmation { confirm } => {
                    (RunStatus::Confirming, None, Some(confirm.clone()))
                }
            };
            record.artifacts = None;
            self.inner.queue_notify.notify_waiters();
        }
        true
    }

    /// Merges durable HITL maps into memory, requeues the run, and spawns
    /// a fresh engine pass that consumes the early answer. No suspension
    /// event is journaled: the prompt was never published as waiting.
    /// Returns whether requeue succeeded; observation failure never invents
    /// an answer or authorizes another execution (E03).
    pub(super) async fn requeue_answered_suspension(
        &self,
        run_id: &str,
        run_dir: &Utf8Path,
    ) -> bool {
        if self.is_shutting_down() {
            return false;
        }
        let (answers, confirmations) = match self.authoritative_state(run_dir).await {
            Ok(state) => (state.answers, state.confirmations),
            Err(error) => {
                lifecycle_failure!(
                    error,
                    "early_answer_state_observation_failed",
                    "fold_run_journal",
                    run_id = run_id,
                    error.diagnostic_fields(),
                    "early answer requeue failed to fold HITL maps",
                    object = "journal.jsonl"
                );
                return false;
            }
        };
        let mut runs = self.inner.runs.write().await;
        let Some(record) = runs.get_mut(run_id) else {
            return false;
        };
        // Never resurrect a settled run and never steal an accepted
        // cancel: only live non-terminal records may requeue (E03).
        // (`CancelRequested` is accepted-not-settled, hence not covered by
        // `is_terminal` and checked explicitly.)
        if record.state.is_terminal() || record.state == RunStatus::CancelRequested {
            return false;
        }
        record.answers = answers;
        record.confirmations = confirmations;
        record.state = RunStatus::Queued;
        // Derive the queue instant from the durable answer/confirmation
        // timestamp, not a fresh local clock read, so memory order matches
        // what restarts and peers derive from the same journal (E03).
        record.queued_at = crate::summaries::read_last_queued_at(&record.run_dir)
            .or_else(|| Some(chrono::Utc::now()));
        record.clear_prompt();
        record.artifacts = None;
        record.cancellation = CancellationToken::new();
        record.scheduler_yield = CancellationToken::new();
        record.preempted = false;
        let request = SpawnRun::from_record(run_id.to_string(), record);
        drop(runs);
        // Detached, never awaited: this runs inside the finishing engine
        // task that itself holds the execution lease, so awaiting the
        // spawn's bounded lease wait would self-deadlock until it gives
        // up. The detached spawn waits out the holder's exit, then drives
        // (E03). Queue waiters are notified for the resumer backstop
        // either way.
        tokio::spawn(self.clone().spawn_engine_run(request));
        self.inner.queue_notify.notify_waiters();
        true
    }

    pub(super) async fn finish_run(&self, run_id: String, progress: Progress) {
        // The terminal race with cancel() is settled without holding the
        // run-map lock during journal and disk I/O: reconcile at most twice,
        // once per observable state.
        for _ in 0..2 {
            let record = {
                let runs = self.inner.runs.read().await;
                match runs.get(&run_id) {
                    Some(record) => record.clone(),
                    None => return,
                }
            };
            if matches!(
                record.state,
                RunStatus::Canceled | RunStatus::CancelRequested
            ) {
                self.finish_canceled_run(&run_id, &record, &progress).await;
                self.inner.queue_notify.notify_waiters();
                return;
            }
            // Progress outcome for a non-canceled run. Journal appends happen
            // outside the lock; a concurrent cancel() is detected below and
            // settles through the canceled branch instead.
            let mut transition = FinishTransition::finished(RunStatus::Running);
            match &progress {
                Progress::Done(outputs) => {
                    transition.state = Some(RunStatus::Succeeded);
                    transition.artifacts = Some(outputs.clone());
                }
                Progress::Suspended(interaction) => {
                    if self.finish_suspension(&run_id, interaction).await {
                        return;
                    }
                    continue;
                }
                Progress::Failed(error) => {
                    let terminal = match self.authoritative_state(&record.run_dir).await {
                        Ok(state) => state.terminal,
                        Err(error) => {
                            lifecycle_failure!(
                                error,
                                "run_failure_state_observation_failed",
                                "fold_run_journal",
                                run_id = run_id,
                                error.diagnostic_fields(),
                                "failed to read journal before failure settlement",
                                object = "journal.jsonl"
                            );
                            return;
                        }
                    };
                    if let Some(terminal) = terminal {
                        // The engine may have already sealed this failure as
                        // run_finished; never append a second terminal event.
                        transition.state = Some(terminal_status(&terminal));
                    } else {
                        transition.state = Some(if error.kind == RunFailureKind::Canceled {
                            RunStatus::Canceled
                        } else {
                            RunStatus::Failed
                        });
                        transition.writes.push((
                            "run_error",
                            json!({
                                "error": error.message,
                                "reason": error.detail,
                            }),
                        ));
                    }
                }
                Progress::Advanced | Progress::Yielded => {}
            }
            if transition.writes.iter().any(|(kind, _)| {
                matches!(
                    *kind,
                    "run_finished" | "run_error" | "run_canceled" | "run_interrupted"
                )
            }) && let Err(error) = crate::run_dirs::settle_active_elapsed(&record)
            {
                lifecycle_failure!(
                    error,
                    "run_elapsed_settlement_failed",
                    "settle_active_elapsed",
                    run_id = run_id,
                    error.diagnostic_fields(),
                    "active elapsed settlement failed before terminal event"
                );
                return;
            }
            for (kind, payload) in &transition.writes {
                if let Err(error) = write_run_event(&record, kind, payload.clone()) {
                    // Journal failure with a finished engine: memory must NOT
                    // advance ahead of the journal. Reporting a terminal
                    // outcome that is not durable would let a restart
                    // re-execute after clients observed success (E03).
                    // The run stays in its pre-finish state so the resumer
                    // and restart replay retry settlement.
                    lifecycle_failure!(
                        error,
                        "run_progress_event_write_failed",
                        "write_run_event",
                        run_id = run_id,
                        error.diagnostic_fields(),
                        "failed to record run progress event; memory stays unadvanced for retry"
                    );
                    {
                        let runs = self.inner.runs.read().await;
                        if runs.get(&run_id).is_some() {
                            self.inner.queue_notify.notify_waiters();
                        }
                    }
                    return;
                }
            }
            {
                let mut runs = self.inner.runs.write().await;
                let Some(record) = runs.get_mut(&run_id) else {
                    return;
                };
                if matches!(
                    record.state,
                    RunStatus::Canceled | RunStatus::CancelRequested
                ) {
                    continue;
                }
                if let Some(state) = transition.state {
                    record.state = state;
                }
                // In-memory only: the variant-derived engine completion cause
                // joins the record in the same settlement step, so settlement
                // ordering, journal writes, and idempotency are unchanged and
                // no diagnostic detail reaches any other surface.
                if let Progress::Failed(error) = &progress {
                    record.push_diagnostic(error.cause);
                }
                record.artifacts = transition.artifacts;
                record.question = transition.question;
                record.confirm = transition.confirm;
                self.inner.queue_notify.notify_waiters();
                return;
            }
        }
    }

    /// Settles an execution whose record was canceled while it was running.
    /// A completion that won the race with the cancellation request is
    /// preserved instead of writing a second terminal event.
    pub(super) async fn finish_canceled_run(
        &self,
        run_id: &str,
        record: &RunRecord,
        progress: &Progress,
    ) {
        // Consume the cancel mailbox before settling: without this drain a
        // canceled run retains its control files forever and
        // `has_pending_cancel_control` never clears (A02). Against an
        // already-terminal journal the drain only consumes. This task holds
        // the execution lease, so no other owner appends concurrently.
        if let Err(error) = self.drain_cancel_controls(run_id, &record.run_dir).await {
            lifecycle_failure!(
                warn,
                "cancel_settlement_control_drain_failed",
                "drain_cancel_controls",
                run_id = run_id,
                error.diagnostic_fields(),
                "cancel drain failed during cancellation settlement; mailbox retained"
            );
            return;
        }
        let terminal = match self.authoritative_state(&record.run_dir).await {
            Ok(state) => state.terminal,
            Err(error) => {
                lifecycle_failure!(
                    error,
                    "cancel_settlement_state_observation_failed",
                    "fold_run_journal",
                    run_id = run_id,
                    error.diagnostic_fields(),
                    "failed to read run state after cancellation",
                    object = "journal.jsonl"
                );
                None
            }
        };
        let mut transition = FinishTransition::finished(RunStatus::Canceled);
        match terminal {
            Some(engine::TerminalState::Succeeded) => {
                transition.state = Some(RunStatus::Succeeded);
                transition.artifacts = match progress {
                    Progress::Done(outputs) => Some(outputs.clone()),
                    _ => match read_run_output_manifest(&record.run_dir) {
                        Ok(artifacts) => artifacts,
                        Err(error) => {
                            lifecycle_failure!(
                                error,
                                "cancel_settlement_output_manifest_read_failed",
                                "read_optional_output_manifest",
                                run_id = run_id,
                                error.diagnostic_fields(),
                                "failed to read completed artifacts after cancellation race"
                            );
                            None
                        }
                    },
                };
            }
            Some(engine::TerminalState::Failed) => {
                transition.state = Some(RunStatus::Failed);
            }
            Some(engine::TerminalState::Interrupted) => {
                transition.state = Some(RunStatus::Interrupted);
            }
            Some(engine::TerminalState::Canceled) | None => {
                if terminal.is_none() {
                    // Shutdown settlement wins the race against a concurrent
                    // cancel: when the service shutdown token is already
                    // cancelled, settle as Interrupted (not Canceled) so
                    // shutdown_active_runs converges live runs to Interrupted
                    // with a journaled run_interrupted event (E05).
                    // Non-shutdown cancels keep settling as Canceled.
                    if self.is_shutting_down() {
                        transition.state = Some(RunStatus::Interrupted);
                        transition.writes.push((
                            "run_interrupted",
                            json!({
                                "reason": FailureDetail::new(
                                    FailureCode::Interrupted,
                                    "service shutdown",
                                ),
                            }),
                        ));
                    } else {
                        transition.writes.push((
                            "run_canceled",
                            json!({
                                "reason": FailureDetail::new(
                                    FailureCode::Canceled,
                                    "cancellation requested",
                                ),
                            }),
                        ));
                    }
                }
            }
        }
        if transition.writes.iter().any(|(kind, _)| {
            matches!(
                *kind,
                "run_finished" | "run_error" | "run_canceled" | "run_interrupted"
            )
        }) && let Err(error) = crate::run_dirs::settle_active_elapsed(record)
        {
            lifecycle_failure!(
                error,
                "cancel_elapsed_settlement_failed",
                "settle_active_elapsed",
                run_id = run_id,
                error.diagnostic_fields(),
                "active elapsed settlement failed before cancellation terminal event"
            );
            self.inner.queue_notify.notify_waiters();
            return;
        }
        for (kind, payload) in &transition.writes {
            if let Err(error) = write_run_event(record, kind, payload.clone()) {
                // Journal failure must not advance memory ahead of the
                // journal (same rule as the progress path above): a
                // reported terminal state that is not durable would let a
                // restart re-execute after clients observed settlement
                // (E05). Stay in the pre-finish state for retry.
                lifecycle_failure!(
                    error,
                    "cancel_terminal_event_write_failed",
                    "write_run_event",
                    run_id = run_id,
                    error.diagnostic_fields(),
                    "failed to record terminal cancellation event; memory stays unadvanced for retry"
                );
                self.inner.queue_notify.notify_waiters();
                return;
            }
        }
        let mut runs = self.inner.runs.write().await;
        let Some(record) = runs.get_mut(run_id) else {
            return;
        };
        // A newer execution (resume after answer/confirm) owns the record now;
        // never overwrite a non-canceled state observed here. An accepted
        // cancel request settles through the same terminal path.
        if !matches!(
            record.state,
            RunStatus::Canceled | RunStatus::CancelRequested
        ) {
            return;
        }
        if let Some(state) = transition.state {
            record.state = state;
        }
        // In-memory only, same settlement step as the canceled path: no
        // ordering, journal, or idempotency change.
        if let Progress::Failed(error) = progress {
            record.push_diagnostic(error.cause);
        }
        record.artifacts = transition.artifacts;
        self.inner.queue_notify.notify_waiters();
    }
}
