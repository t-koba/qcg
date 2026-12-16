//! Preemption operations.
use super::*;

/// Under the execution lease, serialize the probe, cut and state refresh
/// with journal appends. A failed refresh must stop the requeue.
fn truncate_trailing_canceled_events(
    run_dir: &Utf8Path,
    limits: engine::JournalLimits,
) -> Result<(), RunFailure> {
    let meta = run_meta_dir(run_dir);
    let path = meta.join("journal.jsonl");
    std::fs::create_dir_all(&meta)
        .map_err(ServiceError::Io)
        .map_err(RunFailure::internal("create_run_meta_dir", "meta"))?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(engine::journal_lock_path(&path))
        .map_err(ServiceError::Io)
        .map_err(RunFailure::internal("open_journal_lock", ".journal.lock"))?;
    lock.lock()
        .map_err(ServiceError::Io)
        .map_err(RunFailure::internal("lock_journal", ".journal.lock"))?;
    if crate::summaries::truncate_canceled_tail_locked(&path, limits)
        .map_err(RunFailure::journal("truncate_trailing_canceled_events"))?
    {
        let state = RunState::fold_journal_with_limits(&path, limits)
            .map_err(ServiceError::journal)
            .map_err(RunFailure::journal("fold_run_journal"))?;
        state
            .persist_atomic_with_limits(&meta.join("state.json"), limits.max_state_bytes)
            .map_err(ServiceError::journal)
            .map_err(RunFailure::internal("persist_run_state", "state.json"))?;
    }
    Ok(())
}

impl LocalService {
    /// Preempt one running run for an incoming higher-priority run. The victim
    /// keeps its journal and returns to Queued; already finished steps replay
    /// on resume. At most one victim per arrival; equal priorities never
    /// preempt each other.
    pub(super) async fn preempt_for_priority(&self, priority: i32) {
        if !self.inner.deployment_policy.preemption_enabled {
            return;
        }
        let victim = {
            let runs = self.inner.runs.read().await;
            let occupied = runs
                .values()
                .filter(|record| record.state == RunStatus::Running && !record.ephemeral)
                .count();
            let running = runs
                .iter()
                .filter(|(_, record)| {
                    record.state == RunStatus::Running && !record.ephemeral && !record.preempted
                })
                .map(|(run_id, record)| (run_id.as_str(), record.priority))
                .collect::<Vec<_>>();
            crate::queue::select_preemption_victim(
                &running,
                occupied,
                self.inner.max_active_runs,
                priority,
            )
        };
        if let Some(victim) = victim {
            let service = self.clone();
            // The rendezvous must survive an arriving client's disconnect;
            // otherwise a yielded victim could be left without a requeue owner.
            let run_id = victim.clone();
            let result = tokio::spawn(async move {
                if let Err(error) = service.preempt_run(&victim).await {
                    lifecycle_failure!(
                        warn,
                        "priority_preemption_failed",
                        error.operation,
                        run_id = victim,
                        error.fields,
                        "priority preemption failed",
                        object = error.object
                    );
                }
            })
            .await;
            if let Err(error) = result {
                tracing::error!(
                    diagnostic_code = "preemption_rendezvous_failed",
                    operation = "join_preemption_rendezvous",
                    run_id = %policy::sanitize_diagnostic_value(&run_id),
                    cause = if error.is_panic() { "panic" } else { "cancelled" },
                    "priority preemption rendezvous task failed"
                );
            }
        }
    }

    pub(super) async fn preempt_run(&self, id: &str) -> Result<(), RunFailure> {
        self.preempt_run_inner(
            id,
            #[cfg(test)]
            None,
        )
        .await
    }

    async fn preempt_run_inner(
        &self,
        id: &str,
        #[cfg(test)] pause: Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    ) -> Result<(), RunFailure> {
        let (run_dir, task_identity) = {
            let runs = self.inner.runs.read().await;
            let Some(record) = runs.get(id) else {
                return Err(RunFailure::api(
                    "preempt_run",
                    "run",
                    ApiError::not_found(format!("run `{id}` was not found")),
                ));
            };
            if record.state != RunStatus::Running
                || record.preempted
                || record.ephemeral
                || record.owner_id != self.inner.owner_id
            {
                return Ok(());
            }
            (record.run_dir.clone(), Arc::clone(&record.task))
        };
        // Acquire before canceling/marking the victim and retain through the
        // old writer, inter-lease gap, durable requeue and shutdown settlement.
        let Some(_handoff) = crate::run_dirs::lock_run_handoff(&run_dir, &self.inner.shutdown)
            .await
            .map_err(RunFailure::internal("lock_run_handoff", "handoff_shard"))?
        else {
            return Ok(());
        };
        // GC may have won before we acquired the handoff. A missing directory
        // is a settled no-op; never recreate metadata from a stale map entry.
        if !crate::run_dirs::is_regular_directory(&run_dir).map_err(RunFailure::internal(
            "is_regular_directory",
            "run_directory",
        ))? {
            return Ok(());
        }
        let summary = crate::summaries::run_selector_info(&run_dir)
            .map_err(RunFailure::internal("run_selector_info", "run_metadata"))?;
        if summary.run_id != id
            || summary.status != "running"
            || crate::run_dirs::read_run_execution_owner(&run_dir)
                .is_some_and(|owner| owner != self.inner.owner_id)
        {
            return Ok(());
        }
        let boundary =
            self.inner.deployment_policy.preemption_mode == policy::PreemptionMode::StepBoundary;
        let (handle, completion, requeue) = {
            let mut runs = self.inner.runs.write().await;
            let Some(record) = runs.get_mut(id) else {
                return Ok(());
            };
            if record.state != RunStatus::Running
                || record.preempted
                || record.ephemeral
                || record.owner_id != self.inner.owner_id
                || record.run_dir != run_dir
                || !Arc::ptr_eq(&record.task, &task_identity)
            {
                return Ok(());
            }
            // Observe this exact task without taking cancellation/shutdown's
            // join handle. The shared slot can be taken or replaced by a
            // concurrent cancel/HITL resume; it is not a completion witness.
            let completion = if boundary {
                let slot = record.task.lock().unwrap_or_else(PoisonError::into_inner);
                let Some(handle) = slot.as_ref() else {
                    return Ok(());
                };
                Some(handle.abort_handle())
            } else {
                None
            };
            let requeue = RunRecord {
                contract: record.contract.clone(),
                contract_sha256: record.contract_sha256.clone(),
                package_sha256: record.package_sha256.clone(),
                inputs: record.inputs.clone(),
                answers: record.answers.clone(),
                confirmations: record.confirmations.clone(),
                priority: record.priority,
                parent_run_id: record.parent_run_id.clone(),
                preempted: false,
                state: RunStatus::Queued,
                run_dir: record.run_dir.clone(),
                artifacts: None,
                question: None,
                confirm: None,
                events: record.events.clone(),
                cancellation: CancellationToken::new(),
                scheduler_yield: CancellationToken::new(),
                task: Arc::clone(&record.task),
                // Keep the durable key while the old writer drains. Only
                // scheduler preemption may carry it into a new queue episode.
                queued_at: record.queued_at,
                owner_id: self.inner.owner_id.clone(),
                ephemeral: false,
                // Requeue preserves the run's retained diagnostic causes.
                diagnostics: record.diagnostics.clone(),
            };
            record.preempted = true;
            let handle = if self.inner.deployment_policy.preemption_mode
                == policy::PreemptionMode::Interrupt
            {
                record.cancellation.cancel();
                record.state = RunStatus::Queued;
                record.clear_prompt();
                record.artifacts = None;
                record.take_task_slot()
            } else {
                record.scheduler_yield.cancel();
                // Leave the handle installed so user cancellation and shutdown
                // retain their bounded-stop/abort authority while we drain.
                None
            };
            (handle, completion, requeue)
        };
        let staged = requeue;
        if let Some(completion) = completion {
            // No timeout-to-interrupt fallback: only user cancellation,
            // shutdown, or the run's own budgets may interrupt started work.
            while !completion.is_finished() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
        // Single-writer rule: wait for the preempted engine task and its
        // journal writer to exit before appending requeue state. Writing
        // run_queued earlier races with cancel-time events from the old
        // writer, producing duplicate seq and last-writer-wins state.json.
        // Interrupt mode alone uses the bounded abort fallback. Boundary
        // mode above never turns a stop timeout into an implicit interrupt.
        if let Some(handle) = handle {
            let mut handle = handle;
            tokio::select! {
                result = &mut handle => {
                    result.map_err(|error| {
                        RunFailure::api("join_preempted_task", "task", api_internal(format!("run `{id}` task failed during preemption: {error}")))
                    })?;
                }
                _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {
                    warn_stop_timeout(id, "preemption");
                    handle.abort();
                    let _ = handle.await;
                }
            }
        }
        #[cfg(test)]
        if let Some((reached, proceed)) = pause {
            let _ = reached.send(());
            let _ = proceed.await;
        }
        // Hold the execution lease across requeue. A resumer or peer must
        // not start a writer between the rendezvous and the durable event.
        // Contention can be transient during an owner handoff; once the old
        // task has yielded, never abandon its durable requeue on WouldBlock.
        let Some(lease) =
            crate::run_dirs::lock_run_execution(&staged.run_dir, &self.inner.shutdown)
                .await
                .map_err(RunFailure::internal("lock_run_execution", "execution.lock"))?
        else {
            tracing::info!(run_id = %id, "preemption requeue stopped during service shutdown");
            self.settle_shutdown_without_task(id, &staged, "service shutdown")
                .await?;
            return Ok(());
        };
        let mut staged = staged;
        let requeue: Result<Option<bool>, RunFailure> = async {
            let limits = engine::JournalLimits::from(&summary.runtime);
            if !boundary {
                truncate_trailing_canceled_events(&staged.run_dir, limits)?;
            }
            // The task is gone and any trailing canceled events have been
            // truncated. Close a forced-abort episode at this known handoff so
            // time spent waiting in the queue is never charged as active work.
            crate::run_dirs::settle_active_elapsed(&staged).map_err(RunFailure::journal("settle_active_elapsed"))?;
            // Preemption requeues preserve the journaled effective policy:
            // re-resolving under a changed ceiling would diverge admission from
            // execution (E04). An unreadable journal fails the requeue instead
            // of silently running under the current ceiling (E04).
            let prior_events =
                engine::read_journal_values(&run_meta_dir(&staged.run_dir).join("journal.jsonl"), limits)
                    .map_err(ServiceError::journal)
                    .map_err(RunFailure::journal("journal_values"))?.events;
            let state = engine::RunState::fold_values(&prior_events).map_err(ServiceError::journal).map_err(RunFailure::journal("fold_values"))?;
            if state.terminal.is_some() || state.pending.is_some() {
                return Ok(None);
            }
            if boundary {
                let mut runs = self.inner.runs.write().await;
                let Some(record) = runs.get_mut(id) else {
                    return Ok(None);
                };
                // A concurrent cancel, completion, or HITL settlement wins.
                if record.state != RunStatus::Running
                    || !record.preempted
                    || state.terminal.is_some()
                    || state.pending.is_some()
                {
                    return Ok(None);
                }
                let last = prior_events
                    .last()
                    .and_then(|event| event.get("t"))
                    .and_then(Value::as_str);
                if last != Some("run_yielded") {
                    return Err(RunFailure::api("check_boundary_yield", "journal.jsonl", api_internal(
                        "boundary preemption refused: task exited without a durable yield",
                    )));
                }
                record.state = RunStatus::Queued;
            }
            let requeue_effective = crate::types::ResolvedExecutionPolicy::for_execution(
                &prior_events,
                self.inner.deployment_policy.max_parallel_steps,
            )
            .map_err(|error| RunFailure::api("resolve_execution_policy", "journal.jsonl", api_internal(format!("preemption requeue refused: {error}"))))?;
            let mut payload = json!({
                "run_id": id,
                "generator": format!("{}@{}", staged.contract.manifest.generator.id, staged.contract.manifest.generator.version),
                "generator_path": read_run_generator_path(&staged.run_dir).map_err(RunFailure::journal("read_run_generator_path"))?,
                "package_sha256": &staged.package_sha256,
                "contract_sha256": &staged.contract.sha256,
                "inputs": &staged.inputs,
                "answers": &staged.answers,
                "confirmations": &staged.confirmations,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": state.budget.elapsed_budget_mode,
                "retention_days": staged.contract.manifest.retention.days,
                "priority": staged.priority,
                "parent_run_id": staged.parent_run_id.clone(),
                "effective_max_total_steps": requeue_effective.max_total_steps,
                "effective_policy_origin": requeue_effective.origin,
            });
            if self.inner.deployment_policy.preemption_queue_position
                == policy::PreemptionQueuePosition::Preserve
                && let Some(queued_at) = staged.queued_at
            {
                payload["queued_at"] = json!(queued_at.to_rfc3339());
            }
            // Tail omits the override: the writer's real event ts is the new
            // FIFO key. Preserve never backdates that event timestamp.
            write_run_event(&staged, "run_queued", payload).map_err(RunFailure::journal("write_run_queued"))?;
            // Memory observes the same durable FIFO key as restarts.
            staged.queued_at = crate::summaries::read_last_queued_at(&staged.run_dir);
            let resume = {
                let mut runs = self.inner.runs.write().await;
                match runs.get_mut(id) {
                    // A concurrent cancel() or delete wins over the resume.
                    Some(record) if record.state == RunStatus::Queued && record.preempted => {
                        *record = staged.clone();
                        true
                    }
                    _ => false,
                }
            };
            Ok(Some(resume))
        }
        .await;
        drop(lease);
        if self.is_shutting_down() {
            // Shutdown may have tried settlement while this handoff held the
            // execution lease and correctly deferred to its owner. Recheck
            // after releasing ownership and let the shutdown path settle the
            // now-durable queue state before any resumed engine is spawned.
            self.settle_shutdown_without_task(id, &staged, "service shutdown")
                .await?;
            self.inner.queue_notify.notify_waiters();
            return requeue.map(|_| ());
        }
        let Some(resume) = requeue? else {
            return Ok(());
        };
        if resume {
            let runs = self.inner.runs.read().await;
            let Some(record) = runs.get(id) else {
                return Ok(());
            };
            self.clone()
                .spawn_engine_run(SpawnRun::from_record(id.to_string(), record))
                .await;
        }
        self.inner.queue_notify.notify_waiters();
        Ok(())
    }
}

#[cfg(test)]
mod tests;
