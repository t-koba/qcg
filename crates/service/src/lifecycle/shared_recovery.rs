//! Shared-store recovery supervision, the recovery worker, shared-run
//! refresh, and queued-run resumption for `LocalService`.
//!
//! Extracted from `lifecycle.rs` as its own submodule; the methods are
//! unchanged except for `pub(super)` visibility where the sibling
//! `shared_recovery_tests` module exercises them directly.

use super::{SpawnRun, lifecycle_failure, recovery_retry_delay, terminal_status};

use crate::run_dirs::{
    consume_cancel_control, list_pending_cancel_controls, read_run_execution_owner,
};
use crate::summaries::{
    fold_run_state, has_remote_cancel_request, refresh_runs_with_effects,
    rehydrate_runs_with_effects,
};
use crate::types::{LocalService, RunRecord, RunStoreMode, ServiceError, SharedRecoveryStatus};
use api::RunStatus;
use camino::Utf8PathBuf;
use engine::Interaction;
use model::{FailureCode, FailureDetail};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, PoisonError};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

impl LocalService {
    pub fn shared_recovery_status(&self) -> SharedRecoveryStatus {
        *self
            .inner
            .shared_recovery_status
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn set_shared_recovery_status(&self, status: SharedRecoveryStatus) {
        *self
            .inner
            .shared_recovery_status
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = status;
    }

    /// The returned resident handle supervises a worker. JoinSet ownership
    /// ensures aborting this handle also aborts its worker, never detaches it.
    pub fn start_shared_store_recovery(
        &self,
        shutdown: CancellationToken,
    ) -> Option<JoinHandle<Result<(), ServiceError>>> {
        if self.inner.run_store_mode != RunStoreMode::SharedFilesystem {
            return None;
        }
        self.set_shared_recovery_status(SharedRecoveryStatus::Starting);
        let service = self.clone();
        Some(tokio::spawn(async move {
            service
                .supervise_shared_recovery(shutdown, |worker, stop| async move {
                    worker.shared_store_recovery_worker(stop).await
                })
                .await
        }))
    }

    // Factory seam keeps panic/early-exit supervision independently testable;
    // production always starts the same recovery worker above.
    pub(super) async fn supervise_shared_recovery<F, Fut>(
        &self,
        shutdown: CancellationToken,
        mut start_worker: F,
    ) -> Result<(), ServiceError>
    where
        F: FnMut(LocalService, CancellationToken) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut workers = tokio::task::JoinSet::new();
        let mut restarts = 0_u32;
        loop {
            if shutdown.is_cancelled() {
                return Ok(());
            }
            workers.spawn(start_worker(self.clone(), shutdown.clone()));
            let result = workers.join_next().await;
            if shutdown.is_cancelled() {
                return Ok(());
            }
            restarts = restarts.saturating_add(1);
            self.set_shared_recovery_status(SharedRecoveryStatus::Restarting);
            let cause = match result {
                Some(Err(error)) if error.is_panic() => "worker_panicked",
                Some(Err(_)) => "worker_cancelled",
                Some(Ok(())) => "worker_returned",
                None => "worker_missing",
            };
            tracing::error!(
                diagnostic_code = "shared_recovery_worker_exited",
                operation = "supervise_shared_recovery",
                object = "shared_recovery_worker",
                cause,
                restarts,
                "shared recovery worker exited unexpectedly; restarting"
            );
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                _ = tokio::time::sleep(recovery_retry_delay(self.recovery_interval(), restarts)) => {}
            }
        }
    }

    pub(super) fn recovery_interval(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.inner.deployment_policy.shared_store_rescan_secs.max(1))
    }

    pub(super) async fn shared_store_recovery_worker(&self, shutdown: CancellationToken) {
        let interval = self.recovery_interval();
        let mut failures = 0_u32;
        let mut delay = std::time::Duration::ZERO;
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(delay) => {}
            }
            match self.refresh_shared_runs().await {
                Ok(()) => {
                    failures = 0;
                    delay = interval;
                    self.resume_recovered_runs().await;
                }
                Err(error) => {
                    failures = failures.saturating_add(1);
                    self.set_shared_recovery_status(SharedRecoveryStatus::Degraded);
                    delay = recovery_retry_delay(interval, failures);
                    lifecycle_failure!(
                        error,
                        "shared_run_store_refresh_failed",
                        "refresh_shared_runs",
                        object = self.inner.runs_dir.as_str(),
                        error.diagnostic_fields(),
                        "failed to refresh shared run store; retrying",
                        failures = failures,
                        retry_secs = delay.as_secs()
                    );
                }
            }
        }
    }

    pub(crate) async fn refresh_shared_runs(&self) -> Result<(), ServiceError> {
        let crate::summaries::RefreshedRuns {
            runs: recovered,
            mut failures,
            effects,
        } = match refresh_runs_with_effects(
            &self.inner.runs_dir,
            self.inner.max_tracked_runs,
            self.inner.deployment_policy.max_directory_scan_entries,
            self.inner.deployment_policy.live_event_channel_capacity,
            &self.inner.llm_runtime.operational_limits,
        ) {
            Ok(recovered) => recovered,
            Err(error) => {
                self.set_shared_recovery_status(SharedRecoveryStatus::Degraded);
                return Err(error);
            }
        };
        self.merge_effect_candidates(effects);
        {
            let mut runs = self.inner.runs.write().await;
            runs.retain(|_, record| !record.state.is_terminal());
            for (run_id, record) in recovered {
                runs.entry(run_id).or_insert(record);
            }
        }
        // Stamp-validate cached ordering facts once per rescan: an out-of-band
        // same-ID replacement moves the journal stamp, so drop the complete
        // index here (stats only) instead of sweeping on every cursor-free
        // page. The next filtered page then censuses. Silent when nothing
        // moved. A pass that cannot validate because membership writers are
        // active must not leave completeness intact as if validated: the
        // stale facts would hide a replacement that an overlapping
        // admission's own retained fact does not repair, so drop the index
        // and let the next filtered page census once writers drain. The
        // snapshot and the drop share one lock, and the stats window is
        // closed by one completing lock that also fences on the cache
        // revision (bumped by every membership begin and drop), so a writer
        // admitted and dropped anywhere inside the window still drops
        // completeness. The no-index case stays: without a complete index
        // there is no blocking-work hop and no revision churn.
        let validation = self.inner.read_store.begin_stamp_validation();
        // Test seam only: admit or drop a membership writer inside the
        // window the old gate/action pair left open. Fires on every pass
        // that had validation due, after the snapshot decision (and its
        // atomic drop) but before the fenced completion.
        #[cfg(test)]
        if !matches!(validation, crate::read_store::StampValidation::NoIndex) {
            self.inner.read_store.fire_rescan_race_hook();
        }
        match validation {
            crate::read_store::StampValidation::NoIndex
            | crate::read_store::StampValidation::Dropped => {}
            crate::read_store::StampValidation::Pending { facts, revision } => {
                let store = self.inner.read_store.clone();
                let runs_dir = self.inner.runs_dir.clone();
                let _ = self
                    .blocking_work(move || {
                        store.finish_stamp_validation(facts, revision, &runs_dir);
                        Ok::<_, ServiceError>(())
                    })
                    .await;
            }
        }
        // Merge journal/HITL state and remote cancels, including finished and
        // peer records; live owners settle terminals. Keep I/O outside map locks
        // and bound staleness to two passes plus the configured interval.
        let mut refreshed: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for _ in 0..2 {
            let ids: Vec<String> = {
                let runs = self.inner.runs.read().await;
                runs.keys()
                    .filter(|id| !refreshed.contains(id.as_str()))
                    .cloned()
                    .collect()
            };
            if ids.is_empty() {
                break;
            }
            for run_id in &ids {
                let run_dir: Option<Utf8PathBuf> = {
                    let runs = self.inner.runs.read().await;
                    runs.get(run_id.as_str()).map(|r| r.run_dir.clone())
                };
                let Some(run_dir) = run_dir else {
                    continue;
                };
                // Filesystem observations without any run-map lock.
                // Mark failed probes as visited too: one attempt per run per
                // refresh, without changing its last known in-memory state.
                refreshed.insert(run_id.clone());
                let observed = async {
                    let cancel = has_remote_cancel_request(&run_dir)?;
                    let directory = run_dir.clone();
                    let state = self
                        .blocking_work(move || fold_run_state(&directory))
                        .await?;
                    Ok::<_, ServiceError>((cancel, state))
                }
                .await;
                let (cancel_probe, state) = match observed {
                    Ok(observed) => observed,
                    Err(error) => {
                        failures += 1;
                        lifecycle_failure!(
                            warn,
                            "shared_run_refresh_observation_failed",
                            "observe_shared_run",
                            run_id = run_id,
                            error.diagnostic_fields(),
                            "shared refresh skipped run; keeping tracked state"
                        );
                        continue;
                    }
                };
                let hitl = (state.answers.clone(), state.confirmations.clone());
                let journal_queued_at = state.queued_at.as_deref().and_then(|at| {
                    chrono::DateTime::parse_from_rfc3339(at)
                        .ok()
                        .map(|at| at.with_timezone(&chrono::Utc))
                });
                // Short write lock for the in-memory merge only.
                let mut runs = self.inner.runs.write().await;
                let Some(record) = runs.get_mut(run_id.as_str()) else {
                    continue;
                };
                // Treat owner hints as advisory; the execution lease stays authoritative.
                if let Some(claimed) = read_run_execution_owner(&run_dir)
                    && claimed != record.owner_id
                {
                    tracing::info!(
                        run_id = %policy::sanitize_diagnostic_value(run_id),
                        old_owner = %policy::sanitize_diagnostic_value(&record.owner_id),
                        new_owner = %policy::sanitize_diagnostic_value(&claimed),
                        "shared refresh observed an execution owner change"
                    );
                    record.owner_id = claimed;
                }
                if crate::types::task_slot_is_live(&record.task) {
                    // Acceptance is journaled with mailbox publication; propagate
                    // it and keep merging so live Waiting owners converge (E12).
                    if cancel_probe {
                        record.cancellation.cancel();
                    }
                }
                // A bare cancel must never shadow a durable terminal outcome.
                if let Some(terminal) = state.terminal.clone() {
                    record.state = terminal_status(&terminal);
                    continue;
                }
                if cancel_probe {
                    // Stop the live task; only its terminal settles cancellation (A02).
                    // The shared finalizer handles task-less runs. Refresh never
                    // settles ambiguous ownership (B10).
                    record.cancellation.cancel();
                    record.state = RunStatus::CancelRequested;
                    record.preempted = false;
                    record.clear_prompt();
                    continue;
                }
                // Refresh prompts/HITL from the journal; skip failures rather than
                // merging partial maps. Queue order remains journal-derived.
                let mut pending = state.settled_pending().cloned();
                let (answers, confirmations) = hitl;
                let requeue = |record: &mut RunRecord| {
                    record.state = RunStatus::Queued;
                    // The durable FIFO key wins; memory survives only
                    // when the journal has nothing to say. Nothing here stamps a
                    // fresh local time, so FIFO order is identical everywhere.
                    record.queued_at = journal_queued_at.or(record.queued_at);
                    record.clear_prompt();
                };
                // An accepted cancel request survives prompt refreshes: the
                // request stays accepted until a terminal outcome settles it.
                // Otherwise a peer prompt would silently clear the acceptance
                // display before settlement (A02).
                let cancel_accepted = record.state == RunStatus::CancelRequested;
                match pending.take() {
                    Some(Interaction::Question { question }) => {
                        // If the journal already holds an accepted answer for
                        // this question (written by a peer), resume locally.
                        if answers.contains_key(&question.id) {
                            record.answers = answers;
                            record.confirmations = confirmations;
                            if !cancel_accepted {
                                requeue(record);
                            }
                        } else {
                            record.answers = answers;
                            record.confirmations = confirmations;
                            if !cancel_accepted {
                                record.state = RunStatus::Waiting;
                                record.question = Some(question);
                                record.confirm = None;
                            }
                        }
                    }
                    Some(Interaction::Confirmation { confirm }) => {
                        if confirmations.contains_key(&confirm.id) {
                            record.answers = answers;
                            record.confirmations = confirmations;
                            if !cancel_accepted {
                                requeue(record);
                            }
                        } else {
                            record.answers = answers;
                            record.confirmations = confirmations;
                            if !cancel_accepted {
                                record.state = RunStatus::Confirming;
                                record.question = None;
                                record.confirm = Some(confirm);
                            }
                        }
                    }
                    None => {
                        record.answers = answers;
                        record.confirmations = confirmations;
                        if !cancel_accepted
                            && (record.state == RunStatus::Waiting
                                || record.state == RunStatus::Confirming)
                        {
                            requeue(record);
                        }
                    }
                }
                refreshed.insert(run_id.to_string());
            }
        }
        self.set_shared_recovery_status(if failures == 0 {
            SharedRecoveryStatus::Healthy
        } else {
            SharedRecoveryStatus::Degraded
        });
        Ok(())
    }

    /// Settles a run canceled before (or without) execution through the one
    /// terminal path every other settlement uses. Callers hold the run
    /// execution lease (no live owner writer exists), so draining and the
    /// terminal append are atomic against peers. Mailbox drain comes first
    /// so the cancel request itself journals; then a terminal `run_canceled`
    /// converges memory, task slot, and waiters.
    ///
    /// Memory never precedes the journal here (B10): the in-memory state
    /// becomes `Canceled` only after the terminal event is durably
    /// appended (or when the fold already shows a terminal outcome, in
    /// which case memory converges to that exact outcome, never a second
    /// terminal event). A failed terminal append leaves memory at
    /// `CancelRequested` with the task slot cleared, so the periodic
    /// resumer retries settlement instead of wedging on a believed
    /// terminal state the journal never recorded. Drain or fold failures
    /// leave the accepted request and interaction state untouched for retry.
    /// Completed settlement clears the task slot. Observation failure may
    /// leave a finished handle there; the resumer treats it as non-running.
    pub(crate) async fn settle_queued_cancel(
        &self,
        run_id: &str,
        run_dir: &Utf8PathBuf,
        reason: &str,
    ) {
        if let Err(error) = self.drain_cancel_controls(run_id, run_dir).await {
            lifecycle_failure!(
                warn,
                "queued_cancel_control_drain_failed",
                "drain_cancel_controls",
                run_id = run_id,
                error.diagnostic_fields(),
                "cancel drain failed during queued settlement; mailbox retained"
            );
            return;
        }
        let state = match self.authoritative_state(run_dir).await {
            Ok(state) => state,
            Err(error) => {
                lifecycle_failure!(
                    error,
                    "queued_cancel_state_observation_failed",
                    "fold_run_journal",
                    run_id = run_id,
                    error.diagnostic_fields(),
                    "state fold failed during queued settlement; acceptance retained for retry",
                    object = "journal.jsonl"
                );
                return;
            }
        };
        if let Some(terminal) = state.terminal {
            // Already terminal: converge memory to the durable outcome.
            let mut runs = self.inner.runs.write().await;
            if let Some(record) = runs.get_mut(run_id) {
                record.state = terminal_status(&terminal);
                record.preempted = false;
                record.clear_prompt();
                record.take_task_slot();
            }
            self.inner.queue_notify.notify_waiters();
            return;
        }
        let snapshot = {
            let runs = self.inner.runs.read().await;
            runs.get(run_id).cloned()
        };
        let Some(record) = snapshot else {
            return;
        };
        // Shutdown-aware settlement at settle time (E05): a queued cancel
        // racing shutdown must settle as Interrupted, not Canceled.
        let shutting_down = self.is_shutting_down();
        let (event_kind, code, settled_state) = if shutting_down {
            (
                "run_interrupted",
                FailureCode::Interrupted,
                RunStatus::Interrupted,
            )
        } else {
            ("run_canceled", FailureCode::Canceled, RunStatus::Canceled)
        };
        if let Err(error) = crate::run_dirs::settle_active_elapsed(&record) {
            lifecycle_failure!(
                error,
                "queued_cancel_elapsed_settlement_failed",
                "settle_active_elapsed",
                run_id = run_id,
                error.diagnostic_fields(),
                "active elapsed settlement failed before queued terminal event"
            );
            return;
        }
        let paused_task = (!shutting_down)
            .then(|| state.paused_mcp_task(&crate::summaries::run_meta_dir(run_dir)))
            .flatten();
        let committed = match crate::run_dirs::write_run_event(
            &record,
            event_kind,
            serde_json::json!({
                "reason": FailureDetail::new(
                    code,
                    reason,
                ),
            }),
        ) {
            Ok(()) => {
                let mut runs = self.inner.runs.write().await;
                if let Some(record) = runs.get_mut(run_id) {
                    // Terminal settlement only moves forward; a
                    // peer-settled outcome observed meanwhile is preserved.
                    if !record.state.is_terminal() {
                        record.state = settled_state;
                    }
                    record.preempted = false;
                    record.clear_prompt();
                    record.take_task_slot();
                }
                true
            }
            Err(error) => {
                lifecycle_failure!(
                    error,
                    "queued_cancel_terminal_journal_write_failed",
                    "write_run_event",
                    run_id = run_id,
                    error.diagnostic_fields(),
                    "queued cancel settlement failed; acceptance retained for retry"
                );
                let mut runs = self.inner.runs.write().await;
                if let Some(record) = runs.get_mut(run_id) {
                    // Accepted but not settled: report acceptance, never a
                    // terminal state the journal does not contain.
                    if !record.state.is_terminal() {
                        record.state = RunStatus::CancelRequested;
                    }
                    record.clear_prompt();
                    record.take_task_slot();
                }
                false
            }
        };
        self.inner.queue_notify.notify_waiters();
        if committed && let Some(task) = paused_task {
            task.cancel(
                &self.inner.llm_runtime.mcp,
                &record.contract.manifest.permissions,
            )
            .await;
        }
    }

    /// Converts pending cancel mailbox files to single
    /// `user_cancel_requested` journal events. Integrity comes from the
    /// journal lock with a per-operation re-check, so concurrent drainers
    /// cannot double-journal. Callers hold (or have awaited the release of)
    /// the run execution lease as settlement authority, proving no live
    /// owner writer exists while draining. Each `operation_id` journals
    /// once; consumed controls are deleted (A02).
    pub(crate) async fn drain_cancel_controls(
        &self,
        run_id: &str,
        run_dir: &Utf8PathBuf,
    ) -> Result<(), ServiceError> {
        #[cfg(test)]
        crate::tests::cancel_observation::fail_observation(run_dir, "drain")?;
        let pending = list_pending_cancel_controls(run_dir)?;
        if pending.is_empty() {
            return Ok(());
        }
        let snapshot = {
            let runs = self.inner.runs.read().await;
            runs.get(run_id).cloned()
        };
        let Some(record) = snapshot else {
            return Ok(());
        };
        for (operation_id, control) in pending {
            // Display-only attribution for the journal event. A missing or
            // empty requester (pre-attribution controls, or a writer that
            // omitted it) is journaled as `unknown` rather than dropped:
            // the cancel itself is fully identified by the bound file
            // name, `op`, `run_id`, and `operation_id`, so dropping it
            // would lose a legitimate cancellation for a cosmetic field
            // (E01).
            let requester = control
                .get("requester")
                .and_then(Value::as_str)
                .filter(|requester| !requester.is_empty())
                .unwrap_or("unknown")
                .to_string();
            // Re-check under the journal lock so two draining peers cannot
            // journal the same operation twice. An already-journaled
            // operation only consumes its control file.
            let result = crate::run_dirs::write_run_event_if(
                &record,
                "user_cancel_requested",
                json!({
                    "run_id": run_id,
                    "operation_id": operation_id,
                    "requester": requester,
                }),
                |state| {
                    // Legacy denial + mailbox evidence has no provable order.
                    // Never consume it as a harmless precondition rejection.
                    if state.confirmations.values().any(|approved| !approved) {
                        return Err(engine::JournalError::InvalidEvent(
                            "denial conflicts with cancel mailbox; evidence retained".into(),
                        ));
                    }
                    if state.cancel_operations.contains(&operation_id) {
                        return Err(engine::JournalError::PreconditionFailed(
                            "cancel operation was already journaled".into(),
                        ));
                    }
                    // A run that already settled must not gain a cancel
                    // event: the request is stale, so consume it without
                    // journaling (A02).
                    if state.terminal.is_some() {
                        return Err(engine::JournalError::PreconditionFailed(
                            "run is already terminal".into(),
                        ));
                    }
                    Ok(())
                },
            );
            match result {
                Ok(_) => {
                    if !consume_cancel_control(run_dir, &operation_id) {
                        tracing::warn!(
                            diagnostic_code = "cancel_control_remove_after_journal_failed",
                            operation = "consume_cancel_control",
                            run_id = %policy::sanitize_diagnostic_value(run_id),
                            operation_id = %policy::sanitize_diagnostic_value(&operation_id),
                            cause = "control_retained",
                            "cancel control removal failed after journaling"
                        );
                    }
                }
                Err(crate::types::ServiceError::PreconditionFailed(_)) => {
                    if !consume_cancel_control(run_dir, &operation_id) {
                        tracing::warn!(
                            diagnostic_code = "cancel_control_remove_after_convergence_failed",
                            operation = "consume_cancel_control",
                            run_id = %policy::sanitize_diagnostic_value(run_id),
                            operation_id = %policy::sanitize_diagnostic_value(&operation_id),
                            cause = "control_retained",
                            "cancel control removal failed after convergence"
                        );
                    }
                }
                Err(error) => {
                    // Journal I/O failures keep the control file for the
                    // next drain instead of dropping the cancel, but the
                    // drain as a whole reports failure so the caller
                    // refuses to start execution past an unreadable cancel
                    // state (E05). Fail-closed, never warn-and-Ok.
                    lifecycle_failure!(
                        warn,
                        "cancel_control_drain_failed",
                        "write_run_event_if",
                        run_id = run_id,
                        error.diagnostic_fields(),
                        "cancel drain failed; control retained",
                        operation_id = policy::sanitize_diagnostic_value(&operation_id)
                    );
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// Restarts durable runs that were queued, executing, or suspended on
    /// human input when the previous service process stopped. Completed
    /// steps are replayed from the journal; their pinned files and resources
    /// are verified by the engine before any remaining work is admitted.
    /// Waiting/Confirming runs re-issue their journaled prompt (or consume
    /// a durably answered one) through the same spawn path. Runs left in
    /// accepted-but-unsettled `CancelRequested` (acceptance journaled or
    /// observed, terminal event never written) are adopted too: the spawned
    /// task observes the cancellation and settles through the common
    /// finalizer instead of leaving the acceptance terminally un-converged
    /// (B10).
    pub async fn resume_recovered_runs(&self) {
        if self.is_shutting_down() {
            return;
        }
        self.reconcile_startup_effects().await;
        // Disk scan for untracked Queued orphans (Q3): shutdown leaves
        // never-tracked Queued journals on disk (see shutdown exception),
        // and a peer may have admitted Queued runs this process never
        // rehydrated. Memory-only resume would strand them forever, so
        // adopt disk-only Queued runs into memory before spawning. Only
        // Queued (never-started, no pending, no cancel, no terminal) is
        // adopted here: other states either settled at shutdown or converge
        // via shared refresh; adopting them here would resurrect settled
        // work. Fail-closed on unreadable journals (skip, never guess).
        {
            let known: std::collections::BTreeSet<String> =
                { self.inner.runs.read().await.keys().cloned().collect() };
            // Reuse the construction-time rehydration (bounded, single read
            // per run) and merge only untracked Queued orphans.
            match rehydrate_runs_with_effects(
                &self.inner.runs_dir,
                self.inner.max_tracked_runs,
                self.inner.deployment_policy.max_directory_scan_entries,
                self.inner.deployment_policy.live_event_channel_capacity,
                &self.inner.llm_runtime.operational_limits,
            ) {
                Ok((disk, effects)) => {
                    self.merge_effect_candidates(effects);
                    let mut runs = self.inner.runs.write().await;
                    for (run_id, record) in disk {
                        if known.contains(&run_id) || runs.contains_key(&run_id) {
                            continue;
                        }
                        // Only the shutdown-exception shape resumes here:
                        // Queued with no live task. Waiting/Confirming etc.
                        // are owned via refresh or settled at shutdown.
                        if record.state == RunStatus::Queued {
                            runs.insert(run_id, record);
                        }
                    }
                }
                Err(error) => {
                    lifecycle_failure!(
                        warn,
                        "queued_orphan_scan_failed",
                        "rehydrate_runs_with_effects",
                        object = self.inner.runs_dir.as_str(),
                        error.diagnostic_fields(),
                        "resume disk scan for untracked queued orphans failed; memory-only resume proceeds"
                    );
                }
            }
        }
        let recovered = {
            let runs = self.inner.runs.read().await;
            runs.iter()
                // Ephemeral direct placeholders live outside the runs
                // directory and are driven inline, never by a spawned engine
                // task; adopting one would double-execute.
                .filter(|(_, record)| {
                    !record.ephemeral
                        && !record.preempted
                        && (record.state == RunStatus::Queued
                            || record.state == RunStatus::Waiting
                            || record.state == RunStatus::Confirming
                            || record.state == RunStatus::CancelRequested)
                        && !crate::types::task_slot_is_live(&record.task)
                })
                .map(|(run_id, record)| SpawnRun::from_record(run_id.clone(), record))
                .collect::<Vec<_>>()
        };
        for run in recovered {
            self.clone().spawn_engine_run(run).await;
        }
    }

    /// Periodically resumes queued runs that lost their engine task (lease
    /// contention, crash between registration and spawn). Only runs queued
    /// for longer than the grace period are retried, so freshly registered
    /// runs are never double-spawned. Also retries suspended runs only after
    /// failed pre-execution reconciliation, never healthy Waiting/Confirming
    /// runs. Runs in both store modes.
    pub fn start_queued_resumer(
        &self,
        shutdown: CancellationToken,
    ) -> JoinHandle<Result<(), ServiceError>> {
        let service = self.clone();
        let resumer_secs = self.inner.deployment_policy.queued_resumer_secs.max(1);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(resumer_secs));
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => return Ok(()),
                    _ = interval.tick() => {}
                }
                service.resume_stuck_queued_runs().await;
            }
        })
    }

    async fn resume_stuck_queued_runs(&self) {
        let cutoff = chrono::Utc::now() - chrono::Duration::seconds(10);
        let stuck = {
            let runs = self.inner.runs.read().await;
            let mut retries = self
                .inner
                .reconciliation_retries
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            // A live or preempted slot defers the attempt, not the retry.
            retries.retain(|id| {
                runs.get(id)
                    .is_some_and(|record| !record.state.is_terminal())
            });
            runs.iter()
                .filter(|(run_id, record)| {
                    !record.ephemeral
                        && !record.preempted
                        && !crate::types::task_slot_is_live(&record.task)
                        // Stale queue entries re-enter admission; accepted
                        // cancellations without a task converge through the
                        // common finalizer on the next spawn (B10). A
                        // Running record with no live task is a spawn that
                        // never reached the engine (lease lost, shutdown
                        // refusal): it re-enters here so execution is
                        // retried instead of parking forever. Pre-execution
                        // journal observation failures retain Queued state
                        // and are retried here without starting the engine.
                        && ((record.state == RunStatus::Queued
                            && record.queued_at.is_none_or(|at| at <= cutoff))
                            || record.state == RunStatus::CancelRequested
                            || record.state == RunStatus::Running
                            || (matches!(record.state, RunStatus::Waiting | RunStatus::Confirming)
                                && retries.contains(*run_id)))
                })
                .map(|(run_id, record)| SpawnRun::from_record(run_id.clone(), record))
                .collect::<Vec<_>>()
        };
        for run in stuck {
            tracing::info!(
                run_id = %policy::sanitize_diagnostic_value(&run.run_id),
                "resuming run without an engine task"
            );
            self.clone().spawn_engine_run(run).await;
        }
    }

    /// Only a failed reconciliation of the current suspended record opts in.
    /// A stale spawn must not enroll a replacement record or undo cancellation.
    pub(super) async fn retry_suspended_reconciliation(
        &self,
        run_id: &str,
        task: &Arc<Mutex<Option<JoinHandle<()>>>>,
    ) {
        let runs = self.inner.runs.read().await;
        if runs.get(run_id).is_some_and(|record| {
            !record.ephemeral
                && matches!(record.state, RunStatus::Waiting | RunStatus::Confirming)
                && Arc::ptr_eq(&record.task, task)
        }) {
            self.inner
                .reconciliation_retries
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(run_id.to_string());
        }
    }
}
