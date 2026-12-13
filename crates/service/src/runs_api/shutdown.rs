//! Shutdown operations.
use super::*;

fn log_shutdown_settlement_failure(run_id: &str, failure: &RunFailure) {
    // Denial reconciliation already logs once at its owner
    // (`denial_reconcile_failed`); repeating it here would double-log the
    // same failure.
    if failure.operation == "reconcile_denial" {
        return;
    }
    crate::lifecycle::lifecycle_failure!(
        error,
        "shutdown_settlement_failed",
        failure.operation,
        run_id = run_id,
        failure.fields,
        "shutdown settlement failed",
        object = policy::sanitize_diagnostic_value(&failure.object)
    );
}

impl LocalService {
    /// Settle task-less or aborted local runs under the execution lease.
    /// Accepted denials win; observation failures preserve nonterminal evidence.
    pub(super) async fn settle_shutdown_without_task(
        &self,
        id: &str,
        record: &RunRecord,
        reason: &str,
    ) -> Result<(), RunFailure> {
        // A peer holding the execution lease owns settlement.
        let _lease = crate::run_dirs::try_lock_run_execution(&record.run_dir).map_err(
            RunFailure::internal("try_lock_run_execution", "execution.lock"),
        )?;
        if _lease.is_none() {
            return Ok(());
        }
        let state = self
            .authoritative_state(&record.run_dir)
            .await
            .map_err(RunFailure::journal("fold_run_journal"))?;
        if let Some((confirmation, _)) =
            state.confirmations.iter().find(|(_, approved)| !**approved)
        {
            return self
                .reconcile_denial(id, &record.run_dir, confirmation)
                .await
                .map_err(|api| RunFailure::api("reconcile_denial", "journal.jsonl", api));
        }
        // Never settle past an unreadable or conflicting mailbox.
        self.drain_cancel_controls(id, &record.run_dir)
            .await
            .map_err(RunFailure::internal(
                "drain_cancel_controls",
                "cancel_controls",
            ))?;
        // Preserve an outcome already settled by another writer.
        let settled = self
            .authoritative_state(&record.run_dir)
            .await
            .map_err(RunFailure::journal("fold_run_journal"))?
            .terminal
            .is_some();
        if settled {
            return Ok(());
        }
        // An evicted record still has the same owned directory and identity.
        let settled_now = {
            let runs = self.inner.runs.read().await;
            runs.get(id).cloned().unwrap_or_else(|| record.clone())
        };
        crate::run_dirs::settle_active_elapsed(&settled_now)
            .map_err(RunFailure::journal("settle_active_elapsed"))?;
        write_run_event(
            &settled_now,
            "run_interrupted",
            json!({
                "reason": FailureDetail::new(
                    FailureCode::Interrupted,
                    reason,
                ),
            }),
        )
        .map_err(RunFailure::journal("write_run_interrupted"))?;
        // Update memory only after durable settlement.
        {
            let mut runs = self.inner.runs.write().await;
            if let Some(record) = runs.get_mut(id) {
                record.state = RunStatus::Interrupted;
                record.clear_prompt();
            }
        }
        Ok(())
    }

    pub async fn shutdown_active_runs(&self) -> Result<(), ApiError> {
        // Standalone calls also stop new admissions before settlement.
        self.mark_shutting_down();
        // Publish before waiting, outside the runs lock, inside the journal lock.
        // Racing fresh admissions settle themselves through the shutdown guard.
        let targets: Vec<(String, Utf8PathBuf)> = {
            let runs = self.inner.runs.read().await;
            runs.iter()
                // Direct placeholders are driven and retired by their inline owner.
                .filter(|(_, record)| !record.state.is_terminal() && !record.ephemeral)
                .map(|(id, record)| (id.clone(), record.run_dir.clone()))
                .collect()
        };
        let mut accepted_targets = Vec::new();
        let mut publication_error = None;
        for (id, run_dir) in targets {
            match self
                .publish_cancel_control(&id, &run_dir, &uuid::Uuid::now_v7().to_string())
                .await
            {
                Ok(Some(_)) => accepted_targets.push((id, run_dir)),
                Ok(None) => {} // Earlier denial settled Failed, not Interrupted.
                Err(error) => {
                    // Owner-logged denial failures surface here through
                    // `publish_cancel_control`; log only the other branches.
                    if error.operation != "reconcile_denial" {
                        lifecycle_failure!(
                            error,
                            "shutdown_cancel_signal_failed",
                            error.operation,
                            run_id = id,
                            error.fields,
                            "failed to record shutdown cancel signal",
                            object = error.object
                        );
                    }
                    publication_error = Some(error.api);
                }
            }
        }
        let active: Vec<(String, RunRecord)> = {
            let mut runs = self.inner.runs.write().await;
            let mut active = Vec::new();
            for (id, _) in &accepted_targets {
                let Some(record) = runs.get_mut(id) else {
                    continue;
                };
                if record.state.is_terminal() {
                    continue;
                }
                record.cancellation.cancel();
                // Display acceptance until the journal settles the outcome.
                record.state = RunStatus::CancelRequested;
                record.preempted = false;
                record.clear_prompt();
                record.artifacts = None;
                active.push((id.clone(), record.clone()));
            }
            active
        };
        // Wait concurrently. Abort and join overdue writers before settlement.
        let service = self.clone();
        let waits = active.into_iter().map(|(id, record)| {
            let service = service.clone();
            async move {
                let handle_opt = record.take_task_slot();
                let Some(handle) = handle_opt else {
                    if let Err(failure) = service
                        .settle_shutdown_without_task(&id, &record, "service shutdown")
                        .await
                    {
                        log_shutdown_settlement_failure(&id, &failure);
                        return Err(failure.api);
                    }
                    return Ok::<(), ApiError>(());
                };
                let mut handle = handle;
                tokio::select! {
                    result = &mut handle => {
                        result.map_err(|error| {
                            api_internal(format!(
                                "run `{id}` task failed during shutdown: {error}"
                            ))
                        })?;
                        // The task settled its journal; retire remaining controls.
                        let _lease = crate::run_dirs::try_lock_run_execution(&record.run_dir)
                            .map_err(api_internal)?;
                        if _lease.is_some()
                            && let Err(error) =
                                service.drain_cancel_controls(&id, &record.run_dir).await
                        {
                            let (cause, failure_kind, os_code) = error.diagnostic_fields();
                            tracing::warn!(
                                diagnostic_code = "shutdown_cancel_drain_failed",
                                operation = "drain_cancel_controls",
                                run_id = %policy::sanitize_diagnostic_value(&id),
                                cause,
                                failure_kind = ?failure_kind,
                                os_code = ?os_code,
                                "cancel drain failed during shutdown; mailbox retained"
                            );
                        }
                        Ok::<(), ApiError>(())
                    }
                    _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {
                        warn_stop_timeout(&id, "shutdown");
                        // Join the aborted writer before taking its execution lease.
                        handle.abort();
                        let _ = handle.await;
                        if let Err(failure) = service
                            .settle_shutdown_without_task(
                                &id, &record, "shutdown deadline exceeded; task was aborted",
                            )
                            .await
                        {
                            log_shutdown_settlement_failure(&id, &failure);
                            return Err(failure.api);
                        }
                        Ok::<(), ApiError>(())
                    }
                }
            }
        });
        for result in futures_util::future::join_all(waits).await {
            result?;
        }
        if let Some(error) = publication_error {
            return Err(error);
        }
        // Converge late task-less admissions and disk-only orphans.
        let late: Vec<(String, RunRecord)> = {
            let runs = self.inner.runs.read().await;
            runs.iter()
                .filter(|(_, record)| {
                    !record.state.is_terminal()
                        && !record.ephemeral
                        && !crate::types::task_slot_is_live(&record.task)
                })
                .map(|(id, record)| (id.clone(), record.clone()))
                .collect()
        };
        for (id, record) in &late {
            if let Err(failure) = self
                .settle_shutdown_without_task(id, record, "service shutdown")
                .await
            {
                log_shutdown_settlement_failure(id, &failure);
                return Err(failure.api);
            }
        }
        let disk_orphans = tokio::task::spawn_blocking({
            let runs_dir = self.inner.runs_dir.clone();
            move || -> Vec<(String, Utf8PathBuf)> {
                let mut orphans = Vec::new();
                let Some(read_dir) =
                    orphan_scan_result(&runs_dir, "read_dir", std::fs::read_dir(&runs_dir), true)
                else {
                    return orphans;
                };
                for entry in read_dir.filter_map(|entry| {
                    orphan_scan_result(&runs_dir, "read_dir_entry", entry, false)
                }) {
                    let Ok(run_dir) = Utf8PathBuf::from_path_buf(entry.path()) else {
                        continue;
                    };
                    let Some(run_id) = run_dir.file_name().map(str::to_string) else {
                        continue;
                    };
                    if run_id == "idempotency" || run_id.starts_with('.') {
                        continue;
                    }
                    orphans.push((run_id, run_dir));
                }
                orphans
            }
        })
        .await
        .map_err(api_internal)?;
        // Disk-only active runs settle under the lease, except never-tracked
        // queued orphans: those remain valid requests for next-boot recovery.
        for (id, run_dir) in disk_orphans {
            if self.inner.runs.read().await.contains_key(&id) {
                continue;
            }
            let state = match self.authoritative_state(&run_dir).await {
                Ok(state) => state,
                Err(ServiceError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                    continue;
                }
                Err(error) => {
                    lifecycle_failure!(
                        warn,
                        "shutdown_orphan_state_failed",
                        "fold_run_journal",
                        object = run_meta_dir(&run_dir).join("journal.jsonl").as_str(),
                        error.diagnostic_fields(),
                        "skipping unreadable orphan during shutdown"
                    );
                    continue;
                }
            };
            if state.terminal.is_some() {
                continue;
            }
            if let Some((confirmation, _)) =
                state.confirmations.iter().find(|(_, approved)| !**approved)
            {
                self.reconcile_denial(&id, &run_dir, confirmation).await?;
                continue;
            }
            // Never-tracked Queued exception: leave for next-boot resume.
            if !state.execution_started && state.pending.is_none() && !state.cancel_requested {
                tracing::info!(run_id = %id, "shutdown leaves never-tracked queued orphan for next-boot resume");
                continue;
            }
            let lease = match crate::run_dirs::try_lock_run_execution(&run_dir) {
                Ok(lease) => lease,
                Err(error) => {
                    crate::lifecycle::lifecycle_failure!(
                        error,
                        "shutdown_settlement_failed",
                        "try_lock_run_execution",
                        run_id = id,
                        error.diagnostic_fields(),
                        "shutdown settlement failed",
                        object = policy::sanitize_diagnostic_value(
                            crate::summaries::run_meta_dir(&run_dir)
                                .join("execution.lock")
                                .as_str(),
                        )
                    );
                    return Err(api_internal(error));
                }
            };
            if lease.is_none() {
                continue;
            }
            if let Err(error) = self.drain_cancel_controls(&id, &run_dir).await {
                crate::lifecycle::lifecycle_failure!(
                    error,
                    "shutdown_settlement_failed",
                    "drain_cancel_controls",
                    run_id = id,
                    error.diagnostic_fields(),
                    "shutdown settlement failed",
                    object = policy::sanitize_diagnostic_value(
                        crate::run_dirs::control_dir(&run_dir).as_str(),
                    )
                );
                return Err(api_internal(error));
            }
            let terminal = match self.authoritative_state(&run_dir).await {
                Ok(state) => state.terminal.is_some(),
                Err(error) => {
                    crate::lifecycle::lifecycle_failure!(
                        error,
                        "shutdown_settlement_failed",
                        "fold_run_journal",
                        run_id = id,
                        error.diagnostic_fields(),
                        "shutdown settlement failed",
                        object = policy::sanitize_diagnostic_value(
                            crate::summaries::run_meta_dir(&run_dir)
                                .join("journal.jsonl")
                                .as_str(),
                        )
                    );
                    return Err(error.into());
                }
            };
            if terminal {
                continue;
            }
            let journal_path = crate::summaries::run_meta_dir(&run_dir).join("journal.jsonl");
            // Disk-only legacy settlement retains its scan limits. Ledger
            // recovery must succeed before appending an interruption.
            let journal = match engine::JournalWriter::create_with_limits(
                &journal_path,
                &id,
                false,
                None,
                engine::JournalLimits::default(),
            ) {
                Ok(journal) => journal,
                Err(error) => {
                    crate::lifecycle::lifecycle_failure!(
                        error,
                        "shutdown_settlement_failed",
                        "create_orphan_journal",
                        run_id = id,
                        crate::lifecycle::journal_fields(&error),
                        "shutdown settlement failed",
                        object = policy::sanitize_diagnostic_value(journal_path.as_str(),)
                    );
                    return Err(api_internal(error));
                }
            };
            if let Err(error) = engine::settle_active_elapsed(&journal, chrono::Utc::now()) {
                let fields: crate::lifecycle::FailureFields = match &error {
                    engine::EngineError::Journal(journal) => {
                        crate::lifecycle::journal_fields(journal)
                    }
                    engine::EngineError::Io(io) => crate::lifecycle::io_fields(io),
                    _ => ("engine", None, None),
                };
                crate::lifecycle::lifecycle_failure!(
                    error,
                    "shutdown_settlement_failed",
                    "settle_active_elapsed",
                    run_id = id,
                    fields,
                    "shutdown settlement failed",
                    object = policy::sanitize_diagnostic_value(journal_path.as_str(),)
                );
                return Err(api_internal(error));
            }
            if let Err(error) = journal.event(
                "run_interrupted",
                serde_json::json!({
                    "reason": {"code": "interrupted", "message": "service shutdown"},
                }),
            ) {
                crate::lifecycle::lifecycle_failure!(
                    error,
                    "shutdown_settlement_failed",
                    "write_run_interrupted",
                    run_id = id,
                    crate::lifecycle::journal_fields(&error),
                    "shutdown settlement failed",
                    object = policy::sanitize_diagnostic_value(journal_path.as_str(),)
                );
                return Err(api_internal(error));
            }
        }
        // Dropped guards may still own container cleanups; await their results.
        let cleanup =
            container::await_outstanding_cleanups(std::time::Duration::from_secs(65)).await;
        if cleanup.outstanding > 0 || cleanup.failed > 0 {
            // Thread completion alone does not prove resource cleanup.
            return Err(ApiError::Internal {
                detail: format!(
                    "container cleanups outstanding or failed past shutdown deadline: {} outstanding, {} failed",
                    cleanup.outstanding, cleanup.failed
                ),
            });
        }
        Ok(())
    }
}

// A failed iterator item carries no child path; report the directory being read.
// A missing run-store root is unexpected at shutdown, so the root open reports
// NotFound while a vanishing entry during iteration stays silent.
fn orphan_scan_result<T>(
    runs_dir: &Utf8Path,
    operation: &'static str,
    result: std::io::Result<T>,
    report_missing: bool,
) -> Option<T> {
    result
        .inspect_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound && !report_missing {
                return;
            }
            lifecycle_failure!(
                warn,
                "shutdown_orphan_scan_failed",
                operation,
                object = runs_dir.as_str(),
                crate::lifecycle::io_fields(error),
                "shutdown orphan scan incomplete"
            );
        })
        .ok()
}

#[test]
fn orphan_scan_reports_only_unexpected_io() {
    let logs = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(logs.clone());
    let root = Utf8Path::new("credential-PRIVATE/runs");
    for kind in [
        std::io::ErrorKind::NotFound,
        std::io::ErrorKind::PermissionDenied,
    ] {
        assert!(
            orphan_scan_result::<()>(
                root,
                "read_dir",
                Err(std::io::Error::new(kind, "PRIVATE")),
                true,
            )
            .is_none()
        );
    }
    // A vanishing entry during iteration stays silent.
    assert!(
        orphan_scan_result::<()>(
            root,
            "read_dir_entry",
            Err(std::io::Error::new(std::io::ErrorKind::NotFound, "PRIVATE")),
            false,
        )
        .is_none()
    );
    assert!(
        orphan_scan_result::<()>(
            root,
            "read_dir_entry",
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "PRIVATE"
            )),
            false,
        )
        .is_none()
    );
    let events = logs.0.lock().unwrap();
    assert_eq!(events.len(), 3);
    for (event, (operation, kind)) in events.iter().zip([
        ("read_dir", "NotFound"),
        ("read_dir", "PermissionDenied"),
        ("read_dir_entry", "PermissionDenied"),
    ]) {
        for field in [
            "shutdown_orphan_scan_failed",
            operation,
            kind,
            "[REDACTED]/runs",
        ] {
            assert!(event.contains(field), "{event}");
        }
        assert!(!event.contains("PRIVATE"));
    }
}
