//! Query operations.
use super::*;
use crate::ServiceError;
use crate::package::ArtifactZipLimits;

fn step_summaries_from_nodes(
    nodes: &std::collections::BTreeMap<model::NodePath, engine::NodeOutcome>,
) -> BTreeMap<String, api::StepSummary> {
    nodes
        .iter()
        .map(|(path, outcome)| {
            let (status, reason) = match outcome {
                engine::NodeOutcome::Success { .. } => (api::StepSummaryStatus::Success, None),
                engine::NodeOutcome::Failed { reason } => {
                    (api::StepSummaryStatus::Failed, Some(reason.clone()))
                }
                engine::NodeOutcome::Skipped { reason } => {
                    (api::StepSummaryStatus::Skipped, Some(reason.clone()))
                }
            };
            (path.to_string(), api::StepSummary { status, reason })
        })
        .collect()
}

/// One owner for current status and pending-interaction projection across full
/// snapshots and lightweight queue reads. A durable terminal journal event
/// always wins over in-memory acceptance state; an unsettled peer-owned run
/// without memory defaults to queued so lease recovery can resume it.
fn project_run_status(
    disk_state: &RunState,
    memory: Option<&RunRecord>,
    has_question: bool,
    has_confirm: bool,
) -> RunStatus {
    let status = disk_state
        .terminal
        .as_ref()
        .map(crate::lifecycle::terminal_status)
        .or_else(|| memory.map(|record| record.state))
        .unwrap_or(RunStatus::Queued);
    if status != RunStatus::Queued {
        status
    } else if has_question {
        RunStatus::Waiting
    } else if has_confirm {
        RunStatus::Confirming
    } else {
        RunStatus::Queued
    }
}

/// Pending-interaction presence for the lightweight read, without hydrating
/// prompt content. Private questions follow the same durable-source rule as
/// full snapshots; otherwise memory wins when it has a pending prompt.
fn pending_interaction_presence(disk_state: &RunState, memory: Option<&RunRecord>) -> (bool, bool) {
    let durable = match disk_state.settled_pending() {
        Some(engine::Interaction::Question { .. }) => (true, false),
        Some(engine::Interaction::Confirmation { .. }) => (false, true),
        None => (false, false),
    };
    if let Some(engine::Interaction::Question { question }) = disk_state.settled_pending()
        && engine::is_private_mcp_question(disk_state, &question.id)
    {
        return (true, false);
    }
    match memory {
        Some(record) => match (&record.question, &record.confirm) {
            (None, None) => durable,
            (question, confirm) => (question.is_some(), confirm.is_some()),
        },
        None => durable,
    }
}

/// Map a snapshot journal read failure without stringifying typed I/O.
/// The bundle-limit probe stays `TooLarge`; every other journal failure keeps
/// its typed source through `ServiceError::journal` (I/O with `JournalIo`
/// operation/path context and OS kind/code, JSON with its kind) instead of
/// collapsing to `Invalid` text.
fn map_snapshot_journal_error(error: engine::JournalError, max_bytes: Option<u64>) -> ServiceError {
    if let engine::JournalError::LimitExceeded {
        resource: "total journal",
        actual,
        limit,
    } = &error
        && max_bytes == Some(*limit as u64)
    {
        return ServiceError::TooLarge {
            actual: *actual,
            limit: *limit,
        };
    }
    match error {
        engine::JournalError::PreconditionFailed(detail) => {
            ServiceError::PreconditionFailed(detail)
        }
        engine::JournalError::InvalidAnswer(detail) => ServiceError::InvalidAnswer(detail),
        error => ServiceError::journal(error),
    }
}

impl LocalService {
    /// Reconcile a replay source only while owning all destructive-operation leases.
    /// This does not authorize repeating an indeterminate operation.
    pub async fn reconcile_replay_source(&self, id: &str) -> Result<(), ApiError> {
        self.ensure_running()?;
        let busy = || ApiError::Conflict {
            detail: format!("run `{id}` is busy; retry replay"),
        };
        let _store = crate::run_dirs::try_lock_store_maintenance(&self.inner.runs_dir)
            .map_err(api_internal)?
            .ok_or_else(busy)?;
        let dir = self.run_dir_for(id).await?;
        let _admission = crate::run_dirs::try_lock_run_admission(&dir)
            .map_err(api_internal)?
            .ok_or_else(busy)?;
        let _handoff = crate::run_dirs::try_lock_run_handoff(&dir)
            .map_err(api_internal)?
            .ok_or_else(busy)?;
        crate::invalidation::require_run_directory(&dir)?;
        let _execution = crate::run_dirs::try_lock_run_execution(&dir)
            .map_err(api_internal)?
            .ok_or_else(busy)?;
        let config =
            engine::host_cgroup::host_cgroup_config_from_env().map_err(|e| ApiError::Conflict {
                detail: e.to_string(),
            })?;
        engine::host_cgroup::reconcile_host_cgroup(
            &crate::summaries::run_meta_dir(&dir),
            &config,
            id,
        )
        .map_err(|e| ApiError::Conflict {
            detail: e.to_string(),
        })?;
        self.authoritative_state(&dir)
            .await?
            .ensure_no_fail_closed_inflight_operations()
            .map_err(|detail| ApiError::Conflict { detail })
    }

    /// Exclude run deletion during idempotency validation and bounded snapshot
    /// materialization. The caller must validate its mapping *after* acquiring
    /// this guard. Does not change public, unguarded read semantics.
    pub async fn lock_idempotency_snapshot(
        &self,
        id: &str,
    ) -> Result<crate::RunAdmissionLock, crate::SnapshotLockError> {
        use crate::run_dirs::{
            ADMISSION_SHARDS, SnapshotLockError, lock_run_admission, shard_name,
        };
        if !policy::is_safe_path_component(id) || crate::run_dirs::is_store_coordination_name(id) {
            return Err(SnapshotLockError::InvalidId);
        }
        let target = || format!("{ADMISSION_SHARDS}/{}", shard_name(id));
        match lock_run_admission(&self.inner.runs_dir.join(id), &self.inner.shutdown).await {
            Ok(Some(lock)) => Ok(lock),
            Ok(None) => Err(SnapshotLockError::Shutdown { target: target() }),
            Err(source) => Err(SnapshotLockError::Lock {
                target: target(),
                source,
            }),
        }
    }

    /// Delete a terminal run or discard an inactive direct CLI journal.
    /// Live owners are rejected. Missing runs are an error.
    /// A repeated delete after success reports not-found; list first when
    /// retrying unattended cleanup.
    pub async fn delete_run(&self, id: &str) -> Result<(), ApiError> {
        // Deletion is refused during shutdown settlement.
        self.ensure_running()?;
        // Maintenance precedes all run leases; disk state outranks local memory.
        let _maintenance = crate::run_dirs::try_lock_store_maintenance(&self.inner.runs_dir)
            .map_err(api_internal)?
            .ok_or_else(|| ApiError::Conflict {
                detail: "run store maintenance is busy; retry".into(),
            })?;
        let directory = self.inner.runs_dir.clone();
        let cap = self.inner.deployment_policy.max_directory_scan_entries;
        let retained = self
            .blocking_work(move || crate::idempotency_refs::retained_runs(&directory, cap))
            .await
            .map_err(|e| ApiError::Conflict {
                detail: e.to_string(),
            })?;
        if retained.contains(id) {
            return Err(ApiError::Conflict {
                detail: format!("run `{id}` is retained by idempotency records"),
            });
        }
        let run_dir = self.run_dir_for(id).await?;
        let _admission = crate::run_dirs::try_lock_run_admission(&run_dir)
            .map_err(api_internal)?
            .ok_or_else(|| ApiError::Conflict {
                detail: format!("run `{id}` admission is busy; retry deletion"),
            })?;
        let _handoff = crate::run_dirs::try_lock_run_handoff(&run_dir)
            .map_err(api_internal)?
            .ok_or_else(|| ApiError::Conflict {
                detail: format!("run `{id}` is being requeued; retry deletion"),
            })?;
        crate::invalidation::require_run_directory(&run_dir)?;
        // Probe mailbox before execution ownership; terminal cancel is a settled no-op.
        if crate::run_dirs::has_pending_cancel_control(&run_dir) {
            return Err(ApiError::Conflict {
                detail: format!(
                    "run `{id}` has a pending cancel; wait for settlement before deletion"
                ),
            });
        }
        // Hold execution ownership through removal to exclude peer writers.
        let _execution_lease =
            crate::run_dirs::try_lock_run_execution(&run_dir).map_err(api_internal)?;
        if _execution_lease.is_none() {
            return Err(ApiError::Conflict {
                detail: format!(
                    "run `{id}` is executing elsewhere; wait for its owner to exit or cancel and wait for settlement before deletion"
                ),
            });
        }
        // Re-check shutdown under execution ownership.
        self.ensure_running()?;
        crate::invalidation::require_run_directory(&run_dir)?;
        let live_task = self
            .inner
            .runs
            .read()
            .await
            .get(id)
            .is_some_and(|record| crate::types::task_slot_is_live(&record.task));
        // Reconcile persisted cgroup identity before the Started gate; ambiguity preserves the journal.
        {
            let config = engine::host_cgroup::host_cgroup_config_from_env().map_err(|error| {
                ApiError::Conflict {
                    detail: error.to_string(),
                }
            })?;
            let meta = crate::summaries::run_meta_dir(&run_dir);
            engine::host_cgroup::reconcile_host_cgroup(&meta, &config, id).map_err(|error| {
                ApiError::Conflict {
                    detail: error.to_string(),
                }
            })?;
        }
        let state = self.authoritative_state(&run_dir).await?;
        state
            .ensure_no_inflight_operations()
            .map_err(|detail| ApiError::Conflict { detail })?;
        let direct = crate::run_dirs::is_direct_run(&run_dir, &state);
        if live_task || (state.terminal.is_none() && !(direct && state.settled_pending().is_some()))
        {
            return Err(ApiError::Conflict {
                detail: if direct {
                    format!(
                        "run `{id}` has unsettled direct execution; repeat the original qcg run command to recover safely before deletion"
                    )
                } else {
                    format!("run `{id}` is still active; cancel it before deletion")
                },
            });
        }
        // Do not hold the async map lock and membership together. If the
        // filesystem mutation fails, the next list still rebuilds from disk.
        // The membership fence and removal wait on a blocking thread so a
        // contended shared census never parks a Tokio worker; ordinary
        // contention waits rather than becoming a new Conflict.
        if self.inner.run_store_mode == RunStoreMode::SharedFilesystem {
            let dir_for_delete = run_dir.clone();
            self.blocking_work(move || crate::run_dirs::remove_run_directory(&dir_for_delete))
                .await
                .map_err(api_internal)?;
            self.inner.runs.write().await.remove(id);
        } else {
            self.inner.runs.write().await.remove(id);
            let dir_for_delete = run_dir.clone();
            self.blocking_work(move || {
                // Exclusive stores have no membership lock file, so the
                // membership lease inside is a no-op; removal still reclaims
                // the run's metrics markers through the shared owner. Wait
                // off the executor for the filesystem mutation either way.
                crate::run_dirs::remove_run_directory(&dir_for_delete)
            })
            .await
            .map_err(api_internal)?;
        }
        self.inner.queue_notify.notify_waiters();
        Ok(())
    }

    /// Bounded bundle preparation before headers: capped manifest/journal,
    /// pinned lengths, hashes, and serialized metadata.
    pub async fn run_bundle_parts(
        &self,
        id: &str,
        limits: &ArtifactZipLimits,
    ) -> Result<RunBundleParts, ApiError> {
        let memory = self.inner.runs.read().await.get(id).cloned();
        let run_dir = match &memory {
            Some(record) => record.run_dir.clone(),
            None => self.run_dir_for(id).await?,
        };
        // Resolve the cached run's runtime bounds when present; reads genuinely
        // lacking a contract stay deployment-bound.
        let runtime = memory
            .as_ref()
            .map(|record| record.contract.manifest.runtime.clone())
            .unwrap_or_default();
        let directory = run_dir.clone();
        let limits = *limits;
        let (manifest, manifest_len, journal_len, audit_len, disk_state, journal_events, verified) =
            self.blocking_work(move || {
                let meta = run_meta_dir(&directory);
                let j_path = meta.join("journal.jsonl"); // Read before outputs.json: terminal implies outputs are published.
                let j_len = std::fs::File::open(&j_path)
                    .map_err(ServiceError::Io)?
                    .metadata()
                    .map_err(ServiceError::Io)?
                    .len();
                check_bundle_limits(j_len, 0, &limits)?;
                let mut journal_limits =
                    crate::read_store::ReadStore::resolve_journal_limits(&directory)?;
                if let Some(cap) = limits.max_bytes {
                    let cap = usize::try_from(cap)
                        .map_err(|_| ServiceError::Invalid("bundle limit overflow".into()))?;
                    journal_limits.max_total_bytes =
                        Some(journal_limits.max_total_bytes.map_or(cap, |l| l.min(cap)));
                }
                let scan = engine::read_journal_values(&j_path, journal_limits)
                    .map_err(|error| map_snapshot_journal_error(error, limits.max_bytes))?;
                let j_len = scan.stats.bytes as u64;
                let vals = scan.events;
                let disk_state = RunState::fold_values(&vals).map_err(ServiceError::invalid)?;
                let events = vals
                    .iter()
                    .map(|v| RunEvent::from_flat(v).map_err(ServiceError::Invalid))
                    .collect::<Result<Vec<_>, _>>()?;
                #[cfg(test)]
                crate::tests::terminal_manifest::after_first_read(&directory);
                let out_path = meta.join("outputs.json");
                let mut manifest_len = 0;
                let manifest: Option<OutputManifest> = match std::fs::File::open(&out_path) {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                    Err(e) => return Err(ServiceError::Io(e)),
                    Ok(f) => {
                        let len = f.metadata().map_err(ServiceError::Io)?.len();
                        check_bundle_limits(len, 0, &limits)?;
                        manifest_len = len;
                        Some(engine::read_output_manifest_file_with_runtime(
                            f,
                            &runtime,
                            Some(len),
                        )?)
                    }
                };
                #[cfg(test)]
                crate::tests::terminal_manifest::after_first_read(&directory);
                let audit_len = match std::fs::File::open(meta.join("audit.jsonl")) {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                    Err(e) => return Err(ServiceError::Io(e)),
                    Ok(f) => Some(f.metadata().map_err(ServiceError::Io)?.len()),
                };
                let verified = match &manifest {
                    Some(m) => {
                        check_bundle_limits(0, m.artifacts.len(), &limits)?;
                        crate::artifacts::verify_manifest_artifacts(&directory, m)?
                    }
                    None => Vec::new(),
                };
                Ok((
                    manifest,
                    manifest_len,
                    j_len,
                    audit_len,
                    disk_state,
                    events,
                    verified,
                ))
            })
            .await
            .map_err(ApiError::from)?;
        let inputs = crate::summaries::run_identity_event(&run_dir, &journal_events)
            .map_err(api_internal)?
            .1
            .inputs
            .clone();
        let snapshot = self
            .assemble_snapshot_from_read(
                id.to_string(),
                memory,
                &run_dir,
                SnapshotRead {
                    events: &journal_events,
                    state: &disk_state,
                    include_private_question: false,
                },
                manifest,
            )
            .await?;
        let outputs_len = snapshot
            .artifacts
            .as_ref()
            .map(json_size)
            .transpose()
            .map_err(ApiError::from)?
            .unwrap_or(0);
        let lengths = [
            json_size(&snapshot).map_err(ApiError::from)?,
            json_size(&inputs).map_err(ApiError::from)?,
            outputs_len,
            manifest_len,
            journal_len,
            audit_len.unwrap_or(0),
        ];
        let total = lengths
            .into_iter()
            .chain(verified.iter().map(|a| a.bytes))
            .try_fold(0_u64, |sum, len| sum.checked_add(len))
            .ok_or_else(|| api_internal("bundle size overflow"))?;
        check_bundle_limits(total, 0, &limits).map_err(ApiError::from)?;
        let base_entries = 3_usize
            .checked_add(usize::from(snapshot.artifacts.is_some()))
            .and_then(|n| n.checked_add(usize::from(audit_len.is_some())))
            .and_then(|n| n.checked_add(verified.len()))
            .ok_or_else(|| api_internal("bundle entries overflow"))?;
        let mut directories = std::collections::BTreeMap::from([(
            "artifacts".to_owned(),
            Utf8PathBuf::from("artifacts"),
        )]);
        for artifact in &verified {
            let mut parent = Utf8Path::new(&artifact.path).parent();
            while let Some(dir) = parent.filter(|d| !d.as_str().is_empty()) {
                let path = Utf8PathBuf::from("artifacts").join(dir);
                directories
                    .entry(policy::path_collision_key(path.as_str()))
                    .or_insert(path);
                let entries = base_entries
                    .checked_add(directories.len())
                    .ok_or_else(|| api_internal("bundle entries overflow"))?;
                check_bundle_limits(total, entries, &limits).map_err(ApiError::from)?;
                parent = dir.parent();
            }
        }
        let mut directories: Vec<_> = directories.into_values().collect();
        directories.sort();
        let entry_count = base_entries
            .checked_add(directories.len())
            .ok_or_else(|| api_internal("bundle entries overflow"))?;
        check_bundle_limits(total, entry_count, &limits).map_err(ApiError::from)?;
        // Only admitted sources may incur hash I/O; return the same private state.
        let verified = self
            .blocking_work(move || {
                check_verified_artifact_hashes(&verified)?;
                Ok(verified)
            })
            .await
            .map_err(ApiError::from)?;
        let snapshot_bytes = serde_json::to_vec_pretty(&snapshot).map_err(api_internal)?;
        let inputs_bytes = serde_json::to_vec_pretty(&inputs).map_err(api_internal)?;
        let outputs_bytes = snapshot
            .artifacts
            .as_ref()
            .map(serde_json::to_vec_pretty)
            .transpose()
            .map_err(api_internal)?;
        let journal = run_meta_dir(&run_dir).join("journal.jsonl");
        Ok(RunBundleParts {
            source_bytes: total,
            entry_count,
            snapshot_bytes,
            inputs_bytes,
            outputs_bytes,
            journal,
            journal_len,
            audit_len,
            verified,
            directories,
        })
    }

    /// Per-run operator diagnostics: static typed cause categories retained
    /// in service memory for this run.
    ///
    /// Correlation uses the same authenticated run path as every other
    /// per-run read (`run_dir_for`): unknown or malformed ids fail there
    /// before memory is consulted. Causes live only in the retained
    /// `RunRecord` (engine completion classes recorded at terminal
    /// settlement plus admission-snapshot cleanup evidence); an evicted or
    /// never-admitted run reports no causes. Nothing is read from or written
    /// to the journal, events, logs, or any other API surface.
    pub async fn run_diagnostics(&self, id: &str) -> Result<api::RunDiagnostics, ApiError> {
        // Authenticate the path first so an unknown id fails exactly like the
        // other per-run reads, without consulting or creating memory state.
        let _run_dir = self.run_dir_for(id).await?;
        let causes = self
            .inner
            .runs
            .read()
            .await
            .get(id)
            .map(|record| record.diagnostics.clone())
            .unwrap_or_default();
        Ok(api::RunDiagnostics {
            run_id: id.to_string(),
            causes,
        })
    }

    pub async fn snapshot(&self, id: String) -> Result<RunSnapshot, ApiError> {
        let memory = self.inner.runs.read().await.get(&id).cloned();
        let run_dir = match &memory {
            Some(record) => record.run_dir.clone(),
            None => self.run_dir_for(&id).await?,
        };
        let view = self.read_view(run_dir.clone()).await?; // Read before outputs.json for terminal consistency.
        #[cfg(test)]
        crate::tests::terminal_manifest::after_first_read(&run_dir);
        let directory = run_dir.clone();
        let artifacts = match memory.as_ref().and_then(|record| record.artifacts.clone()) {
            Some(artifacts) => {
                // In-memory manifests bypass the deployment-validated disk read, so
                // enforce the effective per-run runtime (explicit or deployment) here
                // without mutating the contract or its digest.
                if let Some(record) = memory.as_ref() {
                    engine::validate_output_manifest_with_runtime(
                        &artifacts,
                        &record.contract.manifest.runtime,
                    )
                    .map_err(api_internal)?;
                }
                Some(artifacts)
            }
            None => {
                let runtime = memory
                    .as_ref()
                    .map(|record| record.contract.manifest.runtime.clone())
                    .unwrap_or_default();
                self.blocking_read(move || {
                    read_optional_output_manifest_with_runtime(&directory, &runtime)
                })
                .await?
            }
        };
        #[cfg(test)]
        crate::tests::terminal_manifest::after_first_read(&run_dir);
        let journal_events = &view.events;
        self.assemble_snapshot_from_read(
            id,
            memory,
            &run_dir,
            SnapshotRead {
                events: journal_events,
                state: &view.state,
                include_private_question: true,
            },
            artifacts,
        )
        .await
    }

    /// Snapshot assembly from one already-read journal snapshot. Every
    /// durable derivation (fold, identity, queue key, metrics) folds
    /// the same in-memory values, so callers never re-scan the journal
    /// per field and the bundle path reuses this single read (E16).
    pub(super) async fn assemble_snapshot_from_read(
        &self,
        id: String,
        memory: Option<RunRecord>,
        run_dir: &Utf8Path,
        read: SnapshotRead<'_>,
        artifacts: Option<OutputManifest>,
    ) -> Result<RunSnapshot, ApiError> {
        let SnapshotRead {
            events: journal_events,
            state: disk_state,
            include_private_question,
        } = read;
        let contract_sha256 = match memory.as_ref() {
            Some(record) => Some(record.contract_sha256.clone()),
            None => Some(
                crate::summaries::run_identity_event(run_dir, journal_events)
                    .map(|(_, started)| started.contract_sha256.clone())
                    .map_err(api_internal)?,
            ),
        };
        let memory_priority = memory.as_ref().map(|record| record.priority);
        let memory_parent = memory
            .as_ref()
            .and_then(|record| record.parent_run_id.clone());
        // Prompt display falls back to the durable pending interaction
        // whenever memory holds none: for a run this process has not
        // rehydrated (a peer-owned or still-adopting run) and for an
        // adopting record whose engine has not re-issued its prompt yet.
        // The durable pending interaction is the same prompt the engine is
        // about to re-issue (same id, journaled continuation), answered
        // prompts clear it in the fold, so displaying it can neither show
        // stale work nor accept work the record cannot run: answers land
        // durably and the engine consumes them on start (E03).
        let durable_pending = disk_state.settled_pending();
        let durable_prompt = || match durable_pending.cloned() {
            Some(engine::Interaction::Question { question }) => (Some(question), None),
            Some(engine::Interaction::Confirmation { confirm }) => (None, Some(confirm)),
            None => (None, None),
        };
        let (mut question, mut confirm) = match memory.as_ref() {
            Some(record) => match (record.question.clone(), record.confirm.clone()) {
                (None, None) => durable_prompt(),
                found => found,
            },
            None => durable_prompt(),
        };
        // Never display a private question from memory alone: a peer may
        // already have accepted it or published a newer round.
        if let Some(engine::Interaction::Question { question: pending }) = durable_pending
            && engine::is_private_mcp_question(disk_state, &pending.id)
        {
            question = Some(if include_private_question {
                engine::hydrate_private_mcp_question(&run_meta_dir(run_dir), disk_state, pending)
                    .map_err(api_internal)?
            } else {
                engine::journal_question(pending).into_owned()
            });
            confirm = None;
        } else if question
            .as_ref()
            .is_some_and(|question| engine::is_private_mcp_question(disk_state, &question.id))
        {
            (question, confirm) = durable_prompt();
        }
        let state = project_run_status(
            disk_state,
            memory.as_ref(),
            question.is_some(),
            confirm.is_some(),
        );
        // Display the same durable instant used for ordering; memory is only
        // a fallback when the journal holds no instant (the read above already
        // succeeded, so an unreadable journal cannot occur here).
        let queued_at = if state == RunStatus::Queued {
            disk_state.queued_at.clone().or_else(|| {
                memory
                    .as_ref()
                    .and_then(|record| record.queued_at)
                    .map(|at| at.to_rfc3339())
            })
        } else {
            None
        };
        let (queue_position, queue_position_quality) =
            self.queue_position_for_status(&id, disk_state, state).await;
        // Disk-only snapshots (evicted or restarted runs) derive the
        // generator from the journal identity event, never from run_id
        // string parsing. An unresolvable owner fails the snapshot instead
        // of emitting an ownerless record for the client to guess about.
        let generator_id = memory
            .as_ref()
            .map(|record| record.contract.manifest.generator.id.clone())
            .or_else(|| disk_state.generator_id.clone())
            .ok_or_else(|| api_internal(format!("run `{id}` has no owning generator")))?;
        // Priority and parent derive from the same single read above, so
        // disk-only snapshots never trigger another scan of the journal.
        let (journal_priority, journal_parent) =
            (disk_state.priority, disk_state.parent_run_id.clone());
        let directory = run_dir.to_owned();
        let invalidation = self
            .blocking_work(move || crate::invalidation::read_invalidation(&directory))
            .await
            .map_err(ApiError::from)?;
        Ok(RunSnapshot {
            invalidation,
            run_id: id,
            state,
            seq: disk_state.last_seq,
            contract_sha256,
            generator_id,
            artifacts,
            question,
            confirm,
            queued_at,
            queue_position,
            queue_position_quality,
            priority: memory_priority.unwrap_or(journal_priority),
            parent_run_id: memory_parent.or(journal_parent),
            metrics: crate::summaries::read_run_metrics_from_view(journal_events, disk_state)
                .map_err(api_internal)?,
            labels: disk_state.labels.clone(),
            step_summaries: step_summaries_from_nodes(&disk_state.nodes),
            // Same state-free fold as the CLI summary: the diagnostic is
            // derived from this single journal read, never a stored reason.
            unresolved_effect: disk_state.has_unresolved_effect_diagnostic()
                && !disk_state.effects.is_empty(),
        })
    }

    /// Queue position for a snapshot that is already known to be Queued.
    /// Memory and disk queued runs share one FIFO: the position merges the
    /// live map with a bounded disk scan, regardless of where the target
    /// itself lives. Computing memory targets from memory alone would
    /// ignore disk-queued runs ahead of them and pin a stale 304 (E16).
    /// The target's priority and FIFO key come from the caller's single
    /// journal read, never a second scan.
    /// The disk half is served from a 1 s per-service cache shared across
    /// that service's subscribers (E12): one store scan per second per
    /// service instance, not one per snapshot.
    /// Memory-tracked runs (every local admission) are always merged fresh,
    /// so local subscribers never observe stale self-positions; only
    /// disk-only peer runs can lag, and the TTL (measured from scan start)
    /// bounds cache reuse rather than estimate age: a slow scan serves its
    /// earlier observation as Estimated, which delays position display
    /// without ever misordering execution (the scheduler never consults
    /// this cache).
    pub(super) async fn queued_position_for_snapshot(
        &self,
        id: &str,
        target: &RunState,
    ) -> Result<(Option<usize>, api::QueuePositionQuality), ServiceError> {
        // One read lock serves both sets so an admission interleaving
        // between two locks cannot shift followers (E16).
        let (memory_queued, memory_all_ids) = {
            let runs = self.inner.runs.read().await;
            let queued = runs
                .iter()
                .filter(|(_, record)| record.state == RunStatus::Queued)
                .map(|(run_id, record)| (run_id.clone(), record.priority, record.queued_at))
                .collect::<Vec<_>>();
            let all: std::collections::BTreeSet<String> = runs.keys().cloned().collect();
            (queued, all)
        };
        // Exclude every memory-tracked run from the disk candidates, not
        // just queued ones: a Running record's stale disk journal still
        // shows `run_queued`, and counting it would duplicate the live run
        // as an extra queued rival and shift positions (E16).

        let (target_priority, target_queued_at) = (
            target.priority,
            target
                .queued_at
                .as_deref()
                .and_then(|at| chrono::DateTime::parse_from_rfc3339(at).ok())
                .map(|at| at.with_timezone(&chrono::Utc)),
        );
        // The target may already be present in the memory set below; push
        // only when absent so followers are never shifted by a duplicate
        // entry. The completeness of the disk scan determines whether
        // the resulting position can be reported as exact.
        let mut order: Vec<QueueOrderEntry> = memory_queued;
        if !order.iter().any(|(run_id, _, _)| run_id == id) {
            order.push((id.to_string(), target_priority, target_queued_at));
        }
        // Disk candidates exclude every memory-tracked run plus the pushed
        // target (for disk-only snapshots): otherwise the target's own
        // directory would be counted twice (E16).
        let mut memory_ids: std::collections::BTreeSet<String> = memory_all_ids;
        for (run_id, _, _) in &order {
            memory_ids.insert(run_id.clone());
        }
        let (disk_entries, incomplete) = self.queued_disk_candidates(&memory_ids).await?;
        let estimated = incomplete
            || self.inner.run_store_mode == RunStoreMode::SharedFilesystem
            || !disk_entries.is_empty();
        order.extend(disk_entries);
        // Shared queue key with the scheduler, never a second inline
        // ordering that could drift from it (E12/E16).
        order.sort_by(|left, right| {
            crate::queue::queue_key(left.1, left.2, left.0.as_str()).cmp(&crate::queue::queue_key(
                right.1,
                right.2,
                right.0.as_str(),
            ))
        });
        Ok((
            order
                .iter()
                .position(|(run_id, _, _)| run_id == id)
                .map(|index| index + 1),
            if estimated {
                api::QueuePositionQuality::Estimated
            } else {
                api::QueuePositionQuality::Exact
            },
        ))
    }
}

/// Time-to-live for the queue disk-scan cache: one store scan per second.
/// Single owner for the bound so the pre-scan refresh check and the
/// serve-time expiry check below cannot drift apart.
const QUEUE_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(1);

/// Serve-time freshness boundary for a queue cache entry stamped at scan
/// start. Returns true once `now` is at least `ttl` past `at` (the boundary
/// itself counts as expired, so entries served as fresh are strictly
/// younger than the TTL). Takes `now` explicitly so the boundary is
/// unit-testable deterministically with backdated instants; saturates
/// instead of panicking if `at` lies in the future.
fn queue_entry_expired(
    at: std::time::Instant,
    now: std::time::Instant,
    ttl: std::time::Duration,
) -> bool {
    now.saturating_duration_since(at) >= ttl
}

/// Serve-time completeness for a cached queue scan: a scan that itself took
/// `>= TTL` (stamp already expired at serve time on a slow FS / large census)
/// is served marked incomplete so the position degrades to Estimated, never
/// as fresh. Single owner for the `incomplete || expired` decision so the
/// serve path in `queued_disk_candidates` and its test cannot drift apart.
fn queue_served_incomplete(cached: &QueueCache, now: std::time::Instant) -> bool {
    cached.incomplete || queue_entry_expired(cached.at, now, QUEUE_CACHE_TTL)
}

impl LocalService {
    /// Disk half of the display-only queue merge, coalesced across subscribers
    /// through a one-second service cache: one store scan per second,
    /// not one per snapshot. The cache holds raw on-disk candidates keyed
    /// by runs directory; the caller-side exclusion set (memory-tracked
    /// runs plus the target) is applied fresh on every call, so local
    /// admissions are never stale. Entries served as fresh are at most the
    /// TTL old measured from scan start: each entry expires 1 s after its
    /// scan began. A scan that itself takes >= TTL is already expired at
    /// serve time and is served marked incomplete (estimated position),
    /// never as fresh. A discretionary peer may still move during the scan
    /// itself. This delays position display without misordering
    /// execution (the scheduler never consults this cache). Stale display
    /// still serves the exact-body validator for up to the TTL by design:
    /// the snapshot ETag digests whatever body is served, so a lagging
    /// position yields a lagging-but-exact validator, never a mismatched
    /// one (E12/E16 trade-off; the strict validator lives in
    /// `server::conditional_response`). Errors are
    /// never cached: every failure re-scans on the next call.
    pub(super) async fn queued_disk_candidates(
        &self,
        exclude: &std::collections::BTreeSet<String>,
    ) -> Result<(Vec<QueueOrderEntry>, bool), ServiceError> {
        // The async guard coalesces concurrent refreshes for this service.
        // The filesystem work runs in the bounded blocking pool.
        let mut cache = self.inner.queue_cache.lock().await;
        if cache.as_ref().is_none_or(|entry| {
            queue_entry_expired(entry.at, std::time::Instant::now(), QUEUE_CACHE_TTL)
        }) {
            let directory = self.inner.runs_dir.clone();
            let cap = self.inner.deployment_policy.max_directory_scan_entries;
            let store = self.inner.read_store.clone();
            let scanned = self
                .blocking_work(move || Self::scan_queue_disk_candidates(&directory, cap, &store))
                .await?;
            *cache = Some(scanned);
        }
        let cached = cache.as_ref().expect("queue cache was refreshed");
        // A slow scan (slow FS / large census) can itself exceed the TTL:
        // the stamp is the scan start, so the entry is already expired at
        // serve time. Never serve it as fresh; the incomplete flag flows
        // into Estimated position quality via the existing logic. The next
        // call rescans anyway since the stamp is still the scan start.
        let served_incomplete = queue_served_incomplete(cached, std::time::Instant::now());
        Ok((
            cached
                .entries
                .iter()
                .filter(|(id, _, _)| !exclude.contains(id))
                .cloned()
                .collect(),
            served_incomplete,
        ))
    }

    /// One bounded store scan for queue-eligible disk runs (E16). A peer
    /// without a journal file is not a queued run. An unreadable or corrupt
    /// peer journal is skipped with a warning instead of failing an
    /// unrelated run's snapshot. Excluding any unreadable run marks the
    /// displayed position estimated. Recovery keeps
    /// the stricter fail-closed rule because it must execute from what it
    /// reads; this read path only displays order.
    /// The started-vs-queued comparison reads both markers from the same
    /// per-peer journal snapshot, so no intra-peer TOCTOU exists; a peer
    /// may still move during the scan itself. The 1 s cache bound runs
    /// from scan start: every return below is stamped with the scan-start
    /// instant, so the entry expires 1 s after the scan began (E16).
    pub(super) fn scan_queue_disk_candidates(
        runs_dir: &Utf8Path,
        max_entries: usize,
        store: &crate::read_store::ReadStore,
    ) -> Result<QueueCache, ServiceError> {
        let started_at = std::time::Instant::now();
        let mut entries = Vec::new();
        let mut scanned = 0_usize;
        let mut incomplete = None;
        let read_dir = match std::fs::read_dir(runs_dir) {
            Ok(read_dir) => read_dir,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(QueueCache {
                    at: started_at,
                    entries,
                    incomplete: false,
                });
            }
            Err(error) => return Err(error.into()),
        };
        for entry in read_dir {
            let entry = entry?;
            if crate::run_dirs::is_coordination_entry(&entry) {
                continue;
            }
            scanned = scanned.saturating_add(1);
            if scanned > max_entries {
                // Graceful degrade: stop scanning, keep capped peers, flag
                // truncation explicitly instead of failing the snapshot.
                incomplete = Some("scan_limit");
                break;
            }
            let Some(file_name) = entry.file_name().to_str().map(str::to_owned) else {
                // Non-UTF8 run dirs never match memory ids via lossy conversion (E16).
                continue;
            };
            let run_dir = Utf8PathBuf::from_path_buf(entry.path()).map_err(|path| {
                ServiceError::Invalid(format!("run path is not UTF-8: {}", path.display()))
            })?;
            if !is_regular_directory(&run_dir)? {
                continue;
            }
            let journal_path = crate::summaries::run_meta_dir(&run_dir).join("journal.jsonl");
            let symlink_meta = match std::fs::symlink_metadata(&journal_path) {
                Ok(meta) => meta,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    incomplete = Some("peer_skipped");
                    crate::lifecycle::lifecycle_failure!(
                        warn,
                        "queue_scan_peer_journal_uninspectable",
                        "inspect_peer_journal",
                        object = journal_path.as_str(),
                        crate::lifecycle::io_fields(&error),
                        "skipping uninspectable peer journal in queue scan"
                    );
                    continue;
                }
            };
            if !symlink_meta.is_file() {
                continue;
            }
            let view = match store.read(&run_dir) {
                Ok(view) => view,
                Err(error) => {
                    incomplete = Some("peer_skipped");
                    crate::lifecycle::lifecycle_failure!(
                        warn,
                        "queue_scan_peer_journal_unreadable",
                        "read_peer_journal",
                        object = journal_path.as_str(),
                        error.diagnostic_fields(),
                        "skipping unreadable peer journal in queue scan"
                    );
                    continue;
                }
            };
            let folded = &view.state;
            if folded.terminal.is_some()
                || folded.settled_pending().is_some()
                || folded.cancel_requested
            {
                continue;
            }
            // Count only actually-queued disk runs: a journal with a
            // `run_started` newer than its latest `run_queued` is
            // executing elsewhere, not queued behind the target (E16).
            // Preempted runs carry a newer `run_queued` and count.
            if view.last_started > view.last_queued {
                continue;
            }
            let state = folded;
            let queued_at = state
                .queued_at
                .as_deref()
                .and_then(|at| chrono::DateTime::parse_from_rfc3339(at).ok())
                .map(|at| at.with_timezone(&chrono::Utc));
            entries.push((file_name, state.priority, queued_at));
        }
        if let Some(cause) = incomplete {
            // The API marks this position estimated; operators also receive
            // the scan diagnostics.
            crate::lifecycle::lifecycle_failure!(
                warn,
                "queue_scan_incomplete",
                "scan_queue_disk_candidates",
                object = runs_dir.as_str(),
                (cause, None, None),
                "queue scan is incomplete; snapshot positions are estimates"
            );
        }
        Ok(QueueCache {
            at: started_at,
            entries,
            incomplete: incomplete.is_some(),
        })
    }
    async fn queue_position_for_status(
        &self,
        id: &str,
        disk_state: &RunState,
        state: RunStatus,
    ) -> (Option<usize>, api::QueuePositionQuality) {
        if state != RunStatus::Queued {
            return (None, api::QueuePositionQuality::Unavailable);
        }
        match self.queued_position_for_snapshot(id, disk_state).await {
            Ok(position) => position,
            Err(error) => {
                crate::lifecycle::lifecycle_failure!(
                    warn,
                    "queue_position_unavailable",
                    "queued_position_for_snapshot",
                    run_id = id,
                    error.diagnostic_fields(),
                    "queue position is unavailable"
                );
                (None, api::QueuePositionQuality::Unavailable)
            }
        }
    }

    /// Lightweight queue freshness read: the run's current state plus the
    /// display-only queue position while `Queued`. Reuses the merged
    /// live-plus-disk ordering and its 1 s disk cache from
    /// [`Self::queued_position_for_snapshot`] (same FIFO key as the
    /// scheduler via `crate::queue::queue_key`); no second sort, and no
    /// artifact or metric materialization. Unknown ids fail exactly like
    /// the other per-run reads via `run_dir_for`. A position that cannot
    /// be derived degrades to `Unavailable` like snapshots instead of
    /// failing the read.
    pub async fn run_queue_position(&self, id: String) -> Result<api::RunQueuePosition, ApiError> {
        let run_dir = self.run_dir_for(&id).await?;
        let view = self.read_view(run_dir).await?;
        let state = {
            let runs = self.inner.runs.read().await;
            let memory = runs.get(&id);
            let (has_question, has_confirm) = pending_interaction_presence(&view.state, memory);
            project_run_status(&view.state, memory, has_question, has_confirm)
        };
        let (queue_position, queue_position_quality) = self
            .queue_position_for_status(&id, &view.state, state)
            .await;
        Ok(api::RunQueuePosition {
            run_id: id,
            state,
            queue_position,
            queue_position_quality,
        })
    }

    /// Cost metrics for one run with a USD estimate and pricing coverage.
    pub async fn run_cost_metrics(&self, id: String) -> Result<RunCostMetrics, ApiError> {
        let run_dir = self.run_dir_for(&id).await?;
        let view = self.read_view(run_dir.clone()).await?;
        let state = &view.state;
        let journal_events = &view.events;
        let metrics = crate::summaries::read_run_metrics_from_view(journal_events, state)
            .map_err(api_internal)?;
        let memory_state = self
            .inner
            .runs
            .read()
            .await
            .get(&id)
            .map(|record| record.state);
        // Pricing coverage degrades loudly, never silently: an unloadable
        // contract reports totals as potentially understated instead of
        // failing metrics the journal already supports. A conservative
        // cache-split settlement degrades the same signal: the total is an
        // exact-or-higher estimate, not an exact metering. A durable
        // `llm_cost_unresolved` liability degrades it as well: known tokens
        // with unknown dollars keep the subtotal from reading as fully
        // priced, the same liability reporting the CLI costs path applies.
        let priced = !state.budget.unresolved_search_cost
            && !state.budget.unresolved_llm_cost
            && !settled_cost_is_estimated(journal_events)
            && pricing_coverage_or_unpriced(
                &id,
                self.pricing_covered(journal_events, &run_dir).await,
            );
        Ok(RunCostMetrics {
            run_id: id,
            state: state
                .terminal
                .as_ref()
                .map(crate::lifecycle::terminal_status)
                .or(memory_state)
                .unwrap_or(RunStatus::Queued),
            cost_usd: metrics
                .as_ref()
                .map(|metrics| metrics.cost_microusd as f64 / 1_000_000.0),
            metrics,
            priced,
        })
    }

    /// True when every billed LLM call resolves to contract pricing; unpriced
    /// calls may understate the total. Takes already-read events.
    pub(super) async fn pricing_covered(
        &self,
        events: &[api::RunEvent],
        run_dir: &Utf8Path,
    ) -> Result<bool, RunFailure> {
        let calls: Vec<(&str, &str, u64, u64)> = events
            .iter()
            .filter_map(|event| match &event.data {
                RunEventData::LlmCall(data) => Some((
                    data.provider.as_str(),
                    data.model.as_str(),
                    data.tokens.input.saturating_add(data.tokens.output),
                    data.cost_microusd,
                )),
                _ => None,
            })
            .collect();
        if calls.is_empty() {
            return Ok(true);
        }
        let directory = run_dir.to_owned();
        let contract = self
            .blocking_work(move || {
                Ok(Contract::load(crate::summaries::run_generator_root(
                    &directory,
                )?))
            })
            .await
            .map_err(RunFailure::internal("run_generator_root", "run_metadata"))?
            .map_err(pricing_contract_failure)?;
        let priced: Vec<(String, String)> = contract
            .manifest
            .llm
            .as_ref()
            .map(|llm| {
                llm.models
                    .iter()
                    .chain(llm.model.as_ref())
                    .filter(|model| {
                        model.input_cost_per_million_usd.is_some()
                            && model.output_cost_per_million_usd.is_some()
                    })
                    .map(|model| (model.provider.clone(), model.model.clone()))
                    .collect()
            })
            .unwrap_or_default();
        Ok(calls.into_iter().all(|(provider, model, tokens, cost)| {
            tokens == 0
                || cost > 0
                || priced.iter().any(|(entry_provider, entry_model)| {
                    entry_provider == provider && entry_model == model
                })
        }))
    }
}

fn pricing_contract_failure(error: ContractError) -> RunFailure {
    match error {
        ContractError::Read { source, .. } => {
            RunFailure::internal("read_manifest", contract::MANIFEST_FILE)(ServiceError::Io(source))
        }
        other => RunFailure::api(
            "load_run_contract",
            contract::MANIFEST_FILE,
            api_internal(other),
        ),
    }
}

/// True when any settled LLM charge is a conservative cache-split estimate
/// rather than an exact metering. Both settled call charges and settled
/// failed-attempt charges carry the marker; an unpriced (absent) charge is
/// not estimated, it is unknown.
fn settled_cost_is_estimated(events: &[api::RunEvent]) -> bool {
    events.iter().any(|event| match &event.data {
        api::RunEventData::LlmCall(data) => data.cost_estimated,
        api::RunEventData::LlmRouteFailed(data) => {
            data.cost_estimated && data.cost_microusd.is_some()
        }
        _ => false,
    })
}

fn pricing_coverage_or_unpriced(run_id: &str, coverage: Result<bool, RunFailure>) -> bool {
    match coverage {
        Ok(priced) => priced,
        Err(error) => {
            lifecycle_failure!(
                warn,
                "pricing_coverage_failed",
                error.operation,
                run_id = run_id,
                error.fields,
                "pricing coverage check failed; reporting unpriced",
                object = error.object
            );
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn queued_at_scan_reports_open_errors_but_not_absence() {
        use crate::tests::support::{TempGuard, temp_run_dir};
        let root = TempGuard(temp_run_dir("queue-open"));
        std::fs::create_dir_all(&root.0).unwrap();
        let meta = root.0.join("meta");
        let journal = meta.join("journal.jsonl");
        let diagnostics = crate::tests::cancel_observation::ObservationDiagnostics::default();
        let _subscriber = tracing::subscriber::set_default(diagnostics.clone());
        assert!(crate::summaries::read_last_queued_at(&root.0).is_none());
        assert!(diagnostics.0.lock().unwrap().is_empty());

        // Windows can report a file ancestor as NotFound. Opening a directory
        // as a file there fails instead, without relying on permissions.
        #[cfg(windows)]
        std::fs::create_dir_all(&journal).unwrap();
        #[cfg(not(windows))]
        std::fs::write(meta, "not a directory").unwrap();
        let error = std::fs::File::open(&journal).unwrap_err();
        assert_ne!(error.kind(), std::io::ErrorKind::NotFound);
        assert!(crate::summaries::read_last_queued_at(&root.0).is_none());
        let events = diagnostics.0.lock().unwrap();
        assert!(
            events.iter().any(|e| e.contains("queued_at_scan_failed")
                && e.contains("read_last_queued_at")
                && e.contains(&policy::sanitize_diagnostic_value(journal.as_str()))
                && e.contains("cause=\"io\"")
                && e.contains(&format!("failure_kind=Some({:?})", error.kind()))
                && e.contains(&format!("os_code={:?}", error.raw_os_error()))),
            "{events:?}"
        );
    }

    #[test]
    fn queue_scan_diagnostics_distinguish_skipped_peer_from_scan_limit() {
        use crate::tests::support::{TempGuard, temp_run_dir};
        let root = TempGuard(temp_run_dir("queue-scan"));
        let meta = root.0.join("credential-SENTINEL_PATH/meta");
        std::fs::create_dir_all(&meta).unwrap();
        std::fs::write(meta.join("journal.jsonl"), "SENTINEL_PAYLOAD\n").unwrap();
        let diagnostics = crate::tests::cancel_observation::ObservationDiagnostics::default();
        let _subscriber = tracing::subscriber::set_default(diagnostics.clone());
        let store = crate::read_store::ReadStore::new(1, 4096);
        for cap in [1, 0] {
            let scan = LocalService::scan_queue_disk_candidates(&root.0, cap, &store).unwrap();
            assert!(scan.incomplete && scan.entries.is_empty());
        }
        assert!(crate::summaries::read_last_queued_at(meta.parent().unwrap()).is_none());
        let events = diagnostics.0.lock().unwrap();
        assert!(events.iter().all(|e| !e.contains("SENTINEL")), "{events:?}");
        for (code, operation) in [
            ("queue_scan_peer_journal_unreadable", "read_peer_journal"),
            ("queued_at_scan_failed", "read_last_queued_at"),
        ] {
            assert!(
                events.iter().any(|e| e.contains(code)
                    && e.contains(operation)
                    && e.contains("cause=")
                    && e.contains(root.0.as_str())
                    && e.contains("[REDACTED]")
                    && e.contains("journal.jsonl")),
                "{events:?}"
            );
        }
        for cause in ["peer_skipped", "scan_limit"] {
            assert!(
                events
                    .iter()
                    .any(|e| e.contains("queue_scan_incomplete") && e.contains(cause)),
                "{events:?}"
            );
        }
    }

    #[test]
    fn queue_entry_expiry_boundary_is_deterministic() {
        // Pins the serve-time freshness boundary behind
        // `queued_disk_candidates`: fresh strictly below the TTL, expired
        // at exactly the TTL and beyond. `now` is passed explicitly so no
        // sleep is needed; backdated instants make the boundary
        // deterministic. Under the old serve-unconditionally semantics (or
        // a `>` instead of `>=` boundary) the at-TTL assertion fails: a
        // scan that took exactly the TTL would wrongly serve as fresh.
        let ttl = QUEUE_CACHE_TTL;
        let now = std::time::Instant::now();
        assert!(!queue_entry_expired(now, now, ttl));
        let fresh_at = now - (ttl - std::time::Duration::from_millis(10));
        assert!(!queue_entry_expired(fresh_at, now, ttl));
        let at_ttl = now - ttl;
        assert!(queue_entry_expired(at_ttl, now, ttl));
        let beyond = now - (ttl + std::time::Duration::from_secs(1));
        assert!(queue_entry_expired(beyond, now, ttl));
        // A stamp in the future never reads as expired (saturating).
        assert!(!queue_entry_expired(
            now + std::time::Duration::from_secs(1),
            now,
            ttl
        ));
    }

    #[test]
    fn slow_queue_scan_is_served_incomplete_never_fresh() {
        // Exercises the production serve decision in `queued_disk_candidates`
        // via `queue_served_incomplete`: a scan whose scan-start stamp is
        // already TTL-old at serve time (the scan itself took >= TTL on a
        // slow FS / large census) must surface as incomplete so the position
        // degrades to Estimated. Removing the expiry downgrade from
        // `queue_served_incomplete` must fail this test.
        let now = std::time::Instant::now();
        let slow_scan = super::super::QueueCache {
            at: now - QUEUE_CACHE_TTL,
            entries: Vec::new(),
            incomplete: false,
        };
        assert!(
            queue_served_incomplete(&slow_scan, now),
            "a scan that took >= TTL must be served incomplete"
        );
        let fast_scan = super::super::QueueCache {
            at: now,
            entries: Vec::new(),
            incomplete: false,
        };
        assert!(
            !queue_served_incomplete(&fast_scan, now),
            "a fresh scan must be served fresh"
        );
    }

    #[test]
    fn queue_scan_stamp_uses_scan_start() {
        use crate::tests::support::{TempGuard, temp_run_dir};
        // Only pins stamping, not the freshness bound: every
        // `scan_queue_disk_candidates` return stamps the scan-start
        // instant, so the stamp falls inside the call window. This passes
        // for a fast scan under either stamping (start or end); the
        // freshness bound itself is pinned by
        // `queue_entry_expiry_boundary_is_deterministic` and enforced at
        // serve time in `queued_disk_candidates`
        // (`slow_queue_scan_is_served_incomplete_never_fresh`).
        let store = crate::read_store::ReadStore::new(1, 4096);
        let missing = TempGuard(temp_run_dir("queue-scan-stamp-missing"));
        let before = std::time::Instant::now();
        let scan = LocalService::scan_queue_disk_candidates(&missing.0, 64, &store).unwrap();
        let after = std::time::Instant::now();
        assert!(!scan.incomplete && scan.entries.is_empty());
        assert!(scan.at >= before && scan.at <= after);
        assert!(scan.at.elapsed() < std::time::Duration::from_secs(1));

        let root = TempGuard(temp_run_dir("queue-scan-stamp"));
        std::fs::create_dir_all(&root.0).unwrap();
        let before = std::time::Instant::now();
        let scan = LocalService::scan_queue_disk_candidates(&root.0, 64, &store).unwrap();
        let after = std::time::Instant::now();
        assert!(!scan.incomplete && scan.entries.is_empty());
        assert!(scan.at >= before && scan.at <= after);
        assert!(scan.at.elapsed() < std::time::Duration::from_secs(1));
    }

    #[test]
    fn pricing_coverage_fallback_logs_no_contract_error_details() {
        let temp = crate::tests::support::TempGuard(crate::tests::support::temp_run_dir(
            "pricing-coverage-log",
        ));
        let root = &temp.0;
        std::fs::create_dir_all(root).unwrap();
        let manifest = root.join(contract::MANIFEST_FILE);
        std::fs::write(&manifest, "SENTINEL_PARSER_DETAIL = [\n").unwrap();
        let diagnostics = crate::tests::cancel_observation::ObservationDiagnostics::default();
        let _subscriber = tracing::subscriber::set_default(diagnostics.clone());
        for operation in ["load_run_contract", "read_manifest"] {
            let error = Contract::load(root).unwrap_err();
            assert!(error.to_string().contains(manifest.as_str()));
            assert!(!pricing_coverage_or_unpriced(
                "pricing-run",
                Err(pricing_contract_failure(error))
            ));
            let warning = diagnostics.0.lock().unwrap().pop().unwrap();
            for field in [
                "pricing_coverage_failed",
                operation,
                contract::MANIFEST_FILE,
                "pricing-run",
                "reporting unpriced",
            ] {
                assert!(warning.contains(field), "{warning}");
            }
            assert!(
                !warning.contains(manifest.as_str()) && !warning.contains("SENTINEL_PARSER_DETAIL"),
                "{warning}"
            );
            if operation == "read_manifest" {
                assert!(warning.contains("failure_kind=Some(NotFound)"), "{warning}");
            } else {
                std::fs::remove_file(&manifest).unwrap();
            }
        }
    }

    #[test]
    fn step_summaries_project_folded_outcomes_and_canonical_paths() {
        let mut state = RunState::default();
        for event in [
            json!({"t":"step_finished", "seq":1, "node":"successful", "status":"success", "output":"live output"}),
            json!({"t":"step_finished", "seq":2, "node":"failed", "status":"failed", "reason":{"code":"check_failed", "message":"check failed"}}),
            json!({"t":"step_skipped", "seq":3, "node":"skipped", "reason":{"code":"when_false", "message":"condition was false"}}),
            json!({"t":"step_finished", "seq":4, "node":"each[0]/emit", "status":"success"}),
            json!({"t":"step_finished", "seq":5, "node":"each[1]/emit", "status":"success"}),
            json!({"t":"step_finished", "seq":6, "node":"build@repair.2/fix", "status":"repaired"}),
        ] {
            state.apply(&event).expect("journal event should fold");
        }

        // Deliberately make the live ValueBag disagree with the durable fold.
        // Snapshot summaries must reflect NodeOutcome, not transient values.
        for path in state.nodes.keys() {
            state.vars.set_step_outcome(
                path.as_str(),
                "failed",
                Some(json!({"code":"execution_failed", "message":"transient value"})),
            );
        }
        let summaries = step_summaries_from_nodes(&state.nodes);
        assert_eq!(summaries.len(), 6);
        assert_eq!(
            summaries["successful"].status,
            api::StepSummaryStatus::Success
        );
        assert_eq!(summaries["successful"].reason, None);
        assert_eq!(
            serde_json::to_value(&summaries["successful"]).unwrap(),
            json!({"status":"success", "reason":null})
        );

        assert_eq!(summaries["failed"].status, api::StepSummaryStatus::Failed);
        assert_eq!(
            serde_json::to_value(summaries["failed"].status).unwrap(),
            json!("failed")
        );
        assert_eq!(
            summaries["failed"]
                .reason
                .as_ref()
                .map(|detail| detail.code),
            Some(model::FailureCode::CheckFailed)
        );
        assert_eq!(
            summaries["failed"].reason.as_ref().unwrap().message,
            "check failed"
        );
        assert_eq!(summaries["skipped"].status, api::StepSummaryStatus::Skipped);
        assert_eq!(
            summaries["skipped"]
                .reason
                .as_ref()
                .map(|detail| detail.code),
            Some(model::FailureCode::WhenFalse)
        );
        assert!(summaries["skipped"].reason.is_some());

        assert_eq!(
            summaries["each[0]/emit"].status,
            api::StepSummaryStatus::Success
        );
        assert_eq!(
            summaries["each[1]/emit"].status,
            api::StepSummaryStatus::Success
        );
        assert!(summaries.contains_key("build@repair.2/fix"));
        assert_eq!(
            summaries["build@repair.2/fix"].status,
            api::StepSummaryStatus::Success,
            "repaired outcomes map to terminal success without rewriting the canonical path"
        );
        assert_eq!(
            summaries
                .keys()
                .filter(|path| path.starts_with("each["))
                .count(),
            2,
            "each canonical foreach child path must occupy its own map entry"
        );
    }

    /// Typed journal I/O must survive the snapshot read mapping without
    /// message-text matching: `JournalIo` operation/path, diagnostic cause,
    /// and OS kind/code are asserted through typed accessors only.
    #[test]
    fn snapshot_journal_io_stays_typed_without_message_text() {
        use camino::Utf8PathBuf;
        let path = Utf8PathBuf::from("/fixture/snapshot/journal.jsonl");
        let source = std::io::Error::from_raw_os_error(2);
        let kind = source.kind();
        let os_code = source.raw_os_error();
        let io = std::io::Error::new(
            kind,
            engine::JournalIo {
                operation: "read_journal",
                path: path.clone(),
                source,
            },
        );
        let error = map_snapshot_journal_error(engine::JournalError::Io(io), None);
        let crate::types::ServiceError::Io(io) = &error else {
            panic!("snapshot I/O must stay typed, got {error:?}");
        };
        let context = engine::JournalIo::context(io).expect("I/O must carry operation and path");
        assert_eq!(context.operation, "read_journal");
        assert_eq!(context.path, path);
        let (cause, failure_kind, code) = error.diagnostic_fields();
        assert_eq!(cause, "io");
        assert_eq!(failure_kind, Some(kind));
        assert_eq!(code, os_code);
        assert_eq!(engine::JournalIo::os_code(io), os_code);
    }

    #[test]
    fn snapshot_journal_bundle_limit_stays_too_large() {
        let error = map_snapshot_journal_error(
            engine::JournalError::LimitExceeded {
                resource: "total journal",
                actual: 9,
                limit: 7,
            },
            Some(7),
        );
        assert!(matches!(
            error,
            crate::types::ServiceError::TooLarge {
                actual: 9,
                limit: 7
            }
        ));
    }

    #[test]
    fn snapshot_journal_race_stays_precondition_failed() {
        let error = map_snapshot_journal_error(
            engine::JournalError::PreconditionFailed("fixture-race".into()),
            None,
        );
        assert!(matches!(
            error,
            crate::types::ServiceError::PreconditionFailed(_)
        ));
        let (cause, failure_kind, os_code) = error.diagnostic_fields();
        assert_eq!(cause, "precondition_failed");
        assert_eq!(failure_kind, None);
        assert_eq!(os_code, None);
    }
}
