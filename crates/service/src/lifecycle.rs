use crate::artifacts::api_internal;
use crate::queue::{PriorityPermits, queue_head};
use crate::run_dirs::{
    app_registry, claim_run_execution_owner, is_regular_directory, is_regular_file,
    lock_runs_directory, lock_runs_directory_shared, try_lock_run_execution,
    try_lock_store_maintenance,
};
use crate::summaries::{rehydrate_runs_with_effects, run_meta_dir, run_workspace_dir};
use crate::types::{
    LocalService, LocalServiceInner, RunRecord, RunStoreMode, ServiceDeploymentPolicy,
    ServiceError, ServiceSnapshotSource, SharedRecoveryStatus,
};
use api::RunEvent;
use api::{ApiError, McpAuthorizationStart, McpServerList, McpServerSummary, RunStatus};
use camino::{Utf8Path, Utf8PathBuf};
use contract::Contract;
use engine::{Engine, Progress, RunOptions};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::{RwLock, broadcast};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

mod direct;
mod shared_recovery;

// Error displays can contain journal payloads, model data or arbitrary peer input.
macro_rules! lifecycle_failure {
    ($level:ident, $code:literal, $operation:expr, $field:ident = $id:expr,
     $fields:expr, $message:literal $(, $key:ident = $value:expr)* $(,)?) => {{
        let (cause, failure_kind, os_code): $crate::lifecycle::FailureFields = $fields;
        tracing::$level!(
            diagnostic_code = $code,
            operation = $operation,
            $field = %policy::sanitize_diagnostic_value(&$id),
            cause,
            failure_kind = ?failure_kind,
            os_code = ?os_code,
            $($key = $value,)*
            $message
        );
    }};
}

pub(crate) use lifecycle_failure;

pub(crate) type FailureFields = (&'static str, Option<std::io::ErrorKind>, Option<i32>);

pub(crate) fn io_fields(error: &std::io::Error) -> FailureFields {
    ("io", Some(error.kind()), engine::JournalIo::os_code(error))
}

pub(crate) fn cgroup_fields(error: &engine::host_cgroup::HostCgroupError) -> FailureFields {
    use engine::host_cgroup::HostCgroupError::*;
    let cause = match error {
        Config(_) => "config",
        Bind(_) => "bind",
        Identity(_) => "identity",
        Cleanup(_) => "cleanup",
        Io(io) => return io_fields(io),
        Json(e) => return ("json", e.io_error_kind(), None),
    };
    (cause, None, None)
}

pub(crate) fn journal_fields(error: &engine::JournalError) -> FailureFields {
    use engine::JournalError::*;
    let cause = match error {
        Io(io) => return io_fields(io),
        Json(e) | InvalidLine { source: e, .. } => return ("json", e.io_error_kind(), None),
        InvalidPayload => "invalid_payload",
        InvalidEvent(_) => "invalid_event",
        PreconditionFailed(_) => "precondition_failed",
        InvalidAnswer(_) => "invalid_answer",
        LimitExceeded { .. } => "limit_exceeded",
        EventCountExceeded { .. } => "event_count_exceeded",
        InvalidLimit { .. } => "invalid_limit",
    };
    (cause, None, None)
}

pub(crate) fn writer_target(io: &std::io::Error) -> Option<(&'static str, Box<str>)> {
    let context = engine::JournalIo::context(io)?;
    Some((
        context.operation,
        policy::sanitize_diagnostic_value(context.path.as_str()).into(),
    ))
}

macro_rules! log_append_failure {
    ($code:literal, $run_id:expr, $error:expr, $message:literal $(,)?) => {{
        let error = $error;
        let target = match error {
            engine::JournalError::Io(io) => writer_target(io),
            _ => None,
        };
        let (operation, object) =
            target.unwrap_or_else(|| ("append_single_event", "journal.jsonl".into()));
        lifecycle_failure!(
            error,
            $code,
            operation,
            run_id = $run_id,
            journal_fields(error),
            $message,
            object = object
        );
    }};
}

fn log_lease_failure(run_id: &str, error: &ServiceError) {
    lifecycle_failure!(
        error,
        "run_execution_lease_acquire_failed",
        "try_lock_run_execution",
        run_id = run_id,
        error.diagnostic_fields(),
        "failed to acquire run execution lease"
    );
}

fn log_gc_failure(runs_dir: &Utf8Path, error: &ServiceError) {
    lifecycle_failure!(
        error,
        "retention_gc_task_failed",
        "collect_retained_runs_with_retry",
        object = runs_dir.as_str(),
        error.diagnostic_fields(),
        "run retention failed; ending GC task"
    );
}

/// OAuth state held until its response has been successfully prepared.
pub struct PreparedMcpAuthorization {
    prepared: llm::PreparedMcpAuthorization,
}

impl PreparedMcpAuthorization {
    /// Build the response before publishing OAuth state; errors preserve any
    /// previously delivered flow.
    pub async fn commit_with<T, E>(
        self,
        prepare_response: impl FnOnce(&McpAuthorizationStart) -> Result<T, E>,
    ) -> Result<T, E> {
        self.prepared
            .commit_with(|url| {
                let authorization = McpAuthorizationStart {
                    authorization_url: url.to_owned(),
                };
                prepare_response(&authorization)
            })
            .await
    }
}

/// Retry after 2, 4, ... 64 rescan periods, then stay capped. Saturating
/// duration arithmetic also supports very large configured cadences.
fn recovery_retry_delay(interval: std::time::Duration, failures: u32) -> std::time::Duration {
    interval.saturating_mul(1_u32 << failures.min(6))
}

/// Maps a durable terminal outcome to its display status. Every memory
/// convergence from journal truth goes through this one mapping so peers
/// never disagree on what a terminal journal means (B10).
pub(crate) fn terminal_status(terminal: &engine::TerminalState) -> RunStatus {
    match terminal {
        engine::TerminalState::Succeeded => RunStatus::Succeeded,
        engine::TerminalState::Failed => RunStatus::Failed,
        engine::TerminalState::Canceled => RunStatus::Canceled,
        engine::TerminalState::Interrupted => RunStatus::Interrupted,
    }
}

impl LocalService {
    /// Frozen capacity of each per-run live event broadcast channel.
    pub fn live_event_channel_capacity(&self) -> usize {
        self.inner.deployment_policy.live_event_channel_capacity
    }

    /// Delegates to the shared live-event channel constructor with this
    /// service's frozen deployment capacity. Fresh-run admission sites and
    /// the capacity probe use this method; recovery rehydration calls the
    /// shared constructor directly because it runs before a `LocalService`
    /// exists.
    pub(crate) fn new_live_event_channel(
        &self,
    ) -> (broadcast::Sender<RunEvent>, broadcast::Receiver<RunEvent>) {
        crate::types::new_live_event_channel(
            self.inner.deployment_policy.live_event_channel_capacity,
        )
    }

    /// Observes the frozen capacity by calling the same
    /// `LocalService::new_live_event_channel` method that fresh-run admission
    /// uses; the probe itself performs no admission. Recovery rehydration
    /// calls the shared constructor directly before a `LocalService` exists
    /// and is not exercised by this probe. A caller that bypasses the
    /// constructor with a different capacity is not detected.
    ///
    /// More sends than the accepted maximum force the receiver to lag;
    /// `Lagged(n)` reports the overwritten messages, so the remainder is what
    /// the channel retained.
    pub fn live_event_channel_capacity_probe(&self) -> usize {
        let (sender, mut receiver) = self.new_live_event_channel();
        let sent = policy::MAX_LIVE_EVENT_CHANNEL_CAPACITY + 1;
        for seq in 0..sent as u64 {
            sender
                .send(RunEvent::lagged("capacity-probe", seq))
                .expect("probe channel has a receiver");
        }
        match receiver.try_recv() {
            Err(broadcast::error::TryRecvError::Lagged(missed)) => sent - missed as usize,
            _ => unreachable!("sends exceed the accepted channel capacity"),
        }
    }

    /// Freezes deployment policy before recovery or resident tasks can see it (E04).
    pub fn with_generator_roots_policy_and_store_mode(
        generator_roots: Vec<Utf8PathBuf>,
        runs_dir: Utf8PathBuf,
        providers_path: Option<Utf8PathBuf>,
        max_active_runs: usize,
        max_tracked_runs: usize,
        run_store_mode: RunStoreMode,
        policy: ServiceDeploymentPolicy,
    ) -> Result<Self, ServiceError> {
        let llm_runtime = crate::run_dirs::load_llm_runtime_with_container_timeouts(
            providers_path.as_deref(),
            policy.container_timeouts,
        )?;
        Self::with_generator_roots_policy_and_store_mode_and_runtime(
            generator_roots,
            runs_dir,
            llm_runtime,
            max_active_runs,
            max_tracked_runs,
            run_store_mode,
            policy,
        )
    }

    /// Builds the service with a provider runtime already validated during
    /// server preflight. The runtime is the same instance used to decide boot
    /// readiness, so service construction cannot defer registry refusal.
    pub fn with_generator_roots_policy_and_store_mode_and_runtime(
        generator_roots: Vec<Utf8PathBuf>,
        runs_dir: Utf8PathBuf,
        llm_runtime: Arc<llm::LlmRuntime>,
        max_active_runs: usize,
        max_tracked_runs: usize,
        run_store_mode: RunStoreMode,
        policy: ServiceDeploymentPolicy,
    ) -> Result<Self, ServiceError> {
        Self::build_service(
            generator_roots,
            runs_dir,
            llm_runtime,
            max_active_runs,
            max_tracked_runs,
            run_store_mode,
            policy,
        )
    }

    /// Shared construction core: validates limits, locks, rehydrates, and freezes
    /// the deployment policy atomically after provider runtime validation (E04).
    ///
    /// Host ordering contract (E04): provider registry parsing and runtime
    /// validation precede directory creation; construction then locks and
    /// rehydrates, but starts no resident task or recovery. The host builds
    /// the HTTP router next and starts recovery only after it succeeds, so a
    /// refused router drops the service with zero recovered side effects.
    /// No resident or recovery work may run before router success.
    fn build_service(
        generator_roots: Vec<Utf8PathBuf>,
        runs_dir: Utf8PathBuf,
        llm_runtime: Arc<llm::LlmRuntime>,
        max_active_runs: usize,
        max_tracked_runs: usize,
        run_store_mode: RunStoreMode,
        policy: ServiceDeploymentPolicy,
    ) -> Result<Self, ServiceError> {
        if policy.gc_retry_attempts == 0 {
            return Err(ServiceError::Invalid(
                "gc_retry_attempts must be nonzero".into(),
            ));
        }
        if max_active_runs == 0 {
            return Err(ServiceError::Invalid(
                "max_active_runs must be greater than zero".into(),
            ));
        }
        if max_tracked_runs < max_active_runs {
            return Err(ServiceError::Invalid(format!(
                "max_tracked_runs must be at least max_active_runs ({max_active_runs})"
            )));
        }
        let mut roots = generator_roots;
        if roots.is_empty() {
            roots.push(Utf8PathBuf::from("generators"));
        }
        // The runs directory itself (not its contents) is created here; the
        // lock file inside it is created by the lock call below. On lock
        // contention nothing is removed: unlinking a locked path would let
        // a later boot lock a fresh inode while the holder still owns the
        // old one (split brain). A refused boot therefore leaves the
        // directory and the released lock file behind; only the lock fd is
        // released by drop (E04).
        std::fs::create_dir_all(&runs_dir)?;
        let runs_lock = Some(match run_store_mode {
            RunStoreMode::Exclusive => lock_runs_directory(&runs_dir)?,
            RunStoreMode::SharedFilesystem => lock_runs_directory_shared(&runs_dir)?,
        });
        if run_store_mode == RunStoreMode::SharedFilesystem {
            // Establish shared coordination before recovery can change run
            // visibility or another peer can observe an unversioned store.
            crate::run_dirs::init_membership_generation(&runs_dir)?;
        }
        let (runs, effects) = rehydrate_runs_with_effects(
            &runs_dir,
            max_tracked_runs,
            policy.max_directory_scan_entries,
            policy.live_event_channel_capacity,
            &llm_runtime.operational_limits,
        )?;
        Ok(Self {
            inner: Arc::new(LocalServiceInner {
                read_store: Arc::new(crate::read_store::ReadStore::new(
                    max_tracked_runs,
                    policy.read_cache_max_bytes,
                )),
                queue_cache: tokio::sync::Mutex::new(None),
                generator_roots: roots,
                runs_dir,
                runs: RwLock::new(runs),
                unreconciled_effects: Mutex::new(effects),
                reconciliation_retries: Mutex::new(Default::default()),
                llm_runtime,
                execution_permits: Arc::new(PriorityPermits::new(max_active_runs)),
                max_active_runs,
                max_tracked_runs,
                shared_recovery_status: Mutex::new(
                    if run_store_mode == RunStoreMode::SharedFilesystem {
                        SharedRecoveryStatus::Starting
                    } else {
                        SharedRecoveryStatus::Disabled
                    },
                ),
                run_store_mode,
                _runs_lock: runs_lock,
                queue_notify: Arc::new(tokio::sync::Notify::new()),
                owner_id: uuid::Uuid::now_v7().as_simple().to_string(),
                deployment_policy: policy,
                shutdown: CancellationToken::new(),
                journal_pollers: std::sync::Mutex::new(BTreeMap::new()),
            }),
        })
    }

    /// Marks the service as shutting down. New admissions are refused and
    /// existing runs are settled by the caller's shutdown sequence (E05).
    /// This cancels the same token returned by [`Self::shutdown_token`]:
    /// the two are one shutdown state, not two APIs that can drift.
    pub fn mark_shutting_down(&self) {
        self.inner.shutdown.cancel();
    }

    /// The service's shutdown token. Server hosts wire resident tasks, SSE,
    /// and the admission gate to this single token so an embedded service
    /// and its server cannot drift into two shutdown states (E05).
    pub fn shutdown_token(&self) -> CancellationToken {
        self.inner.shutdown.clone()
    }

    /// Whether the embedding server has started graceful shutdown.
    pub fn is_shutting_down(&self) -> bool {
        self.inner.shutdown.is_cancelled()
    }

    /// Aborts every engine task synchronously for abort-path cleanup. The
    /// graceful path settles tasks instead and never calls this. Best
    /// effort by necessity (`Drop` cannot await): only uncontended locks
    /// are taken, never blocking the executor; contended work is left for
    /// process teardown. Aborted tasks release their service clones (and
    /// the run-store lock) as they exit (E05). A contended skip is not a
    /// leak by itself: distinguishing it from a true leak requires a
    /// poll/wait reacquire assertion, which the abort-path test below does
    /// with a bounded sleep (E05).
    pub fn abort_all_engine_tasks(&self) {
        // Cancel the shared shutdown token first so detached pollers and
        // requeue spawns (which hold service clones) observe shutdown and
        // exit instead of pinning the run-store lock after abort (E05).
        self.inner.shutdown.cancel();
        let Ok(runs_guard) = self.inner.runs.try_read() else {
            tracing::warn!(
                diagnostic_code = "abort_run_map_locked",
                operation = "abort_engine_tasks",
                object = "run_map",
                cause = "run_map_locked",
                "abort-path engine cleanup skipped: run map is locked"
            );
            return;
        };
        Self::abort_guarded(&runs_guard);
    }

    fn abort_guarded(runs: &std::collections::BTreeMap<String, crate::types::RunRecord>) {
        for (run_id, record) in runs.iter() {
            // Single non-blocking attempt: sleeping or blocking the
            // executor here would stall the abort path itself (E05).
            // A contended slot is left for teardown.
            let Ok(mut slot) = record.task.try_lock() else {
                tracing::warn!(
                    diagnostic_code = "abort_task_slot_locked",
                    operation = "abort_engine_task",
                    run_id = %policy::sanitize_diagnostic_value(run_id),
                    cause = "task_slot_locked",
                    "abort-path engine cleanup skipped: task slot is locked"
                );
                continue;
            };
            if let Some(handle) = slot.take() {
                if !handle.is_finished() {
                    tracing::warn!(
                        diagnostic_code = "engine_task_aborted",
                        operation = "abort_engine_task",
                        run_id = %policy::sanitize_diagnostic_value(run_id),
                        cause = "serve_aborted",
                        "aborting engine task on serve abort"
                    );
                }
                handle.abort();
            }
        }
    }

    /// Starts retention GC; the host decides enablement (e.g. `AUTO_GC`).
    /// Frozen deployment policy bounds retries; exhaustion ends the task with
    /// Err, surfacing a wedged store at shutdown instead of hiding it (E05).
    pub fn start_retention_gc(
        &self,
        shutdown: CancellationToken,
    ) -> Option<JoinHandle<Result<(), ServiceError>>> {
        let service = self.clone();
        Some(tokio::spawn(async move {
            // Startup sweeps must also be cancellable during shutdown (E05).
            let first = tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                result = service.collect_retained_runs_with_retry() => result,
            };
            if let Err(error) = first {
                log_gc_failure(&service.inner.runs_dir, &error);
                return Err(error);
            }
            let interval_secs = service.inner.deployment_policy.gc_interval_secs.max(1);
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(interval_secs));
            interval.tick().await; // Drop the immediate first tick; the startup sweep already ran.
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => return Ok(()),
                    _ = interval.tick() => {}
                }
                let result = service.collect_retained_runs_with_retry().await;
                if let Err(error) = result {
                    log_gc_failure(&service.inner.runs_dir, &error);
                    return Err(error);
                }
            }
        }))
    }

    /// Retry boundedly; contention skips normally, exhaustion ends visibly (E05).
    async fn collect_retained_runs_with_retry(&self) -> Result<(), ServiceError> {
        #[cfg(test)]
        crate::retention_gc_test_hooks::record_pass();
        // Construction freezes both the attempt budget and the inter-attempt delay.
        let policy = &self.inner.deployment_policy;
        for attempt in 1..=policy.gc_retry_attempts {
            #[cfg(test)]
            let result = match crate::retention_gc_test_hooks::forced_failure() {
                Some(detail) => Err(ServiceError::invalid(detail)),
                None => self.collect_retained_runs().await,
            };
            #[cfg(not(test))]
            let result = self.collect_retained_runs().await;
            #[cfg(test)]
            crate::retention_gc_test_hooks::record_attempt();
            match result {
                Ok(()) => return Ok(()),
                Err(error) if attempt == policy.gc_retry_attempts => return Err(error),
                Err(error) => {
                    lifecycle_failure!(
                        warn,
                        "retention_gc_pass_failed",
                        "collect_retained_runs",
                        object = self.inner.runs_dir.as_str(),
                        error.diagnostic_fields(),
                        "run retention pass failed; retrying",
                        attempt = attempt
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(
                        policy.gc_retry_delay_ms.into(),
                    ))
                    .await;
                }
            }
        }
        unreachable!("construction validates nonzero gc_retry_attempts")
    }

    /// Refreshes the external model catalog in the background while the
    /// configured metadata is stale. Failures are logged and retried on the
    /// next interval: a broken catalog source never blocks serving, and the
    /// catalog view keeps reporting the error and stale flag.
    pub fn start_catalog_refresh(
        &self,
        shutdown: CancellationToken,
    ) -> Option<JoinHandle<Result<(), ServiceError>>> {
        self.start_catalog_refresh_inner(shutdown, None)
    }

    #[cfg(test)]
    pub(crate) fn start_catalog_refresh_with_retry_signal(
        &self,
        shutdown: CancellationToken,
        retry_armed: std::sync::mpsc::Sender<()>,
    ) -> Option<JoinHandle<Result<(), ServiceError>>> {
        self.start_catalog_refresh_inner(shutdown, Some(retry_armed))
    }

    fn start_catalog_refresh_inner(
        &self,
        shutdown: CancellationToken,
        retry_armed: Option<std::sync::mpsc::Sender<()>>,
    ) -> Option<JoinHandle<Result<(), ServiceError>>> {
        let catalog = Arc::clone(&self.inner.llm_runtime.catalog);
        if !catalog.has_sources() {
            return None;
        }
        let interval = catalog.refresh_interval();
        Some(tokio::spawn(async move {
            // The first refresh is shutdown-selectable like every later
            // tick: a stop racing service boot grace-aborts instead of
            // blocking teardown on catalog I/O (E05).
            if catalog.is_stale() {
                tokio::select! {
                    _ = shutdown.cancelled() => return Ok(()),
                    _ = catalog.refresh() => {},
                }
            }
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await;
            if let Some(signal) = retry_armed {
                let _ = signal.send(());
            }
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => return Ok(()),
                    _ = ticker.tick() => {
                        if catalog.is_stale() {
                            tokio::select! {
                                _ = shutdown.cancelled() => return Ok(()),
                                _ = catalog.refresh() => {},
                            }
                        }
                    }
                }
            }
        }))
    }

    pub async fn list_mcp_servers(&self) -> Result<McpServerList, ServiceError> {
        let mut items = Vec::new();
        for id in self.inner.llm_runtime.mcp.server_ids() {
            let profile = self
                .inner
                .llm_runtime
                .mcp
                .resolve(id)
                .map_err(ServiceError::invalid)?;
            items.push(McpServerSummary {
                id: id.to_string(),
                transport: profile.transport_name().to_string(),
                auth: profile.auth_name().to_string(),
                authorized: self
                    .inner
                    .llm_runtime
                    .mcp
                    .is_authorized(id)
                    .await
                    .map_err(ServiceError::invalid)?,
            });
        }
        Ok(McpServerList { items })
    }

    /// Prepare a new OAuth flow; the response builder decides whether to
    /// commit it or leave the existing flow untouched.
    pub async fn prepare_mcp_authorization(
        &self,
        id: &str,
        redirect_uri: &str,
    ) -> Result<PreparedMcpAuthorization, ServiceError> {
        let prepared = self
            .inner
            .llm_runtime
            .mcp
            .prepare_authorization(id, redirect_uri)
            .await
            .map_err(ServiceError::invalid)?;
        Ok(PreparedMcpAuthorization { prepared })
    }

    pub async fn pending_mcp_authorization_server_id(
        &self,
        callback_url: &str,
    ) -> Result<String, ServiceError> {
        self.inner
            .llm_runtime
            .mcp
            .pending_authorization_server_id(callback_url)
            .await
            .map_err(ServiceError::invalid)
    }

    #[cfg(feature = "test-hooks")]
    pub async fn expire_pending_mcp_authorization_for_test(
        &self,
        callback_url: &str,
    ) -> Result<(), ServiceError> {
        self.inner
            .llm_runtime
            .mcp
            .expire_pending_authorization_for_test(callback_url)
            .await
            .map_err(ServiceError::invalid)
    }

    pub async fn complete_mcp_authorization(
        &self,
        callback_url: &str,
    ) -> Result<String, ServiceError> {
        self.inner
            .llm_runtime
            .mcp
            .complete_authorization(callback_url)
            .await
            .map_err(ServiceError::invalid)
    }

    pub async fn clear_mcp_authorization(&self, id: &str) -> Result<(), ServiceError> {
        self.inner
            .llm_runtime
            .mcp
            .clear_authorization(id)
            .await
            .map_err(ServiceError::invalid)
    }

    pub async fn cancel_pending_mcp_authorization(&self, id: &str) -> Result<(), ServiceError> {
        self.inner
            .llm_runtime
            .mcp
            .cancel_pending_authorization(id)
            .await
            .map_err(ServiceError::invalid)
    }

    /// Skip busy maintenance; propagate other failures for bounded GC retry.
    pub(crate) async fn collect_retained_runs(&self) -> Result<(), ServiceError> {
        let directory = self.inner.runs_dir.clone();
        let policy = self.inner.deployment_policy;
        let store = self.inner.read_store.clone();
        let maintenance = self
            .blocking_work(move || {
                let Some(lock) = try_lock_store_maintenance(&directory)? else {
                    return Ok(None);
                };
                store.invalidate_index();
                let deleted = lock.gc_run_directories(
                    policy.gc_keep,
                    policy.gc_keep_failed,
                    policy.max_directory_scan_entries,
                )?;
                Ok(Some((lock, deleted)))
            })
            .await?;
        let Some((maintenance_lock, deleted)) = maintenance else {
            return Ok(());
        };
        let deleted: std::collections::HashSet<_> = deleted.into_iter().collect();
        let mut runs = self.inner.runs.write().await;
        let mut removed = Vec::new();
        for (id, record) in runs.iter() {
            // A directory deleted by this protected GC pass was terminal on
            // disk under both leases even if the local task-completion path
            // has not yet converged its in-memory status.
            if (deleted.contains(&record.run_dir) || record.state.is_terminal())
                && !is_regular_directory(&record.run_dir)?
            {
                removed.push(id.clone());
            }
        }
        for id in removed {
            runs.remove(&id);
        }
        drop(runs);
        drop(maintenance_lock);
        Ok(())
    }

    pub(crate) async fn live_receiver(
        &self,
        id: &str,
    ) -> Result<broadcast::Receiver<RunEvent>, ApiError> {
        let runs = self.inner.runs.read().await;
        let record = runs
            .get(id)
            .ok_or_else(|| ApiError::not_found(format!("run `{id}` was not found")))?;
        Ok(record.events.subscribe())
    }

    /// The single entry point for resolving a run id to its directory. A run
    /// id names one directory under the runs root, so it must be a single safe
    /// path component before any path is built from it.
    pub async fn run_dir_for(&self, id: &str) -> Result<Utf8PathBuf, ApiError> {
        if !policy::is_safe_path_component(id) {
            return Err(ApiError::invalid(format!("run id `{id}` is not allowed")));
        }
        let memory = self
            .inner
            .runs
            .read()
            .await
            .get(id)
            .map(|run| run.run_dir.clone());
        if let Some(run_dir) = memory {
            if crate::run_dirs::fork_admission_pending(&run_dir).map_err(api_internal)? {
                return Err(ApiError::not_found(format!("run `{id}` was not found")));
            }
            return Ok(run_dir);
        }
        let run_dir = self.inner.runs_dir.join(id);
        if crate::run_dirs::fork_admission_pending(&run_dir).map_err(api_internal)?
            || !is_regular_file(&run_meta_dir(&run_dir).join("journal.jsonl"))
                .map_err(api_internal)?
        {
            return Err(ApiError::not_found(format!("run `{id}` was not found")));
        }
        Ok(run_dir)
    }

    /// One page of run history; only the runs it examines are validated.
    pub async fn list_run_page(
        &self,
        page: crate::summaries::RunPage,
    ) -> Result<api::RunListResponse, ApiError> {
        let directory = self.inner.runs_dir.clone();
        let cap = self.inner.deployment_policy.max_directory_scan_entries;
        let store = self.inner.read_store.clone();
        let mode = self.inner.run_store_mode;
        self.blocking_read(move || {
            if mode == RunStoreMode::SharedFilesystem {
                crate::summaries::shared_items_page(&directory, cap, &store, &page)
            } else if page.is_unfiltered() {
                crate::summaries::indexed_items_page(&directory, cap, &store, &page)
            } else {
                crate::summaries::list_items_page(&directory, cap, &store, &page)
            }
        })
        .await
    }

    /// Observability facts from memory only, never from disk: the tracked
    /// runs by state, and how many of them are marked preempted. No
    /// threshold or alert lives here; policy decisions stay outside. Async so
    /// the read takes the lock instead of reporting 0 under contention.
    pub async fn live_runs(&self) -> (BTreeMap<RunStatus, usize>, usize) {
        let runs = self.inner.runs.read().await;
        let mut states = BTreeMap::new();
        // Settled records linger until evicted; terminal counts come from
        // the since-start counters instead.
        for record in runs.values().filter(|record| !record.state.is_terminal()) {
            *states.entry(record.state).or_default() += 1;
        }
        (
            states,
            runs.values().filter(|record| record.preempted).count(),
        )
    }

    pub(crate) fn load_generator(&self, id: &str) -> Result<Contract, ApiError> {
        // A generator id names one directory under a generator root, so it
        // obeys the same single-component rule as a run id.
        if !policy::is_safe_path_component(id) {
            return Err(ApiError::invalid(format!(
                "generator id `{id}` is not allowed"
            )));
        }
        for root in &self.inner.generator_roots {
            let path = root.join(id);
            if crate::catalog::has_manifest(path.as_std_path())? {
                let mut contract = crate::catalog::load_contract(
                    &path,
                    &self.inner.llm_runtime.operational_limits,
                )?;
                contract.apply_audit_floor(self.inner.deployment_policy.audit_floor);
                return Ok(contract);
            }
        }
        Err(ApiError::not_found(format!(
            "generator `{id}` was not found in any generator root: {}",
            self.inner
                .generator_roots
                .iter()
                .map(|root| root.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )))
    }

    // Memory-only settlement; callers own their diagnostic/journal handling.
    async fn mark_spawn_failed(&self, run_id: &str) {
        if let Some(record) = self.inner.runs.write().await.get_mut(run_id)
            && !record.state.is_terminal()
        {
            record.state = RunStatus::Failed;
            record.preempted = false;
            record.clear_prompt();
        }
        self.inner.queue_notify.notify_waiters();
    }

    /// Takes an owned service handle and returns a boxed future. The box
    /// is structural, not stylistic: the spawn is re-entered from the
    /// engine task it creates (task → finish → requeue → spawn), so an
    /// `async fn` opaque return would recurse through its own type and
    /// the compiler rejects the cycle (rustc E0391, unrelated to audit
    /// item E03). Callers `.await` it exactly like an `async fn`.
    pub(crate) fn spawn_engine_run(
        self,
        request: SpawnRun,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(async move {
            // A spawn admitted just before the shutdown snapshot must not start
            // new execution: the record stays queued and resumes on the next
            // boot, and shutdown_active_runs settles it as interrupted (E05).
            if self.is_shutting_down() {
                tracing::warn!(
                    diagnostic_code = "engine_spawn_refused",
                    operation = "spawn_execution",
                    run_id = %policy::sanitize_diagnostic_value(&request.run_id),
                    cause = "service_shutdown",
                    "service is shutting down; refusing to spawn engine execution"
                );
                return;
            }
            // An answer accepted while its engine is suspending (or any two
            // racing spawns) must still find a driver: wait briefly for the
            // lease instead of dropping the spawn at the first contention.
            // The shared task slot stays untouched throughout, so a concurrent
            // winner's live handle is never orphaned and no second execution
            // can start; an exiting holder frees the lease within milliseconds,
            // while a genuinely busy holder falls through to the queued verdict
            // below and the resumer backstop (E03). A single acquisition
            // attempt plus one bounded 2s wait: no retry loop is needed
            // because the resumer re-evaluates promptly via queue_notify.
            let execution_lock = match try_lock_run_execution(&request.run_dir) {
                Ok(Some(lock)) => lock,
                Ok(None) => {
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
                    let acquired = loop {
                        if request.cancellation.is_cancelled() || self.is_shutting_down() {
                            return;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        if request.cancellation.is_cancelled() || self.is_shutting_down() {
                            return;
                        }
                        match try_lock_run_execution(&request.run_dir) {
                            Ok(Some(lock)) => break Some(lock),
                            Ok(None) if std::time::Instant::now() >= deadline => break None,
                            Ok(None) => continue,
                            Err(error) => {
                                log_lease_failure(&request.run_id, &error);
                                self.inner.queue_notify.notify_waiters();
                                return;
                            }
                        }
                    };
                    match acquired {
                        Some(lock) => lock,
                        None => {
                            tracing::warn!(
                                diagnostic_code = "run_execution_lease_held",
                                operation = "try_lock_run_execution",
                                run_id = %policy::sanitize_diagnostic_value(&request.run_id),
                                cause = "lease_contended",
                                "run stays queued until the execution lease is released"
                            );
                            // Settlement belongs to the lease holder;
                            // wake queue waiters so the resumer backstop
                            // re-evaluates promptly instead of waiting a
                            // full interval (E03).
                            self.inner.queue_notify.notify_waiters();
                            return;
                        }
                    }
                }
                Err(error) => {
                    log_lease_failure(&request.run_id, &error);
                    self.inner.queue_notify.notify_waiters();
                    return;
                }
            };
            // Publish advisory ownership for peer refresh; the held flock is authority.
            if let Err(error) = claim_run_execution_owner(&execution_lock, &self.inner.owner_id) {
                lifecycle_failure!(
                    warn,
                    "run_execution_owner_claim_failed",
                    "claim_run_execution_owner",
                    run_id = request.run_id,
                    error.diagnostic_fields(),
                    "execution owner claim failed; lease authority is unaffected"
                );
            }
            let service = self.clone();
            let SpawnRun {
                run_id,
                contract,
                inputs,
                run_dir,
                events,
                answers,
                confirmations,
                journal_snapshot,
                cancellation,
                task,
            } = request;
            let runtime = Arc::clone(&self.inner.llm_runtime);
            let permits = Arc::clone(&self.inner.execution_permits);
            let queue_notify = Arc::clone(&self.inner.queue_notify);
            let reconciliation_task = Arc::clone(&task);
            let handle = tokio::spawn(async move {
                let _execution_lock = execution_lock;
                // Refuse journal-observation failures before cleanup without
                // changing the last-known queued state or interaction.
                let (state, run_bounds) = match service.settlement_state(&run_dir).await {
                    Ok(state) => state,
                    Err(error) => {
                        lifecycle_failure!(
                            error,
                            "pre_execution_journal_read_failed",
                            "fold_run_state",
                            run_id = run_id,
                            error.diagnostic_fields(),
                            "journal read failed; retaining queued state",
                            object = "journal.jsonl"
                        );
                        return;
                    }
                };
                let nonterminal = state.terminal.is_none();
                // Host-cgroup reconciliation under the execution lease before
                // any `Started` replay/refusal. Uses the persisted binding even
                // when the current delegation was removed (a changed nonempty parent is refused); any
                // identity ambiguity or cleanup failure blocks re-entry and
                // preserves the journal.
                if let Err(error) =
                    engine::host_cgroup::host_cgroup_config_from_env().and_then(|config| {
                        engine::host_cgroup::reconcile_host_cgroup(
                            &run_meta_dir(&run_dir),
                            &config,
                            &run_id,
                        )
                    })
                {
                    lifecycle_failure!(
                        error,
                        "host_cgroup_reentry_refused",
                        "reconcile_host_cgroup",
                        run_id = run_id,
                        cgroup_fields(&error),
                        "host-cgroup reconciliation refused re-entry; journal retained"
                    );
                    if nonterminal {
                        service
                            .retry_suspended_reconciliation(&run_id, &reconciliation_task)
                            .await;
                    }
                    return;
                }
                // Container effects of the dead previous owner are only
                // observed under the same lease, before any replay. A name
                // match cannot prove ownership and a missing entry does not
                // fence a late create, so the refusal is permanent: settle it
                // as durable failure detail instead of retrying cleanup.
                let state = match crate::effects::reconcile_run_effects_from_state(
                    &run_id,
                    service.inner.deployment_policy.container_timeouts,
                    state,
                )
                .await
                {
                    Ok(state) => state,
                    Err(error) => {
                        lifecycle_failure!(
                            error,
                            "container_effect_reentry_refused",
                            "reconcile_run_effects_from_state",
                            run_id = run_id,
                            error.diagnostic_fields(),
                            "container effect reconciliation refused re-entry; journal retained"
                        );
                        // Journal the refusal for terminal runs too: the
                        // settlement helper preserves the existing outcome and
                        // appends a static diagnostic. In-memory failure and
                        // wake-up stay limited to nonterminal runs, so startup
                        // convergence of a terminal run is untouched.
                        if let Err(error) = crate::run_dirs::settle_unresolved_effect(&run_dir) {
                            lifecycle_failure!(
                                error,
                                "container_effect_refusal_record_failed",
                                "settle_unresolved_effect",
                                run_id = run_id,
                                error.diagnostic_fields(),
                                "unresolved-effect refusal record failed; retaining run"
                            );
                            return;
                        }
                        if nonterminal {
                            service.mark_spawn_failed(&run_id).await;
                            service.inner.queue_notify.notify_waiters();
                        }
                        return;
                    }
                };
                service
                    .inner
                    .reconciliation_retries
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&run_id);
                if let Some((confirmation_id, _)) =
                    state.confirmations.iter().find(|(_, approved)| !**approved)
                {
                    if let Err(error) = crate::run_dirs::settle_confirmed_denial(
                        &run_dir,
                        confirmation_id,
                        run_bounds,
                        Some(events.clone()),
                    ) {
                        lifecycle_failure!(
                            error,
                            "denial_reconciliation_refused",
                            "settle_confirmed_denial",
                            run_id = run_id,
                            error.diagnostic_fields(),
                            "denial reconciliation refused execution; journal retained"
                        );
                        service.inner.queue_notify.notify_waiters();
                        return;
                    }
                    service.mark_spawn_failed(&run_id).await;
                    return;
                }
                const OWNERSHIP_REENTRY_REFUSAL: &str =
                    "run ownership re-entry refused; journal retained";
                if state
                    .ensure_resumable_operations(&run_meta_dir(&run_dir))
                    .is_err()
                {
                    // The detailed refusal can contain journal-controlled
                    // operation IDs or effect names. Keep it internal: the
                    // durable event and protected logs use static diagnostics.
                    if state.terminal.is_none()
                        && let Err(error) = engine::JournalWriter::append_single_event(
                            &run_meta_dir(&run_dir).join("journal.jsonl"),
                            &run_id,
                            "run_error",
                            serde_json::json!({"error": OWNERSHIP_REENTRY_REFUSAL}),
                            run_bounds,
                            Some(events.clone()),
                        )
                    {
                        log_append_failure!(
                            "run_ownership_reentry_refusal_record_failed",
                            &run_id,
                            &error,
                            "refusal record failed; retaining run",
                        );
                        return;
                    }
                    tracing::error!(
                        diagnostic_code = "run_ownership_reentry_refused",
                        operation = "ensure_resumable_operations",
                        run_id = %policy::sanitize_diagnostic_value(&run_id),
                        cause = "non_resumable_operation",
                        "refusing run ownership re-entry; journal retained"
                    );
                    service.mark_spawn_failed(&run_id).await;
                    return;
                }
                // Convert cancel mailbox entries before the engine writer starts,
                // under the execution lease so no owner appends concurrently (A01/A02).
                // A failed drain refuses startup without inventing cancellation;
                // the resumer retries observation after this task exits.
                if let Err(error) = service.drain_cancel_controls(&run_id, &run_dir).await {
                    lifecycle_failure!(
                        error,
                        "cancel_drain_refused_execution",
                        "drain_cancel_controls",
                        run_id = run_id,
                        error.diagnostic_fields(),
                        "cancel drain failed; refusing to start execution"
                    );
                    return;
                }
                // Queue-head admission preserves priority/FIFO; register Notify
                // before checking state to prevent a lost wakeup (A11).
                let _permit = loop {
                    let notified = queue_notify.notified();
                    // A peer cancel observed while queued settles without ever
                    // starting the engine (A02). Journal I/O failures fail
                    // closed: an unreadable cancel state must not start work.
                    let queued_cancel = match crate::summaries::has_remote_cancel_request(&run_dir)
                    {
                        Ok(cancel) => cancel,
                        Err(error) => {
                            lifecycle_failure!(
                                error,
                                "cancel_observation_failed",
                                "has_remote_cancel_request",
                                run_id = run_id,
                                error.diagnostic_fields(),
                                "cancel check failed while queued; refusing to start execution"
                            );
                            return;
                        }
                    };
                    if queued_cancel || cancellation.is_cancelled() {
                        // Terminal settlement through the common finalizer: an
                        // accepted cancel converges instead of lingering.
                        service
                            .settle_queued_cancel(&run_id, &run_dir, "cancellation requested")
                            .await;
                        return;
                    }
                    let head = {
                        let runs = service.inner.runs.read().await;
                        // A delayed duplicate spawn may outlive the pass that
                        // already suspended or settled this run. It cannot
                        // become queue head again; exit and release its lease.
                        if runs.get(&run_id).map(|r| r.state) != Some(RunStatus::Queued) {
                            return;
                        }
                        queue_head(&runs)
                    };
                    if head.as_deref() == Some(run_id.as_str())
                        && let Some(permit) =
                            PriorityPermits::try_take(&permits, Arc::clone(&queue_notify))
                    {
                        break permit;
                    }
                    #[cfg(all(test, unix))]
                    crate::tests::support::queue_checkpoint(&run_dir, "waiting").await;
                    tokio::select! {
                        _ = cancellation.cancelled() => {
                            service
                                .settle_queued_cancel(&run_id, &run_dir, "cancellation requested")
                                .await;
                            return;
                        }
                        _ = notified => continue,
                    }
                };
                #[cfg(all(test, unix))]
                crate::tests::support::queue_checkpoint(&run_dir, "admitted").await;
                let (package_state, journaled) = {
                    let mut runs = service.inner.runs.write().await;
                    let Some(record) = runs.get_mut(&run_id) else {
                        return;
                    };
                    // Re-check peer cancel after admission: a cancel that landed
                    // while waiting must win over starting execution (A02).
                    // An unreadable cancel state refuses to start execution:
                    // observation failure is not a cancellation signal. The
                    // resumer must re-read before execution or settlement.
                    let peer_cancel = match crate::summaries::has_remote_cancel_request(&run_dir) {
                        Ok(cancel) => cancel,
                        Err(error) => {
                            lifecycle_failure!(
                                error,
                                "cancel_observation_failed",
                                "has_remote_cancel_request",
                                run_id = run_id,
                                error.diagnostic_fields(),
                                "cancel check failed; refusing to start execution"
                            );
                            return;
                        }
                    };
                    // A settled run never regresses: only non-terminal records
                    // may move into accepted cancellation.
                    if record.state.is_terminal() {
                        return;
                    }
                    if record.state == RunStatus::CancelRequested
                        || peer_cancel
                        || cancellation.is_cancelled()
                    {
                        drop(runs);
                        // Terminal settlement through the common finalizer:
                        // execution never starts, so settle without starting it.
                        service
                            .settle_queued_cancel(&run_id, &run_dir, "cancellation requested")
                            .await;
                        return;
                    }
                    // Never resume past a durable terminal state: a stale Queued
                    // memory record after a peer settlement must not re-run.
                    // The admission snapshot is reused when the spawn carries
                    // one (adopted retries, fresh forks): the pre-execution
                    // fold then costs no second journal read or re-fold of
                    // the same events (E03).
                    #[cfg(test)]
                    crate::tests::support::record_spawn_journal_use(
                        &run_dir,
                        journal_snapshot.is_some(),
                    );
                    let pre_state = match journal_snapshot {
                        Some(values) => engine::RunState::fold_values(&values)
                            .map(|state| (state, values))
                            .map_err(|error| {
                                crate::types::ServiceError::Invalid(error.to_string())
                            }),
                        None => {
                            let directory = run_dir.clone();
                            service
                                .blocking_work(move || {
                                    #[cfg(test)]
                                    crate::tests::cancel_observation::fail_observation(
                                        &directory,
                                        "pre_state",
                                    )?;
                                    crate::summaries::read_journal_events(&directory)
                                })
                                .await
                                .and_then(|values| {
                                    engine::RunState::fold_values(&values)
                                        .map(|state| (state, values))
                                        .map_err(|error| {
                                            crate::types::ServiceError::Invalid(error.to_string())
                                        })
                                })
                        }
                    };
                    let (package_state, journaled) = match pre_state {
                        Ok((state, _)) if state.terminal.is_some() => {
                            record.state = match state.terminal {
                                Some(terminal) => terminal_status(&terminal),
                                None => RunStatus::Canceled,
                            };
                            record.preempted = false;
                            record.clear_prompt();
                            return;
                        }
                        Ok((state, values)) => (state, values),
                        Err(error) => {
                            // Observation failure is not a settled run failure.
                            // Preserve the last-known state and interaction;
                            // the configured queued resumer can reread later.
                            // Never execute or append a terminal event while
                            // journal truth is unavailable.
                            lifecycle_failure!(
                                error,
                                "pre_execution_journal_observation_failed",
                                "observe_pre_execution_journal",
                                run_id = run_id,
                                error.diagnostic_fields(),
                                "pre-execution journal observation failed; refusing execution and retaining retryable state"
                            );
                            return;
                        }
                    };
                    let journaled = if journaled.iter().any(|event| {
                        event.get("fork_tree_commit_version").is_some()
                            || crate::fork_commit::reset_bound(event)
                    }) {
                        let directory = run_dir.clone();
                        let identity = run_id.clone();
                        match service
                            .blocking_work(move || {
                                crate::fork_commit::verify(&directory, &identity, &journaled)?;
                                Ok(journaled)
                            })
                            .await
                        {
                            Ok(values) => values,
                            Err(error) => {
                                lifecycle_failure!(
                                    error,
                                    "fork_tree_verification_refused",
                                    "verify_fork_tree",
                                    run_id = run_id,
                                    error.diagnostic_fields(),
                                    "fork tree verification failed; refusing execution"
                                );
                                return;
                            }
                        }
                    } else {
                        journaled
                    };
                    record.state = RunStatus::Running;
                    // Claim shared-store ownership while holding the execution
                    // lease so peers observe the active owner.
                    record.owner_id = service.inner.owner_id.clone();
                    (package_state, journaled)
                };
                // Wake spare-slot waiters after releasing the run-map write lock.
                service.inner.queue_notify.notify_waiters();
                // Verify after queue delay and reload only the derived snapshot.
                // Never execute the installed package, even if the snapshot vanished.
                #[cfg(test)]
                crate::tests::support::queue_checkpoint(&run_dir, "package_load").await;
                let pinned = crate::run_package::load(
                    &run_dir,
                    &package_state,
                    &service.inner.llm_runtime.operational_limits,
                )
                .and_then(|pinned| {
                    if pinned.sha256 != contract.sha256 {
                        return Err(crate::types::ServiceError::Invalid(
                            "staged contract differs from pinned contract".into(),
                        ));
                    }
                    Ok(pinned)
                });
                let mut contract = match pinned {
                    Ok(pinned) => pinned,
                    Err(error) => {
                        lifecycle_failure!(
                            error,
                            "pinned_generator_verification_failed",
                            "load_pinned_generator",
                            run_id = run_id,
                            error.diagnostic_fields(),
                            "pinned generator verification failed; refusing execution"
                        );
                        if let Err(error) = engine::JournalWriter::append_single_event(
                            &run_meta_dir(&run_dir).join("journal.jsonl"),
                            &run_id,
                            "run_error",
                            serde_json::json!({"error": "pinned generator verification failed; refusing execution"}),
                            run_bounds,
                            None,
                        ) {
                            log_append_failure!(
                                "package_verification_failure_record_failed",
                                &run_id,
                                &error,
                                "failed to journal package verification failure",
                            );
                        }
                        service.mark_spawn_failed(&run_id).await;
                        return;
                    }
                };
                // State validation and policy resolution share these exact
                // events: one disk read without an admission snapshot, zero
                // with one. Errors already settled before marking Running.
                // H02: single effective-audit enforcement for every execution
                // path (fresh, restart recovery, resumer, peer takeover).
                // The journaled `audit_raise` plus the current deployment
                // floor are re-applied to the execution contract, so a
                // restart or peer hand-off cannot drop a raise the admission
                // granted. Idempotent: re-applying the same raise/floor is
                // a no-op, and Minimal without either stays Minimal.
                contract.apply_effective_audit(
                    crate::summaries::audit_raise_from_values(&journaled),
                    self.inner.deployment_policy.audit_floor,
                );
                let policy = match crate::types::ResolvedExecutionPolicy::for_execution(
                    &journaled,
                    self.inner.deployment_policy.max_parallel_steps,
                ) {
                    Ok(policy) => policy,
                    Err(_) => {
                        // Fail closed with an explicit error: the journal
                        // lacks the admitted ceiling, so running under a
                        // re-resolved one would silently diverge admission
                        // from execution (E04).
                        tracing::error!(
                            diagnostic_code = "admission_policy_missing_from_journal",
                            operation = "restore_admission_policy",
                            run_id = %policy::sanitize_diagnostic_value(&run_id),
                            cause = "missing_admission_policy",
                            "admission policy missing from journal; marking the run failed instead of re-resolving"
                        );
                        service.mark_spawn_failed(&run_id).await;
                        return;
                    }
                };
                let engine = Engine::new(app_registry(Arc::clone(&runtime)))
                    .with_container_timeouts(self.inner.deployment_policy.container_timeouts)
                    .with_snapshot_source(Arc::new(ServiceSnapshotSource {
                        service: service.clone(),
                    }));
                let run_refs = match crate::run_refs::load_or_resolve_run_refs(
                    &service.inner.runs_dir,
                    &contract,
                    &run_meta_dir(&run_dir),
                ) {
                    Ok(run_refs) => run_refs,
                    Err(resolve_error) => {
                        lifecycle_failure!(
                            error,
                            "run_reference_resolution_failed",
                            resolve_error.failure.operation,
                            run_id = run_id,
                            resolve_error.failure.fields,
                            "run reference resolution failed; marking the run failed instead of starting execution",
                            object = resolve_error.failure.object
                        );
                        // The failure precedes the engine, so journal the
                        // terminal record here; a silent pre-engine failure
                        // would leave the run with no durable cause. The
                        // payload keeps the generic error and, for validated
                        // source-selection failures only, the bounded
                        // `run_reference` context; dynamic error text,
                        // filesystem paths, parser text, artifact text, and
                        // raw manifest/source text never enter the payload or
                        // the log.
                        let mut payload = serde_json::json!({
                            "error": "run reference resolution failed; refusing execution",
                        });
                        if let Some(context) = resolve_error.context.as_ref()
                            && let Ok(reference) = serde_json::to_value(context)
                        {
                            payload["run_reference"] = reference;
                        }
                        if let Err(error) = engine::JournalWriter::append_single_event(
                            &run_meta_dir(&run_dir).join("journal.jsonl"),
                            &run_id,
                            "run_error",
                            payload,
                            run_bounds,
                            None,
                        ) {
                            log_append_failure!(
                                "run_reference_failure_record_failed",
                                &run_id,
                                &error,
                                "failed to journal the run reference failure",
                            );
                        }
                        service.mark_spawn_failed(&run_id).await;
                        return;
                    }
                };
                let reuse = crate::run_refs::reuse_source(&service.inner.runs_dir, &journaled);
                let scheduler_yield = service
                    .inner
                    .runs
                    .read()
                    .await
                    .get(&run_id)
                    .map(|record| record.scheduler_yield.clone())
                    .unwrap_or_default();
                let parallel_compatibility = self.inner.deployment_policy.parallel_compatibility;
                // Bounded run-scoped completion-record failure signal: one
                // boolean shared with the engine, preserved with the
                // `RunRecord` as a static cause. Carries no paths, ids,
                // displays, or outcome content.
                let operation_completion_record_failed = Arc::new(AtomicBool::new(false));
                let progress = engine
                    .advance_with_id_and_bounds(
                        run_id.clone(),
                        run_meta_dir(&run_dir),
                        contract,
                        inputs,
                        run_bounds,
                        RunOptions {
                            elapsed_budget_mode: self.inner.deployment_policy.elapsed_budget_mode,
                            output_dir: run_workspace_dir(&run_dir),
                            json_events: false,
                            event_sender: Some(events.clone()),
                            interactive: false,
                            answers,
                            confirmations,
                            max_total_steps: policy.max_total_steps,
                            max_parallel_steps: policy.max_parallel_steps,
                            parallel_compatibility,
                            llm_provider: Some(Arc::clone(&runtime.provider)),
                            llm_seed_override: None,
                            cancellation,
                            run_refs,
                            reuse,
                            shutdown: Some(service.shutdown_token()),
                            scheduler_yield,
                            operation_completion_record_failed: Arc::clone(
                                &operation_completion_record_failed,
                            ),
                        },
                    )
                    .await;
                // Record a completion-record append failure as a static,
                // redacted cause in the same run-scoped record that holds the
                // engine completion cause. Journal, events, snapshot, step
                // error, and settlement are untouched.
                if operation_completion_record_failed.load(Ordering::Relaxed) {
                    crate::types::note_operation_completion_record_failed(&service, &run_id).await;
                }
                drop(_permit);
                let preempted = service
                    .inner
                    .runs
                    .read()
                    .await
                    .get(&run_id)
                    .is_some_and(|record| record.preempted);
                if matches!(progress, Progress::Yielded) {
                    // The preemption rendezvous owns requeue after this task
                    // releases its execution lease and journal writer.
                } else if !preempted
                    || service.inner.deployment_policy.preemption_mode
                        == policy::PreemptionMode::StepBoundary
                {
                    if service.inner.deployment_policy.preemption_mode
                        == policy::PreemptionMode::StepBoundary
                        && let Some(record) = service.inner.runs.write().await.get_mut(&run_id)
                    {
                        record.scheduler_yield = CancellationToken::new();
                        record.preempted = false;
                    }
                    service.finish_run(run_id, progress).await;
                }
                // preempt_run() owns the post-exit requeue for preempted runs;
                // journal replay skips already finished steps on resume.
            });
            // Compare-and-install under the slot lock (E03): this spawn
            // holds the execution lease, so no rival spawn can be live for
            // the same run — but recheck slot liveness immediately before
            // install anyway. A live slot means a winner already installed
            // (lease handoff race or resumer double-spawn); the loser must
            // abort its own task and return without touching the winner's
            // handle, never overwriting it.
            {
                let mut slot = task.lock().unwrap_or_else(PoisonError::into_inner);
                let live = slot.as_ref().is_some_and(|handle| !handle.is_finished());
                if live {
                    drop(slot);
                    handle.abort();
                    return;
                }
                *slot = Some(handle);
            }
        })
    }
}

#[derive(Debug)]
pub(crate) struct SpawnRun {
    pub(crate) run_id: String,
    pub(crate) contract: Contract,
    pub(crate) inputs: BTreeMap<String, Value>,
    pub(crate) run_dir: Utf8PathBuf,
    pub(crate) events: broadcast::Sender<RunEvent>,
    pub(crate) answers: BTreeMap<String, Value>,
    pub(crate) confirmations: BTreeMap<String, bool>,
    // Note: no `priority` field. Admission order comes from the registered
    // record's priority via `queue_head`; duplicating it here invited drift
    // between the spawn request and the registered record (E04).
    /// Journal snapshot accepted at admission, reused for the pre-execution
    /// terminal check and policy resolution so the spawn never re-reads or
    /// re-folds what admission already observed. `Some` on snapshot-carrying
    /// admissions (adopted retries, fresh forks); `None` on paths without
    /// one (resumes, answers, confirms, preemptions, direct runs), where the
    /// spawn reads the journal once (E03).
    pub(crate) journal_snapshot: Option<Vec<Value>>,
    pub(crate) cancellation: CancellationToken,
    pub(crate) task: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl SpawnRun {
    /// No-snapshot resumes, recoveries, and requeues read the journal once.
    /// Cloned handles retain their original identity.
    pub(crate) fn from_record(run_id: String, record: &RunRecord) -> Self {
        Self {
            run_id,
            contract: record.contract.clone(),
            inputs: record.inputs.clone(),
            run_dir: record.run_dir.clone(),
            events: record.events.clone(),
            answers: record.answers.clone(),
            confirmations: record.confirmations.clone(),
            journal_snapshot: None,
            cancellation: record.cancellation.clone(),
            task: Arc::clone(&record.task),
        }
    }
}

#[cfg(test)]
#[path = "tests/shared_recovery.rs"]
mod shared_recovery_tests;

#[cfg(test)]
mod settlement_log_tests {
    use super::*;
    use crate::tests::cancel_observation::{ObservationDiagnostics, fail_once, waiting_run};
    use engine::{Interaction, RunFailureKind};
    use model::{FailureCode, FailureDetail};

    #[cfg(unix)]
    #[test]
    fn journal_writer_diagnostics_distinguish_files_without_exposing_paths_or_io_text() {
        use crate::tests::support::{TempGuard, temp_run_dir};
        let root = temp_run_dir("journal-writer");
        let _guard = TempGuard(root.clone());
        let id = "readable-run";
        let meta = root.join("secret-SENTINEL").join(id);
        std::fs::create_dir_all(&meta).unwrap();
        let journal = meta.join("journal.jsonl");
        let logs = ObservationDiagnostics::default();
        let _subscriber = tracing::subscriber::set_default(logs.clone());
        // Audit repair degrades observations rather than returning a run error;
        // its behavior is covered by the journal writer's focused tests.
        for (file, operation) in [
            (".journal.lock", "open_journal_lock"),
            ("state.json", "read_state"),
        ] {
            let path = meta.join(file);
            std::fs::create_dir(&path).unwrap();
            let error = engine::JournalWriter::create(&journal, id, false, None)
                .err()
                .unwrap();
            log_append_failure!("test_append", id, &error, "append failed");
            let event = logs.0.lock().unwrap().pop().unwrap();
            for field in [
                operation,
                "run_id=readable-run",
                "[REDACTED]",
                file,
                "IsADirectory",
                &format!("os_code=Some({})", libc::EISDIR),
            ] {
                assert!(event.contains(field), "{event}");
            }
            assert!(!event.contains("SENTINEL") && !event.contains(&error.to_string()));
            std::fs::remove_dir(path).unwrap();
        }
    }

    #[test]
    fn lifecycle_diagnostics_keep_io_context_without_untrusted_values() {
        let diagnostics = ObservationDiagnostics::default();
        let _subscriber = tracing::subscriber::set_default(diagnostics.clone());
        let io = std::io::Error::from_raw_os_error(2);
        let kind = io.kind();
        log_lease_failure("example-run", &ServiceError::Io(io));
        log_gc_failure(
            Utf8Path::new("runs/password=PATH_MARKER"),
            &ServiceError::invalid("ERROR_MARKER"),
        );
        let events = diagnostics.0.lock().unwrap();
        assert_eq!(events.len(), 2);
        for field in [
            "diagnostic_code=\"run_execution_lease_acquire_failed\"",
            "operation=\"try_lock_run_execution\"",
            "run_id=example-run",
            "cause=\"io\"",
            &format!("failure_kind=Some({kind:?})"),
            "os_code=Some(2)",
        ] {
            assert!(events[0].contains(field), "{events:?}");
        }
        assert!(events[1].contains("object=runs/"));
        assert!(!events.join("\n").contains("_MARKER"));
    }

    #[tokio::test]
    async fn settlement_logs_hide_untrusted_path_and_error_details() {
        let (_guard, service, id, directory) = waiting_run().await;
        let original_journal =
            std::fs::read(run_meta_dir(&directory).join("journal.jsonl")).unwrap();
        let sentinel_path = directory
            .parent()
            .unwrap()
            .join("SENTINEL_UNTRUSTED_SETTLEMENT_PATH_51ab");
        std::fs::create_dir_all(run_meta_dir(&sentinel_path)).unwrap();
        let mut corrupt_events = crate::summaries::read_journal_events(&directory).unwrap();
        corrupt_events.last_mut().unwrap()["run_id"] = serde_json::json!(sentinel_path.as_str());
        let corrupt_journal = corrupt_events
            .iter()
            .map(|event| format!("{event}\n"))
            .collect::<String>();
        std::fs::write(
            run_meta_dir(&sentinel_path).join("journal.jsonl"),
            corrupt_journal,
        )
        .unwrap();
        let question = service.inner.runs.read().await[&id]
            .question
            .clone()
            .expect("waiting run has a question");
        {
            let mut runs = service.inner.runs.write().await;
            runs.get_mut(&id).unwrap().run_dir = sentinel_path.clone();
        }

        let diagnostics = ObservationDiagnostics::default();
        let _subscriber = tracing::subscriber::set_default(diagnostics.clone());

        // Exercise failures at the suspension observation/publication edge,
        // early-answer fold, failed-run state observation, and cancel drain.
        fail_once(&sentinel_path, "fold", 0);
        assert!(
            service
                .finish_suspension(&id, &Interaction::Question { question })
                .await
        );
        assert!(
            !service
                .requeue_answered_suspension(&id, &sentinel_path)
                .await
        );
        let error_detail = "SENTINEL_UNTRUSTED_SETTLEMENT_FAILURE_DETAIL_9c24";
        service
            .finish_run(
                id.clone(),
                Progress::Failed(engine::RunFailure {
                    kind: RunFailureKind::Execution,
                    detail: FailureDetail::new(FailureCode::ExecutionFailed, error_detail),
                    cause: api::RunDiagnosticCause::EngineStep,
                }),
            )
            .await;
        let mut canceled_record = service.inner.runs.read().await[&id].clone();
        canceled_record.state = RunStatus::CancelRequested;
        fail_once(&sentinel_path, "drain", 0);
        service
            .finish_canceled_run(&id, &canceled_record, &Progress::Advanced)
            .await;

        assert_eq!(
            service.inner.runs.read().await[&id].state,
            RunStatus::Waiting
        );
        assert_eq!(
            std::fs::read(run_meta_dir(&directory).join("journal.jsonl")).unwrap(),
            original_journal,
            "failed settlement observations must not change the durable journal"
        );
        let events = diagnostics.0.lock().unwrap();
        let rendered = events.join("\n");
        for untrusted in [
            sentinel_path.as_str(),
            "SENTINEL_UNTRUSTED_SETTLEMENT_ERROR",
            error_detail,
        ] {
            assert!(
                !rendered.contains(untrusted),
                "untrusted settlement detail leaked into logs: {events:?}"
            );
        }
        for category in [
            "suspension_race_state_observation_failed",
            "suspension_event_publication_failed",
            "early_answer_state_observation_failed",
            "run_failure_state_observation_failed",
            "cancel_settlement_control_drain_failed",
        ] {
            assert!(
                rendered.contains(category),
                "expected static settlement diagnostic {category:?}: {events:?}"
            );
        }
    }
}
