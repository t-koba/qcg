use crate::artifacts::{accepted_direct_events, api_internal};
use crate::queue::{PriorityPermits, queue_head};
use crate::run_dirs::{
    app_registry, claim_run_execution_owner, consume_cancel_control, direct_run_id,
    direct_run_meta_dir, is_regular_directory, is_regular_file, list_pending_cancel_controls,
    lock_direct_run, lock_runs_directory, lock_runs_directory_shared, read_run_execution_owner,
    try_lock_run_execution, try_lock_store_maintenance, warn_if_shared_runs_dir_owned,
    write_run_event,
};
use crate::summaries::{
    fold_run_state, has_remote_cancel_request, read_merged_events_from_meta,
    read_run_output_manifest, refresh_runs_with_effects, rehydrate_runs_with_effects, run_meta_dir,
    run_workspace_dir,
};
use crate::types::{
    DirectRun, DirectRunEvents, FinishTransition, LocalService, LocalServiceInner, RunRecord,
    RunStoreMode, ServiceDeploymentPolicy, ServiceError, ServiceSnapshotSource,
    SharedRecoveryStatus,
};
use api::RunEvent;
use api::{
    AnswerPayload, ApiError, FormSpec, McpAuthorizationStart, McpServerList, McpServerSummary,
    RunStatus,
};
use camino::{Utf8Path, Utf8PathBuf};
use contract::Contract;
use engine::{Engine, EngineError, Interaction, Progress, RunFailureKind, RunOptions};
use model::{FailureCode, FailureDetail, OutputManifest};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::{RwLock, broadcast};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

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
    async fn supervise_shared_recovery<F, Fut>(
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

    fn recovery_interval(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.inner.deployment_policy.shared_store_rescan_secs.max(1))
    }

    async fn shared_store_recovery_worker(&self, shutdown: CancellationToken) {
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
    async fn retry_suspended_reconciliation(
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
    async fn finish_suspension(&self, run_id: &str, interaction: &Interaction) -> bool {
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
    async fn requeue_answered_suspension(&self, run_id: &str, run_dir: &Utf8Path) -> bool {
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

    async fn finish_run(&self, run_id: String, progress: Progress) {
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
    async fn finish_canceled_run(&self, run_id: &str, record: &RunRecord, progress: &Progress) {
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
