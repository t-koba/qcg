use crate::artifacts::VerifiedArtifact;
use crate::queue::PriorityPermits;
use crate::summaries::fold_run_state;
use api::{ApiError, RunStatus};
use api::{ConfirmSpec, FormSpec, RunEvent};
use camino::Utf8PathBuf;
use contract::Contract;
use model::OutputManifest;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::sync::{RwLock, broadcast};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunStoreMode {
    Exclusive,
    SharedFilesystem,
}

/// Shared-store recovery health, not process liveness or admission readiness.
/// No error details or run identity are exposed through this status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SharedRecoveryStatus {
    Disabled,
    Starting,
    Healthy,
    Degraded,
    Restarting,
}

/// Deployment policy applied atomically at service construction (E04).
/// Bundled so constructors stay within the argument limit and policy can
/// never be half-applied by a racing setter during recovery.
#[derive(Debug, Clone, Copy)]
pub struct ServiceDeploymentPolicy {
    /// Frozen host daemon budgets, separate from workload/run policy.
    pub container_timeouts: policy::ContainerTimeouts,
    /// Maximum retained read-view memory charge. Zero disables retention.
    pub read_cache_max_bytes: usize,
    pub max_total_steps: Option<usize>,
    pub preemption_enabled: bool,
    /// Cooperative step/wave boundary by default; interrupt is explicit.
    pub elapsed_budget_mode: policy::ElapsedBudgetMode,
    pub preemption_mode: policy::PreemptionMode,
    /// Preserve the prior FIFO key on scheduler preemption by default.
    pub preemption_queue_position: policy::PreemptionQueuePosition,
    /// Deployment audit floor. It can only raise observation persistence:
    /// a `standard` floor overrides any generator-level reduction.
    pub audit_floor: policy::AuditFloor,
    /// Terminal runs kept by the automatic retention sweep.
    pub gc_keep: usize,
    /// Additional failed runs kept for post-mortems.
    pub gc_keep_failed: usize,
    /// Seconds between automatic retention sweeps.
    pub gc_interval_secs: u64,
    /// Attempts per retention pass, including the first; must be nonzero.
    pub gc_retry_attempts: u32,
    /// Delay between failed attempts, in milliseconds; zero retries immediately.
    pub gc_retry_delay_ms: u32,
    /// Deployment cap on parallel wave scheduling. `None` uses the CPU
    /// count.
    pub max_parallel_steps: Option<usize>,
    /// Deployment-owned parallel compatibility; only fail-fast exists.
    pub parallel_compatibility: policy::scheduling::ParallelCompatibility,
    /// Capacity of the per-run live event broadcast channel.
    pub live_event_channel_capacity: usize,
    /// Shared-mode journal follow cadence, in milliseconds.
    pub journal_poll_interval_millis: u64,
    /// Directory scan cap for run/generator roots.
    pub max_directory_scan_entries: usize,
    /// Shared-store abandoned-run rescan cadence, in seconds.
    pub shared_store_rescan_secs: u64,
    /// Seconds between queued-run resumes, pre-execution journal-observation
    /// retries, and retries for suspended runs marked after failed cgroup/effect
    /// reconciliation. Healthy suspended runs are not retried by this resumer.
    pub queued_resumer_secs: u64,
}
impl Default for ServiceDeploymentPolicy {
    fn default() -> Self {
        Self {
            container_timeouts: policy::ContainerTimeouts::default(),
            read_cache_max_bytes: policy::DEFAULT_READ_CACHE_BYTES,
            max_total_steps: None,
            preemption_enabled: true,
            elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
            preemption_mode: policy::PreemptionMode::default(),
            preemption_queue_position: policy::PreemptionQueuePosition::default(),
            audit_floor: policy::AuditFloor::Minimal,
            gc_keep: policy::DEFAULT_GC_KEEP,
            gc_keep_failed: policy::DEFAULT_GC_KEEP_FAILED,
            gc_interval_secs: policy::DEFAULT_GC_INTERVAL_SECS,
            gc_retry_attempts: 3,
            gc_retry_delay_ms: 200,
            max_parallel_steps: None,
            parallel_compatibility: policy::scheduling::ParallelCompatibility::default(),
            live_event_channel_capacity: policy::LIVE_EVENT_CHANNEL_CAPACITY,
            journal_poll_interval_millis: policy::JOURNAL_POLL_INTERVAL_MILLIS,
            max_directory_scan_entries: policy::DEFAULT_MAX_DIRECTORY_SCAN_ENTRIES,
            shared_store_rescan_secs: policy::DEFAULT_STORE_RESCAN_SECS,
            queued_resumer_secs: policy::DEFAULT_QUEUED_RESUMER_SECS,
        }
    }
}
#[derive(Debug, thiserror::Error)]
pub enum ServiceError {
    #[error("{0}")]
    Invalid(String),
    /// An ordinary, not-yet-started fork has its own queue but no usable manifest.
    #[error("fork tree commit: {0}")]
    ForkTreeCommitUnavailable(&'static str),
    #[error("artifact count exceeds limit")]
    ArtifactEntries,
    #[error("payload is too large: {actual} > {limit} bytes")]
    TooLarge { actual: usize, limit: usize },
    /// A journal check-and-append precondition lost a race. Carried typed
    /// (never string-matched) so rejection classifiers cannot mistake other
    /// journal failures for a lost race.
    #[error("journal precondition failed: {0}")]
    PreconditionFailed(String),
    #[error("invalid form answer: {0}")]
    InvalidAnswer(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Zip(#[from] zip::result::ZipError),
}
impl ServiceError {
    /// Keep operator context typed: error text can contain arbitrary input.
    pub(crate) fn diagnostic_fields(
        &self,
    ) -> (&'static str, Option<std::io::ErrorKind>, Option<i32>) {
        let cause = match self {
            Self::Io(io) | Self::Zip(zip::result::ZipError::Io(io)) => {
                return ("io", Some(io.kind()), io.raw_os_error());
            }
            Self::Json(error) => return ("json", error.io_error_kind(), None),
            Self::Zip(_) => "zip",
            Self::Invalid(_) => "invalid",
            Self::ForkTreeCommitUnavailable(_) => "fork_tree_commit_unavailable",
            Self::ArtifactEntries => "artifact_entries",
            Self::TooLarge { .. } => "too_large",
            Self::PreconditionFailed(_) => "precondition_failed",
            Self::InvalidAnswer(_) => "invalid_answer",
        };
        (cause, None, None)
    }

    // These variants display transparently; keep their typed sources until
    // the API boundary without changing the response text.
    pub(crate) fn journal(error: engine::JournalError) -> Self {
        match error {
            engine::JournalError::Io(io) => Self::Io(io),
            engine::JournalError::Json(json) => Self::Json(json),
            other => Self::invalid(other),
        }
    }

    pub(crate) fn invalid(error: impl std::fmt::Display) -> Self {
        Self::Invalid(error.to_string())
    }
}
impl From<ServiceError> for ApiError {
    fn from(error: ServiceError) -> Self {
        match error {
            ServiceError::TooLarge { actual, limit } => Self::TooLarge {
                actual_bytes: actual,
                limit_bytes: limit,
            },
            ServiceError::InvalidAnswer(detail) => {
                Self::invalid_field("values", format!("invalid form answer: {detail}"))
            }
            ServiceError::ArtifactEntries => {
                Self::invalid_field("artifacts", "artifact count exceeds limit")
            }
            other => Self::internal(other.to_string()),
        }
    }
}
/// Deployment binding for the per-run total step ceiling. Both startup
/// paths resolve it through [`resolve_max_total_steps`] before building a
/// service, so direct runs and the HTTP listener enforce one frozen value.
pub const MAX_TOTAL_STEPS_ENV: &str = "MAX_TOTAL_STEPS";

/// Single resolver for the deployment step ceiling, whether supplied by
/// `serve --max-total-steps` or parsed from `MAX_TOTAL_STEPS` by direct runs.
/// `None` keeps the engine default; zero is refused instead of silently
/// blocking every run.
pub fn resolve_max_total_steps(flag: Option<usize>) -> Result<Option<usize>, String> {
    match flag {
        Some(0) => Err("MAX_TOTAL_STEPS must be greater than zero".to_string()),
        other => Ok(other),
    }
}

impl ServiceDeploymentPolicy {
    /// Resolves the step ceiling from `MAX_TOTAL_STEPS` for startup paths
    /// without a clap flag. Unset means the engine default; any other
    /// unparseable value fails closed at boot.
    pub fn with_max_total_steps_env(mut self) -> Result<Self, String> {
        let value = match std::env::var(MAX_TOTAL_STEPS_ENV) {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => return Ok(self),
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(format!("{MAX_TOTAL_STEPS_ENV} must be UTF-8"));
            }
        };
        let parsed = value
            .parse::<usize>()
            .map_err(|error| format!("invalid {MAX_TOTAL_STEPS_ENV} `{value}`: {error}"))?;
        self.max_total_steps = resolve_max_total_steps(Some(parsed))?;
        Ok(self)
    }

    /// Resolve host scheduling environment once before constructing a service.
    /// Callers cannot supply any of these choices on a run request.
    pub fn with_scheduling_env(mut self) -> Result<Self, String> {
        self.preemption_enabled = policy::parse_bool_env("PREEMPTION", true)?;
        self.elapsed_budget_mode = policy::ElapsedBudgetMode::from_env("ELAPSED_BUDGET_MODE")?;
        self.preemption_mode = policy::PreemptionMode::from_env("PREEMPTION_MODE")?;
        self.preemption_queue_position =
            policy::PreemptionQueuePosition::from_env("PREEMPTION_QUEUE_POSITION")?;
        Ok(self)
    }

    /// Resolve the per-run live event broadcast capacity from the deployment
    /// environment. Every startup path must call this once so the effective
    /// service channel capacity has a single owner and rejects bad values.
    pub fn with_live_event_channel_capacity_env(mut self) -> Result<Self, String> {
        let capacity = policy::parse_bounded_env(
            "LIVE_EVENT_CHANNEL_CAPACITY",
            policy::LIVE_EVENT_CHANNEL_CAPACITY as u64,
            policy::MIN_LIVE_EVENT_CHANNEL_CAPACITY as u64,
            policy::MAX_LIVE_EVENT_CHANNEL_CAPACITY as u64,
        )?;
        self.live_event_channel_capacity = usize::try_from(capacity)
            .map_err(|_| "LIVE_EVENT_CHANNEL_CAPACITY is not representable".to_string())?;
        Ok(self)
    }
}
#[derive(Debug, Clone)]
pub struct LocalService {
    pub(crate) inner: Arc<LocalServiceInner>,
}

#[derive(Debug, Clone)]
pub struct DirectRun {
    pub generator_path: Utf8PathBuf,
    pub inputs: BTreeMap<String, Value>,
    pub output_dir: Utf8PathBuf,
    pub json_events: bool,
    pub interactive: bool,
    pub answers: BTreeMap<String, Value>,
    pub confirmations: BTreeMap<String, bool>,
    pub llm_seed_override: Option<u64>,
    /// Caller-owned cancellation; completion waits for cleanup and journal settlement.
    pub cancellation: CancellationToken,
}

#[derive(Debug, Clone)]
pub struct DirectRunEvents {
    pub manifest: OutputManifest,
    pub events: Vec<RunEvent>,
}

#[derive(Debug)]
pub(crate) struct LocalServiceInner {
    pub(crate) read_store: Arc<crate::read_store::ReadStore>,
    pub(crate) queue_cache: tokio::sync::Mutex<Option<crate::runs_api::QueueCache>>,
    /// All generator roots in precedence order; the first root containing an
    /// id wins and is also the writable install target. Later roots (for
    /// example the bundled `share/<product>/generators`) are read-only catalogs.
    pub(crate) generator_roots: Vec<Utf8PathBuf>,
    pub(crate) runs_dir: Utf8PathBuf,
    pub(crate) runs: RwLock<BTreeMap<String, RunRecord>>,
    /// Recovery candidates retain their strongest evidence across retries and
    /// concurrent scans. Only unverified hints may clear on missing evidence.
    pub(crate) unreconciled_effects: Mutex<crate::effects::EffectCandidates>,
    /// Suspended runs whose pre-execution cgroup/effect reconciliation failed.
    /// Cleared on successful reconciliation; the queued resumer prunes missing
    /// or terminal runs without replaying healthy suspended work.
    pub(crate) reconciliation_retries: Mutex<std::collections::BTreeSet<String>>,
    pub(crate) llm_runtime: Arc<llm::LlmRuntime>,
    pub(crate) execution_permits: Arc<PriorityPermits>,
    pub(crate) max_active_runs: usize,
    pub(crate) max_tracked_runs: usize,
    pub(crate) run_store_mode: RunStoreMode,
    pub(crate) shared_recovery_status: Mutex<SharedRecoveryStatus>,
    pub(crate) _runs_lock: Option<crate::run_dirs::RunStoreLock>,
    pub(crate) queue_notify: Arc<tokio::sync::Notify>,
    /// Stable identity of this service process for shared-store ownership.
    pub(crate) owner_id: String,
    /// Deployment policy frozen at construction (E04): `Copy` by design,
    /// stored by value and read without locking. Post-construction setters
    /// were removed so policy can never race recovery execution.
    pub(crate) deployment_policy: ServiceDeploymentPolicy,
    /// Set by the embedding server when graceful shutdown starts. New
    /// admissions (start, fork, answer, confirm) are refused from then on,
    /// so internal callers cannot race the shutdown snapshot (E05).
    pub(crate) shutdown: CancellationToken,
    /// Shared journal pollers, one per run with active subscribers.
    /// Subscribers share the underlying poll task instead of each spawning
    /// their own 250 ms loop, so N subscribers cost one task (E12).
    pub(crate) journal_pollers:
        std::sync::Mutex<BTreeMap<String, tokio::sync::broadcast::Sender<api::RunEvent>>>,
}
/// A task slot owns execution only while its handle is present AND
/// unfinished. A finished handle (completed, aborted, or panicked) no
/// longer owns anything. Every liveness check must use this instead of a
/// bare `is_some`: a parked finished handle otherwise reads as a live
/// owner, starving refresh merges, resumer adoption, and early answers
/// while `delete_run` (which already checks `is_finished`) disagrees
/// (E12).
pub(crate) fn task_slot_is_live(slot: &Mutex<Option<JoinHandle<()>>>) -> bool {
    slot.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .as_ref()
        .is_some_and(|handle| !handle.is_finished())
}

/// The single constructor for a per-run live-event channel pair. `capacity`
/// is supplied by the caller; this function neither chooses a default nor
/// validates the value.
///
/// Both production paths route through here: fresh-run admission via
/// `LocalService::new_live_event_channel`, and recovery rehydration
/// (`rehydrate_run`, which runs before any `LocalService` exists) by calling
/// this function directly.
pub(crate) fn new_live_event_channel(
    capacity: usize,
) -> (broadcast::Sender<RunEvent>, broadcast::Receiver<RunEvent>) {
    broadcast::channel(capacity)
}

#[derive(Debug, Clone)]
pub(crate) struct RunRecord {
    pub(crate) contract: Contract,
    pub(crate) contract_sha256: String,
    /// API admissions always pin a package; direct ephemeral runs do not.
    pub(crate) package_sha256: Option<String>,
    pub(crate) inputs: BTreeMap<String, Value>,
    pub(crate) answers: BTreeMap<String, Value>,
    pub(crate) confirmations: BTreeMap<String, bool>,
    pub(crate) priority: i32,
    pub(crate) parent_run_id: Option<String>,
    /// Set while a preemption is in flight; the engine task must skip its
    /// terminal settlement so the requeued run can resume.
    pub(crate) preempted: bool,
    pub(crate) state: RunStatus,
    pub(crate) run_dir: Utf8PathBuf,
    pub(crate) artifacts: Option<OutputManifest>,
    pub(crate) question: Option<FormSpec>,
    pub(crate) confirm: Option<ConfirmSpec>,
    pub(crate) events: broadcast::Sender<RunEvent>,
    pub(crate) cancellation: CancellationToken,
    pub(crate) scheduler_yield: CancellationToken,
    // Plain `std` mutex by design: every critical section only takes or
    // inspects the handle without awaiting while held, so it never blocks
    // the executor; a Tokio mutex would add no safety here (E03).
    pub(crate) task: Arc<Mutex<Option<JoinHandle<()>>>>,
    pub(crate) queued_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Owning service process for shared-store coordination. Empty means
    /// unowned (recovered); the first process to spawn claims ownership.
    pub(crate) owner_id: String,
    /// Direct-execution placeholder registered only for unified queue
    /// ordering. The inline direct driver owns execution, so the queue
    /// resumres must never adopt it into a second engine task.
    pub(crate) ephemeral: bool,
    /// Static operator-diagnostic causes retained only in memory for this
    /// run: the variant-derived engine completion cause recorded at terminal
    /// settlement, any admission-snapshot cleanup evidence, and the
    /// external-operation completion-record failure signaled by the engine.
    /// Bounded by this record's lifetime (evicted with the run); never
    /// journaled, logged, emitted as an event, or included in any other API
    /// response. Served only through the bearer-protected diagnostics route.
    pub(crate) diagnostics: Vec<api::RunDiagnosticCause>,
}

impl RunRecord {
    /// Records one static diagnostic cause, deduplicated. The vocabulary is
    /// fixed (engine completion classes, the completion-record failure, plus
    /// admission cleanup evidence), so a run retains at most one entry per
    /// distinct cause.
    pub(crate) fn push_diagnostic(&mut self, cause: api::RunDiagnosticCause) {
        if !self.diagnostics.contains(&cause) {
            self.diagnostics.push(cause);
        }
    }

    /// Clears any pending prompt display; settlement and requeue share one path.
    pub(crate) fn clear_prompt(&mut self) {
        self.question = None;
        self.confirm = None;
    }

    /// Takes the engine task handle; discarding callers drop it, owners join it.
    pub(crate) fn take_task_slot(&self) -> Option<JoinHandle<()>> {
        self.task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }
}

/// Records an engine-signaled external-operation completion-record append
/// failure as the static, redacted cause on the run-scoped record. The
/// boolean carries no paths, ids, displays, or outcome content; the cause
/// itself is a fixed category. No journal, event, snapshot, log, or error
/// surface is touched: the record is the only destination, and its lifetime
/// bounds the signal.
pub(crate) async fn note_operation_completion_record_failed(service: &LocalService, run_id: &str) {
    let mut runs = service.inner.runs.write().await;
    if let Some(record) = runs.get_mut(run_id) {
        record.push_diagnostic(api::RunDiagnosticCause::EngineOperationCompletionRecordFailed);
    }
}

/// Open journal handle for constant-memory HTTP delivery. The configured
/// total bound (when any) was already enforced against the file size before
/// the first byte is served.
#[derive(Debug)]
pub struct JournalStream {
    pub file: tokio::fs::File,
    pub len: u64,
    pub limit: Option<usize>,
    /// Observation stream opened alongside the durable journal when it
    /// exists. The HTTP journal view merges both by seq so clients keep
    /// seeing one ordered record stream (ADR 0001).
    pub audit: Option<tokio::fs::File>,
    pub audit_len: u64,
    /// Effective byte bound for the observation stream, checked at open
    /// before a single audit byte is served and re-applied while reading, so
    /// the audit side can never be the unbounded allocation the durable
    /// journal is not allowed to be.
    pub audit_limit: Option<usize>,
}

/// Prepared bundle with pinned source lengths for streaming.
#[derive(Debug, Clone)]
pub struct RunBundleParts {
    pub(crate) source_bytes: u64,
    pub(crate) entry_count: usize,
    pub(crate) snapshot_bytes: Vec<u8>,
    pub(crate) inputs_bytes: Vec<u8>,
    pub(crate) outputs_bytes: Option<Vec<u8>>,
    pub(crate) journal: Utf8PathBuf,
    pub(crate) journal_len: u64,
    pub(crate) audit_len: Option<u64>,
    pub(crate) verified: Vec<VerifiedArtifact>,
    pub(crate) directories: Vec<Utf8PathBuf>,
}

/// Exposes sibling run states to engine `await` nodes: live memory first,
// then the durable journal fold.
#[derive(Debug, Clone)]
pub(crate) struct ServiceSnapshotSource {
    pub(crate) service: LocalService,
}

#[async_trait::async_trait]
impl engine::RunSnapshotSource for ServiceSnapshotSource {
    async fn run_status(&self, run_id: &str) -> Option<RunStatus> {
        if let Some(record) = self.service.inner.runs.read().await.get(run_id) {
            return Some(record.state);
        }
        let run_dir = self.service.run_dir_for(run_id).await.ok()?;
        // Unknown run status blocks awaiters instead of proceeding: a
        // failed fold must never read as terminated. An unsettled run reads
        // as queued so awaiters keep waiting instead of proceeding on a
        // possibly live run misreported as dead.
        Some(
            fold_run_state(&run_dir)
                .ok()?
                .terminal
                .map(|terminal| crate::lifecycle::terminal_status(&terminal))
                .unwrap_or(RunStatus::Queued),
        )
    }
}

/// Effective execution policy resolved once at admission from the contract
/// request and the deployment ceiling (3.4). Values are never silently
/// truncated: when the ceiling caps the contract, the origin records it so
/// CLI plan output, API snapshots, and the journal agree on the enforced
/// value instead of each layer reinterpreting environment or constants.
#[derive(Debug, Clone)]
pub(crate) struct ResolvedExecutionPolicy {
    pub(crate) max_total_steps: usize,
    pub(crate) max_parallel_steps: usize,
    pub(crate) origin: String,
}

impl ResolvedExecutionPolicy {
    /// Resolves the contract request against the deployment ceiling. The
    /// ceiling comes from explicit host configuration (`None` means the
    /// engine default), never from environment reads inside the service.
    pub(crate) fn resolve(
        contract_max_steps: usize,
        service_ceiling: Option<usize>,
        service_max_parallel: Option<usize>,
    ) -> Self {
        let ceiling = service_ceiling.unwrap_or_else(engine::RunOptions::default_max_total_steps);
        let effective = ceiling.min(contract_max_steps);
        let origin = if effective < contract_max_steps {
            format!("service-ceiling:{ceiling} caps contract:{contract_max_steps}")
        } else {
            format!("contract:{contract_max_steps}")
        };
        if effective < contract_max_steps {
            tracing::warn!(
                diagnostic_code = "contract_step_budget_capped",
                operation = "resolve_execution_policy",
                object = "max_total_steps",
                cause = "contract_exceeds_ceiling",
                ceiling,
                contract_max_steps,
                "deployment ceiling caps the contract step budget; effective value is reported, not silently applied"
            );
        }
        Self {
            max_total_steps: effective,
            max_parallel_steps: service_max_parallel
                .unwrap_or_else(engine::RunOptions::default_max_parallel_steps)
                .max(1),
            origin,
        }
    }

    /// Reuses the admission instant recorded in the journal so a ceiling
    /// change mid-run cannot diverge admission from execution (E04).
    /// A journal without the recorded field is an explicit error, never a
    /// silent fresh resolution: every admission path records the field, so
    /// its absence means a corrupt journal (E04).
    pub(crate) fn for_execution(
        journal_values: &[serde_json::Value],
        service_max_parallel: Option<usize>,
    ) -> Result<Self, String> {
        // Journal values use `t` for the event kind with top-level fields
        // (see summaries readers and writer.rs); `kind`/`data` never occur
        // here, so matching them would always miss (E04).
        // Fork-aware (E03): a fork checkpoint copy carries the source's
        // `run_queued` ahead of a `run_forked` marker, then the fork's own
        // admission `run_queued` follows. Resolving against the first
        // `run_queued` would apply the source's ceiling to the fork, so the
        // fork's own admission (the last `run_queued` sequenced after every
        // `run_forked`) wins. Start journals carry a single `run_queued`,
        // where first and last coincide. Position-based (not seq-based) so
        // in-memory synthesized admissions without seq still resolve.
        let last_fork_pos = journal_values.iter().rposition(|value| {
            value.get("t").and_then(serde_json::Value::as_str) == Some("run_forked")
        });
        let mut matched: Option<usize> = None;
        for (index, value) in journal_values.iter().enumerate() {
            if last_fork_pos.is_some_and(|fork| index <= fork) {
                continue;
            }
            let is_queued = value
                .get("t")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|kind| kind == "run_queued");
            if !is_queued {
                continue;
            }
            if value
                .get("effective_max_total_steps")
                .and_then(serde_json::Value::as_u64)
                .and_then(|steps| usize::try_from(steps).ok())
                .is_some()
            {
                matched = Some(index);
            }
        }
        if let Some(index) = matched
            && let Some(steps) = journal_values[index]
                .get("effective_max_total_steps")
                .and_then(serde_json::Value::as_u64)
                .and_then(|steps| usize::try_from(steps).ok())
        {
            return Ok(Self {
                max_total_steps: steps,
                max_parallel_steps: service_max_parallel
                    .unwrap_or_else(engine::RunOptions::default_max_parallel_steps)
                    .max(1),
                origin: "journaled-admission".to_string(),
            });
        }
        Err("journaled run_queued event lacks effective_max_total_steps; refusing to run under a re-resolved ceiling".to_string())
    }
}

/// State update computed outside the run-map lock, then applied under it.
pub(crate) struct FinishTransition {
    pub(crate) state: Option<RunStatus>,
    pub(crate) artifacts: Option<OutputManifest>,
    pub(crate) question: Option<FormSpec>,
    pub(crate) confirm: Option<ConfirmSpec>,
    pub(crate) writes: Vec<(&'static str, Value)>,
}

impl FinishTransition {
    pub(crate) fn finished(state: RunStatus) -> Self {
        Self {
            state: Some(state),
            artifacts: None,
            question: None,
            confirm: None,
            writes: Vec::new(),
        }
    }
}

#[cfg(test)]
mod policy_tests {
    use super::ResolvedExecutionPolicy;

    #[test]
    fn deployment_ceiling_resolution_is_shared_and_fails_closed() {
        use crate::{MAX_TOTAL_STEPS_ENV, ServiceDeploymentPolicy, resolve_max_total_steps};
        assert_eq!(resolve_max_total_steps(None), Ok(None));
        assert_eq!(resolve_max_total_steps(Some(3)), Ok(Some(3)));
        assert_eq!(
            resolve_max_total_steps(Some(0)),
            Err("MAX_TOTAL_STEPS must be greater than zero".into())
        );
        assert_eq!(MAX_TOTAL_STEPS_ENV, "MAX_TOTAL_STEPS");
        assert_eq!(ServiceDeploymentPolicy::default().max_total_steps, None);
    }

    #[test]
    fn service_ceiling_caps_contract_with_origin() {
        let policy = ResolvedExecutionPolicy::resolve(100, Some(40), None);
        assert_eq!(policy.max_total_steps, 40);
        assert_eq!(policy.origin, "service-ceiling:40 caps contract:100");
        let unlimited = ResolvedExecutionPolicy::resolve(100, None, None);
        assert!(unlimited.max_total_steps >= 100);
        assert_eq!(unlimited.origin, "contract:100");
    }
}

#[cfg(test)]
mod send_probe_tests {
    fn assert_send<T: Send>() {}
    fn assert_sync<T: Sync>() {}
    #[test]
    fn probe_send_bounds() {
        assert_send::<crate::LocalService>();
        assert_sync::<crate::LocalService>();
        assert_send::<crate::lifecycle::SpawnRun>();
        assert_sync::<crate::lifecycle::SpawnRun>();
        assert_send::<crate::types::RunRecord>();
        assert_sync::<crate::types::RunRecord>();
        assert_send::<contract::Contract>();
        assert_sync::<contract::Contract>();
        assert_send::<contract::Manifest>();
        assert_sync::<contract::Manifest>();
        assert_send::<contract::Graph>();
        assert_send::<api::RunEvent>();
        assert_sync::<api::RunEvent>();
        assert_send::<api::FormSpec>();
        assert_send::<api::ConfirmSpec>();
        assert_send::<model::OutputManifest>();
        assert_send::<std::fs::File>();
        assert_send::<tokio::task::JoinHandle<()>>();
        assert_send::<crate::types::ServiceError>();
        assert_sync::<crate::types::ServiceError>();
        assert_send::<std::fs::File>();
        assert_send::<tokio::sync::broadcast::Sender<api::RunEvent>>();
        assert_send::<api::ToolCallEventData>();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deployment_parallel_compatibility_defaults_to_fail_fast() {
        assert_eq!(
            ServiceDeploymentPolicy::default().parallel_compatibility,
            policy::scheduling::ParallelCompatibility::FailFast
        );
    }
}
