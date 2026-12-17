use crate::{
    CmdGateway, FsGateway, HttpGateway, SecretStore, StepError, StepRegistry, TemplateService,
};
use api::RunStatus;
use api::{ConfirmSpec, FormSpec, RunEvent};
use camino::Utf8PathBuf;
use contract::Contract;
use contract::FieldType;
use contract::NodeDef;
use model::{FileValue, OutputManifest};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

/// Maps typed OS failure kinds to fixed diagnostic values; never formats the
/// error display, which may contain a path or other untrusted text.
pub(crate) fn io_failure_kind(kind: std::io::ErrorKind) -> &'static str {
    match kind {
        std::io::ErrorKind::NotFound => "not_found",
        std::io::ErrorKind::PermissionDenied => "permission_denied",
        std::io::ErrorKind::StorageFull => "storage_full",
        std::io::ErrorKind::ReadOnlyFilesystem => "read_only_filesystem",
        std::io::ErrorKind::NotADirectory => "not_a_directory",
        std::io::ErrorKind::IsADirectory => "is_a_directory",
        std::io::ErrorKind::DirectoryNotEmpty => "directory_not_empty",
        std::io::ErrorKind::AlreadyExists => "already_exists",
        std::io::ErrorKind::InvalidInput => "invalid_input",
        std::io::ErrorKind::TimedOut => "timed_out",
        std::io::ErrorKind::Interrupted => "interrupted",
        std::io::ErrorKind::UnexpectedEof => "unexpected_eof",
        std::io::ErrorKind::OutOfMemory => "out_of_memory",
        std::io::ErrorKind::CrossesDevices => "crosses_devices",
        _ => "io_error",
    }
}

use super::checkpoint::CheckpointAccounting;
use super::replay::ReplayedStep;
use policy::DEFAULT_MAX_TOTAL_STEPS;

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error(transparent)]
    Contract(#[from] contract::ContractError),
    #[error(transparent)]
    Step(#[from] StepError),
    /// Resume re-enters the agent continuation rather than settling a control-flow failure;
    /// preserve the original error for diagnostics and classification.
    #[error(transparent)]
    ResumableAgent(Box<EngineError>),
    #[error("{0}")]
    Settled(model::FailureDetail),
    #[error(transparent)]
    Gateway(#[from] crate::GatewayError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Journal(#[from] crate::JournalError),
    #[error("expression error in node `{node}`: {message}")]
    Expr { node: String, message: String },
    #[error("run failed: {0}")]
    Failed(String),
    /// The workspace was rewound to an older revision instead of projecting
    /// the latest pinned revision. Distinct from corruption so operators can
    /// tell a rollback apart from damaged bookkeeping (E06).
    #[error("run workspace was rewound: {0}")]
    Rewound(String),
    #[error("run was canceled")]
    Canceled,
    #[error("run yielded at a scheduler boundary")]
    Yielded,
    #[error("run is waiting for user input: {question_id}")]
    NeedsUser {
        question_id: String,
        question: Box<FormSpec>,
    },
    #[error("run is waiting for side-effect confirmation: {confirm_id}")]
    NeedsConfirm {
        confirm_id: String,
        confirm: Box<ConfirmSpec>,
    },
}

#[derive(Debug)]
pub enum Progress {
    Yielded,
    Advanced,
    Suspended(crate::Interaction),
    Done(OutputManifest),
    Failed(RunFailure),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunFailureKind {
    Canceled,
    Execution,
    /// Rollback is distinct from corruption via Progress::Failed (E06); FailureCode remains ExecutionFailed.
    Rewound,
}

#[derive(Debug)]
pub struct RunFailure {
    pub kind: RunFailureKind,
    /// The same canonical detail persisted in step/run failure records.
    pub detail: model::FailureDetail,
    /// Static operator-diagnostic cause derived from the originating
    /// `EngineError` variant at completion time, never from display text.
    /// Served only by the bearer-protected diagnostics route; never
    /// journaled, logged, or included in any other API response.
    pub cause: api::RunDiagnosticCause,
}

impl std::ops::Deref for RunFailure {
    type Target = model::FailureDetail;
    fn deref(&self) -> &Self::Target {
        &self.detail
    }
}

#[derive(Clone, Copy)]
pub(crate) struct NamedNodeTarget<'a> {
    pub(crate) owner_path: &'a str,
    pub(crate) node_id: &'a str,
    pub(crate) attempt: u32,
}

pub(crate) struct ForeachIteration<'a> {
    pub(crate) node: &'a NodeDef,
    pub(crate) block: &'a [NodeDef],
    pub(crate) index: usize,
    pub(crate) item: Value,
}

/// Static operator-diagnostic cause for an engine completion error.
///
/// Matches only the `EngineError` variant (recursing through
/// `ResumableAgent`, unwrapping nothing else): node names, messages, paths,
/// URLs, and every other display payload are ignored, so two errors of one
/// variant always share one cause no matter what untrusted text they carry.
/// Suspensions (`Yielded`, `NeedsUser`, `NeedsConfirm`) are not completions
/// and have no cause.
pub fn diagnostic_cause_for_error(error: &EngineError) -> Option<api::RunDiagnosticCause> {
    use api::RunDiagnosticCause::*;
    match error {
        EngineError::ResumableAgent(inner) => diagnostic_cause_for_error(inner),
        EngineError::Contract(_) => Some(EngineContract),
        EngineError::Step(_) => Some(EngineStep),
        EngineError::Gateway(_) => Some(EngineGateway),
        EngineError::Io(_) => Some(EngineIo),
        EngineError::Journal(_) => Some(EngineJournal),
        EngineError::Expr { .. } => Some(EngineExpression),
        EngineError::Failed(_) => Some(EngineFailed),
        EngineError::Settled(_) => Some(EngineSettled),
        EngineError::Rewound(_) => Some(EngineRewound),
        EngineError::Canceled => Some(EngineCanceled),
        EngineError::Yielded | EngineError::NeedsUser { .. } | EngineError::NeedsConfirm { .. } => {
            None
        }
    }
}

impl EngineError {
    pub(crate) fn is_resumable_agent(&self) -> bool {
        matches!(self, Self::ResumableAgent(_))
    }

    pub fn is_canceled(&self) -> bool {
        matches!(
            self,
            Self::Canceled | Self::Gateway(crate::GatewayError::Canceled)
        ) || matches!(self, Self::Step(error) if error.is_cancelled())
    }
}

/// Single canonical output-name resolution shared by the sequential loop,
/// the parallel wave, and repair/regenerate paths (E10). A node's declared
/// `output` alias wins; otherwise the node id names its own output.
pub(crate) fn output_name_for(node: &contract::NodeDef) -> &str {
    node.output.as_deref().unwrap_or(&node.id)
}

/// Canonical projection shared by durable step failures and host reports.
pub(crate) fn failure_detail_for_error(error: &EngineError) -> model::FailureDetail {
    use model::{BudgetExhaustion, FailureCode, FailureDetail};
    let mut detail = FailureDetail::from(error.to_string());
    detail.code = match error {
        EngineError::ResumableAgent(error) => return failure_detail_for_error(error),
        EngineError::Settled(detail) => return detail.clone(),
        EngineError::Step(
            StepError::ElapsedExceeded {
                used, limit_secs, ..
            }
            | StepError::ElapsedExpiredBeforeStart { used, limit_secs },
        ) => {
            detail.exhaustion = Some(BudgetExhaustion::elapsed(*used, *limit_secs));
            FailureCode::ElapsedExceeded
        }
        EngineError::Step(StepError::TimedOut { .. }) => FailureCode::TimedOut,
        EngineError::Step(
            StepError::BudgetExceeded {
                resource,
                used,
                limit,
            }
            | StepError::LocalResourceExhausted {
                resource,
                used,
                allowed: limit,
                ..
            },
        ) => {
            detail.exhaustion = Some(BudgetExhaustion {
                resource: (*resource).into(),
                used: *used,
                allowed: *limit,
                used_subsec_nanoseconds: None,
            });
            if matches!(error, EngineError::Step(StepError::BudgetExceeded { .. })) {
                FailureCode::BudgetExceeded
            } else {
                FailureCode::ExecutionFailed
            }
        }
        EngineError::Step(StepError::GlobalStepBudgetExceeded { used, allowed, .. }) => {
            detail.exhaustion = Some(BudgetExhaustion {
                resource: "steps".into(),
                used: *used,
                allowed: *allowed,
                used_subsec_nanoseconds: None,
            });
            FailureCode::BudgetExceeded
        }
        EngineError::Step(StepError::ProviderContextExhausted { .. }) => {
            FailureCode::ProviderContextExhausted
        }
        EngineError::Step(StepError::Refused { .. }) => FailureCode::Refused,
        EngineError::Step(StepError::McpAuthorizationRequired { .. }) => {
            FailureCode::McpAuthorizationRequired
        }
        _ if error.is_canceled() => FailureCode::Canceled,
        _ => FailureCode::ExecutionFailed,
    };
    detail
}
/// Maps an engine error to its distinct `RunFailureKind` without collapsing
/// `Rewound` into generic execution failure (E06).
pub(crate) fn failure_kind_for_error(error: &EngineError) -> RunFailureKind {
    if error.is_canceled() {
        RunFailureKind::Canceled
    } else if matches!(error, EngineError::Rewound(_)) {
        RunFailureKind::Rewound
    } else {
        RunFailureKind::Execution
    }
}
/// Shared step_finished failure/exhaustion/suspension evidence projection (E06).
/// Failed revisions always carry failed_output/failed_files, never output/files;
/// suspensions without attempt evidence pass None and an empty slice.
/// Only the payload is mutated, so parallel tasks can share this helper.
/// confirm_request is excluded: its foreign API schema rejects evidence keys.
pub(crate) fn with_failed_evidence(
    mut payload: serde_json::Value,
    failed_output: &Option<serde_json::Value>,
    failed_files: &[crate::FilePin],
) -> Result<serde_json::Value, EngineError> {
    if let Some(object) = payload.as_object_mut() {
        object.insert(
            "failed_output".into(),
            failed_output.clone().unwrap_or(serde_json::Value::Null),
        );
        // Fail closed on serialization error, never invent empty file evidence (E11/G-1).
        let failed_files = serde_json::to_value(failed_files).map_err(|error| {
            EngineError::Failed(format!(
                "failed_files evidence is not serializable: {error}"
            ))
        })?;
        object.insert("failed_files".into(), failed_files);
    }
    Ok(payload)
}

#[derive(Clone)]
pub struct RunOptions {
    pub elapsed_budget_mode: policy::ElapsedBudgetMode,
    pub output_dir: Utf8PathBuf,
    pub json_events: bool,
    pub event_sender: Option<broadcast::Sender<RunEvent>>,
    pub interactive: bool,
    pub answers: BTreeMap<String, Value>,
    pub confirmations: BTreeMap<String, bool>,
    pub max_total_steps: usize,
    pub max_parallel_steps: usize,
    pub parallel_compatibility: policy::scheduling::ParallelCompatibility,
    pub llm_provider: Option<Arc<dyn llm::LlmProvider>>,
    pub llm_seed_override: Option<u64>,
    /// Resolved `run_ref` resources by resource name. An unresolved
    /// referenced resource fails the run instead of silently skipping it.
    pub run_refs: BTreeMap<String, RunRefMaterial>,
    /// Recorded model responses of the run this run continues, if any.
    pub reuse: Option<Arc<crate::ReuseSource>>,
    /// Cooperative scheduler request, observed only between complete nodes/waves.
    /// Unlike cancellation this never interrupts already-started work.
    pub scheduler_yield: CancellationToken,
    pub cancellation: CancellationToken,
    /// Service shutdown token for shutdown-aware cancel settlement (E05).
    /// When already cancelled at cancel-settle time, the engine journals
    /// `run_interrupted` (not `run_canceled`) so shutdown converges to
    /// Interrupted. `None` means no shutdown state (direct runs), which
    /// keeps settling as Canceled.
    pub shutdown: Option<CancellationToken>,
    /// Run-scoped completion-record failure signal, shared with the run
    /// owner. Set once when an external-operation completion append fails;
    /// never carries paths, ids, displays, or outcome content. Bounded by
    /// the run (one boolean, no growth) and preserved with the `RunRecord`
    /// as a static diagnostic cause.
    pub operation_completion_record_failed: Arc<AtomicBool>,
}

impl RunOptions {
    pub fn default_max_total_steps() -> usize {
        DEFAULT_MAX_TOTAL_STEPS
    }

    pub fn default_max_parallel_steps() -> usize {
        std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1)
            .max(1)
    }
}

#[derive(Clone)]
pub struct RunContext {
    pub run_id: String,
    pub contract: Contract,
    pub(crate) read_bounds: crate::RunReadBounds,
    pub workspace: Utf8PathBuf,
    pub metadata: Utf8PathBuf,
    pub fs: FsGateway,
    pub cmd: CmdGateway,
    pub http: HttpGateway,
    /// Run-scoped cgroup-v2 cleanup scope when enabled. `None` preserves
    /// existing behavior with no crash-cleanup claim.
    pub host_cgroup: Option<policy::HostCgroupScope>,
    pub secrets: SecretStore,
    pub interactive: bool,
    pub answers: BTreeMap<String, Value>,
    pub confirmations: BTreeMap<String, bool>,
    pub llm_provider: Option<Arc<dyn llm::LlmProvider>>,
    pub llm_seed_override: Option<u64>,
    pub templates: TemplateService,
    pub cancellation: CancellationToken,
    pub(crate) terminal_cancellation: Option<CancellationToken>,
    /// Whether an enclosing executor attempt can still retry if this attempt
    /// fails. A nested timeout must not abandon its persisted MCP task while
    /// an outer attempt can replay it; only the outermost exhaustion cancels.
    pub(crate) enclosing_can_retry: bool,
    pub parallel_compatibility: policy::scheduling::ParallelCompatibility,
    /// Monotonic deadline derived from the run's `max_elapsed_seconds`
    /// budget (a `tokio::time::Instant`, never wall time). Nodes stop with
    /// a distinct elapsed error instead of running past the limit and only
    /// noticing at the next checkpoint (E11).
    pub elapsed_deadline: Option<super::ElapsedClock>,
    /// Server-side run status source for `await` nodes. Absent in
    /// single-process direct runs, where cross-run waiting is unsupported.
    pub snapshot_source: Option<Arc<dyn RunSnapshotSource>>,
    /// Resolved run references for this execution; immutable for the run.
    pub run_refs: Arc<BTreeMap<String, RunRefMaterial>>,
    pub reuse: Option<Arc<crate::ReuseSource>>,
    pub(crate) replay_through: u64,
    pub(crate) replayed_steps: Arc<BTreeMap<String, ReplayedStep>>,
    pub(crate) checkpoint_accounting: Arc<Mutex<CheckpointAccounting>>,
    /// Run-scoped completion-record failure signal, shared with the run
    /// owner. Set once when `finish_external_operation_with_warn` observes a
    /// completion-append failure; carries no paths, ids, displays, or outcome
    /// content. The owner retains the corresponding static diagnostic cause
    /// with the `RunRecord`.
    pub operation_completion_record_failed: Arc<AtomicBool>,
}

/// Provides other runs' states to `await` nodes without coupling the
/// engine to the service layer.
#[async_trait::async_trait]
pub trait RunSnapshotSource: Send + Sync {
    async fn run_status(&self, run_id: &str) -> Option<RunStatus>;
}

/// Resolved material for one `run_ref` resource: the source identity, the
/// declared artifact path, the verified revision, and the bytes to copy
/// into this run's workspace. Resolution is policy; the engine treats this
/// as an immutable, hash-pinned input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRefMaterial {
    pub source_run_id: String,
    pub artifact: String,
    pub sha256: String,
    pub bytes: Vec<u8>,
}

#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct FailFastTestHook {
    pub(crate) cutoff: Arc<tokio::sync::Notify>,
    pub(crate) resume: Arc<tokio::sync::Notify>,
    pub(crate) pause_wave_start: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) fail_next_wave_start: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) wave_start: Arc<tokio::sync::Notify>,
    pub(crate) wave_start_resume: Arc<tokio::sync::Notify>,
    pub(crate) handles: Arc<std::sync::Mutex<Vec<tokio::task::AbortHandle>>>,
}

#[derive(Clone)]
pub struct Engine {
    pub(crate) container_timeouts: policy::ContainerTimeouts,
    pub(crate) registry: StepRegistry,
    pub(crate) snapshot_source: Option<Arc<dyn RunSnapshotSource>>,
    #[cfg(test)]
    pub(crate) test_hook: Option<Arc<FailFastTestHook>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ForeachControlParams {
    pub(crate) items: String,
    pub(crate) subflow: String,
    pub(crate) max_iterations: usize,
    // No wire-compat default (Q1): manifests that predate `parallel` fail
    // closed at contract validation and here instead of silently running
    // sequentially.
    pub(crate) parallel: usize,
}

/// Normalizes file inputs to canonical `FileValue` form at admission so
/// the journal, memory records, and engine execution observe identical
/// inputs on every path.
pub fn canonical_file_inputs(
    contract: &Contract,
    mut inputs: BTreeMap<String, Value>,
) -> Result<BTreeMap<String, Value>, EngineError> {
    for field in contract
        .manifest
        .inputs
        .stages
        .iter()
        .flat_map(|stage| &stage.fields)
        .filter(|field| matches!(field.kind, FieldType::File))
    {
        let Some(value) = inputs.get(&field.id) else {
            continue;
        };
        let file = FileValue::from_value_optional_limit(
            value,
            contract.manifest.runtime.file_input_limit_bytes,
        )
        .map_err(|error| {
            EngineError::Failed(format!("invalid file input `{}`: {error}", field.id))
        })?;
        inputs.insert(
            field.id.clone(),
            serde_json::to_value(file).map_err(|error| EngineError::Failed(error.to_string()))?,
        );
    }
    Ok(inputs)
}

/// Verified workspace bytes handed from replay verification to input
/// materialization (E06 handoff): `verify_files` already opened each pinned
/// workspace projection once (`O_NOFOLLOW` → `fstat` → read FROM FD → hash
/// THOSE bytes). The caller must not re-hash the same source; it threads
/// these digests through `preverified` and compares without re-reading.
/// Absent entries mean the path was not verified (untracked inputs) and the
/// caller falls back to a single-handle read below.
pub(crate) type PreverifiedWorkspace = BTreeMap<String, String>;

#[allow(clippy::too_many_arguments)]
pub(crate) async fn materialize_file_inputs_with_preverified(
    contract: &Contract,
    inputs: &BTreeMap<String, Value>,
    fs: &crate::FsGateway,
    resume: bool,
    pinned: &BTreeMap<String, String>,
    historical: &BTreeMap<String, std::collections::BTreeSet<String>>,
    preverified: &PreverifiedWorkspace,
) -> Result<BTreeMap<String, Value>, EngineError> {
    let mut materialized = inputs.clone();
    for field in contract
        .manifest
        .inputs
        .stages
        .iter()
        .flat_map(|stage| &stage.fields)
        .filter(|field| matches!(field.kind, FieldType::File))
    {
        let Some(value) = inputs.get(&field.id) else {
            continue;
        };
        // Field ids participate in workspace paths and must satisfy the same
        // relative-path invariant as file names (A04).
        if !policy::is_safe_relative_path(&field.id) || field.id.contains('/') {
            return Err(EngineError::Failed(format!(
                "invalid file input `{}`: field id is not a safe relative path",
                field.id
            )));
        }
        let file = FileValue::from_value_optional_limit(
            value,
            contract.manifest.runtime.file_input_limit_bytes,
        )
        .map_err(|error| {
            EngineError::Failed(format!("invalid file input `{}`: {error}", field.id))
        })?;
        let relative = format!("files/{}/{}", field.id, file.name);
        // Route internal input placement through the same workspace I/O
        // isolation as ordinary writes: parent/terminal symlink checks and
        // atomic replace (A04). Privileged placement shares the isolation
        // invariant without sharing the general fs_write permission.
        let target = fs.resolve_internal_write(&relative)?;
        // On resume, an existing input file is the current workspace state:
        // a completed step may have legitimately updated it, so restoring
        // the original upload bytes would roll the checkpoint back (E06).
        // An untracked path (no successful step pinned it) must still hold
        // the admitted bytes, so tampering outside the journal is refused
        // instead of silently executing on forged input. Single-handle
        // semantics (E06): one `O_NOFOLLOW` open → `fstat` → read FROM THE
        // FD → hash THOSE bytes; never existence-check then re-open by
        // path. The replay verifier already hashed pinned projections; when
        // `preverified` names this path its digest is reused without a
        // second open (handoff documented on `PreverifiedWorkspace`).
        // An input path is either a regular file, absent, or corrupt:
        // a directory or symlink where upload bytes should be is refused
        // instead of being treated as present (E06).
        // Single open classifies absence vs presence without a second
        // syscall: `NotFound` reads as absent, symlink/non-regular reads
        // as corrupt, other IO errors propagate fail-closed (E06).
        enum InputPresence {
            Absent,
            Present(Vec<u8>),
        }
        fn read_input_once(
            target: &camino::Utf8Path,
            relative: &str,
            limit: Option<usize>,
            field: &str,
        ) -> Result<InputPresence, EngineError> {
            match files::read_nofollow_bounded(target, limit) {
                Ok(bytes) => Ok(InputPresence::Present(bytes)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    Ok(InputPresence::Absent)
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::InvalidInput | std::io::ErrorKind::PermissionDenied
                    ) || error.raw_os_error() == Some(libc::ELOOP) =>
                {
                    Err(EngineError::Failed(format!(
                        "cannot safely resume: file input `{field}` is not a regular file: {error} (path `{relative}`)"
                    )))
                }
                Err(error) => Err(EngineError::Failed(format!(
                    "cannot safely resume: file input `{field}` is unreadable: {error}"
                ))),
            }
        }
        if resume {
            // Handoff: a replay-verified digest avoids a second open+hash
            // of the same source (E06). The digest was hashed FROM THE FD
            // during verification; comparing it here uses THOSE bytes.
            if let Some(verified) = preverified.get(relative.as_str()) {
                if let Some(expected) = pinned.get(relative.as_str()) {
                    if verified != expected {
                        return Err(EngineError::Rewound(format!(
                            "cannot safely resume: file input `{}` does not match its latest pinned revision {expected} (got {verified})",
                            field.id
                        )));
                    }
                    materialized.insert(field.id.clone(), Value::String(relative));
                    continue;
                }
                if let Some(digests) = historical.get(relative.as_str()) {
                    if !digests.contains(verified) {
                        return Err(EngineError::Failed(format!(
                            "cannot safely resume: file input `{}` does not match any journaled revision",
                            field.id
                        )));
                    }
                    materialized.insert(field.id.clone(), Value::String(relative));
                    continue;
                }
                // Verified but unpinned (for example a workspace projection
                // verified as absent-absent): fall through to the
                // single-handle read for untracked comparison below.
                // A verified digest for an untracked path still proves
                // nothing about admission bytes, so it must not short-circuit.
            }
            match read_input_once(
                &target,
                &relative,
                contract.manifest.runtime.file_input_limit_bytes,
                &field.id,
            )? {
                InputPresence::Absent => {
                    // A journaled path that disappeared cannot be
                    // re-materialized from the admitted bytes: that would
                    // roll the checkpoint back instead of failing closed
                    // (E06). Both latest pins and historical pins
                    // (including failed-step-only updates) count as
                    // journaled.
                    if pinned.contains_key(relative.as_str())
                        || historical.contains_key(relative.as_str())
                    {
                        return Err(EngineError::Failed(format!(
                            "cannot safely resume: pinned file input `{}` is missing from the workspace",
                            field.id
                        )));
                    }
                    // Absent and unpinned: fall through to fresh placement
                    // below.
                }
                InputPresence::Present(actual) => {
                    // Journal ownership is key presence plus bytes comparison
                    // against the pinned digest (E06): a latest-owned path must
                    // hash to its latest pin, while a historical-only path
                    // (for example a failed-step-only update) must hash to
                    // one of its historical digests. Key presence alone would
                    // accept tampered bytes that happen to share a journaled
                    // path; bytes comparison fails closed instead. The hash
                    // below is over THOSE bytes just read, never a re-open.
                    use sha2::{Digest as _, Sha256};
                    if let Some(expected) = pinned.get(relative.as_str()) {
                        let actual_digest = hex::encode(Sha256::digest(&actual));
                        if &actual_digest != expected {
                            return Err(EngineError::Rewound(format!(
                                "cannot safely resume: file input `{}` does not match its latest pinned revision {expected} (got {actual_digest})",
                                field.id
                            )));
                        }
                    } else if let Some(digests) = historical.get(relative.as_str()) {
                        let actual_digest = hex::encode(Sha256::digest(&actual));
                        if !digests.contains(&actual_digest) {
                            return Err(EngineError::Failed(format!(
                                "cannot safely resume: file input `{}` does not match any journaled revision",
                                field.id
                            )));
                        }
                    } else {
                        let expected = file
                            .decode_optional_limit(contract.manifest.runtime.file_input_limit_bytes)
                            .map_err(|error| {
                                EngineError::Failed(format!(
                                    "invalid file input `{}`: {error}",
                                    field.id
                                ))
                            })?;
                        if actual != expected {
                            return Err(EngineError::Failed(format!(
                                "cannot safely resume: file input `{}` was modified without a journaled pin",
                                field.id
                            )));
                        }
                    }
                    materialized.insert(field.id.clone(), Value::String(relative));
                    continue;
                }
            }
        }
        // Absent-and-unpinned falls through to fresh placement below; the
        // journaled-missing case already returned inside the `Absent` arm
        // above, so no second pinned check is needed here (E06).
        let bytes = file
            .decode_optional_limit(contract.manifest.runtime.file_input_limit_bytes)
            .map_err(|error| {
                EngineError::Failed(format!("invalid file input `{}`: {error}", field.id))
            })?;
        fs.write_file_atomic(&target, &bytes).await?;
        materialized.insert(field.id.clone(), Value::String(relative));
    }
    Ok(materialized)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_codes_distinguish_cancel_timeout_elapsed_and_execution() {
        // E11: run cancel, node timeout, elapsed exceedance, and ordinary
        // failures must never collapse into one code.
        assert_eq!(
            failure_detail_for_error(&EngineError::Canceled).code,
            model::FailureCode::Canceled
        );
        assert_eq!(
            failure_detail_for_error(&EngineError::Step(crate::StepError::Cancelled)).code,
            model::FailureCode::Canceled
        );
        assert_eq!(
            failure_detail_for_error(&EngineError::Step(crate::StepError::TimedOut {
                node: "n".into(),
                timeout_secs: 1,
            }))
            .code,
            model::FailureCode::TimedOut
        );
        assert_eq!(
            failure_detail_for_error(&EngineError::Step(crate::StepError::ElapsedExceeded {
                node: "n".into(),
                limit_secs: 1,
                used: std::time::Duration::from_secs(1),
            }))
            .code,
            model::FailureCode::ElapsedExceeded
        );
        assert_eq!(
            failure_detail_for_error(&EngineError::Step(crate::StepError::failed("n", "boom")))
                .code,
            model::FailureCode::ExecutionFailed
        );
        assert_eq!(
            failure_detail_for_error(&EngineError::Step(crate::StepError::BudgetExceeded {
                resource: "tokens",
                used: 10,
                limit: 5,
            }))
            .code,
            model::FailureCode::BudgetExceeded
        );
        // A guard refusal carries its own durable code with the refusal
        // message preserved alongside it.
        assert_eq!(
            failure_detail_for_error(&EngineError::Step(crate::StepError::Refused {
                node: "n".into(),
                message: "indeterminate outcome without opt-in".into(),
            }))
            .code,
            model::FailureCode::Refused
        );
        assert_eq!(
            failure_detail_for_error(&EngineError::Step(
                crate::StepError::McpAuthorizationRequired {
                    node: "n".into(),
                    server: "oauth".into(),
                },
            ))
            .code,
            model::FailureCode::McpAuthorizationRequired
        );
    }

    #[test]
    fn diagnostic_causes_derive_from_variants_not_display_text() {
        use api::RunDiagnosticCause::*;
        // Every completion variant maps to a cause; suspensions have none.
        let completions = [
            (
                EngineError::Contract(contract::ContractError::Invalid("boom".into())),
                EngineContract,
            ),
            (
                EngineError::Step(crate::StepError::failed("n", "boom")),
                EngineStep,
            ),
            (
                EngineError::Gateway(crate::GatewayError::FsReadDenied),
                EngineGateway,
            ),
            (
                EngineError::Io(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "denied",
                )),
                EngineIo,
            ),
            (
                EngineError::Journal(crate::JournalError::InvalidPayload),
                EngineJournal,
            ),
            (
                EngineError::Expr {
                    node: "n".into(),
                    message: "boom".into(),
                },
                EngineExpression,
            ),
            (EngineError::Failed("boom".into()), EngineFailed),
            (
                EngineError::Settled(model::FailureDetail::new(
                    model::FailureCode::ExecutionFailed,
                    "boom",
                )),
                EngineSettled,
            ),
            (EngineError::Rewound("rewound".into()), EngineRewound),
            (EngineError::Canceled, EngineCanceled),
        ];
        let mut seen = std::collections::BTreeSet::new();
        for (error, expected) in &completions {
            assert_eq!(
                diagnostic_cause_for_error(error),
                Some(*expected),
                "variant must map to its own static cause: {error:?}"
            );
            assert!(
                seen.insert(*expected),
                "completion variants must stay pairwise distinct"
            );
        }
        // Display text never influences the cause: the same variant carrying
        // a raw path, URL, and secret maps identically, and the served
        // cause serializes to its static name only.
        let secret = "/tmp/diag-secret-token-9f3c https://example.test/leak?token=abc";
        let first = EngineError::Expr {
            node: "n".into(),
            message: secret.into(),
        };
        let second = EngineError::Expr {
            node: "other".into(),
            message: "plain".into(),
        };
        assert_eq!(
            diagnostic_cause_for_error(&first),
            diagnostic_cause_for_error(&second)
        );
        let rendered = serde_json::to_string(&diagnostic_cause_for_error(&first).unwrap())
            .expect("cause must serialize");
        assert_eq!(rendered, "\"engine_expression\"");
        assert!(!rendered.contains("diag-secret-token-9f3c"));
        // A resumable agent error unwraps to its inner variant, like the
        // durable failure projection does.
        let wrapped = EngineError::ResumableAgent(Box::new(EngineError::Step(
            crate::StepError::failed("n", secret),
        )));
        assert_eq!(diagnostic_cause_for_error(&wrapped), Some(EngineStep));
        // Suspensions are not completions and carry no cause.
        assert_eq!(diagnostic_cause_for_error(&EngineError::Yielded), None);
    }

    #[test]
    fn rewound_stays_distinct_from_generic_execution_failure() {
        // E06: a rewound workspace (older revision restored) must not
        // collapse into generic `Failed`. The error variant is distinct and
        // the `Progress` kind preserves it even though the FOREIGN
        // `FailureCode` stays `ExecutionFailed` (no dedicated code there).
        let rewound = EngineError::Rewound("workspace was rewound".into());
        let failed = EngineError::Failed("boom".into());
        assert!(matches!(rewound, EngineError::Rewound(_)));
        assert_eq!(
            failure_kind_for_error(&rewound),
            RunFailureKind::Rewound,
            "rewound must map to its own kind"
        );
        assert_eq!(
            failure_kind_for_error(&failed),
            RunFailureKind::Execution,
            "generic failure must stay execution"
        );
        assert_eq!(
            failure_kind_for_error(&EngineError::Canceled),
            RunFailureKind::Canceled
        );
        assert_ne!(
            failure_kind_for_error(&rewound),
            failure_kind_for_error(&failed),
            "rewound and generic failure must be observably distinct"
        );
    }
}
