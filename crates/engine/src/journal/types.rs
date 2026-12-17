use api::RunEvent;
use camino::{Utf8Path, Utf8PathBuf};
use contract::RuntimeLimits;
use policy::{
    AuditLimits, AuditPolicy, DEFAULT_JOURNAL_SCAN_WINDOW_BYTES, DEFAULT_MAX_JOURNAL_EVENT_BYTES,
    DEFAULT_MAX_JOURNAL_EVENT_COUNT, DEFAULT_MAX_JOURNAL_TOTAL_BYTES, DEFAULT_MAX_STATE_BYTES,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs::File;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

use crate::llm_gateway::LlmReservations;

/// Admission evidence written atomically beside the durable journal.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JournalIdentity {
    pub generator_path: String,
    pub package_sha256: Option<String>,
    pub contract_sha256: String,
    pub read_bounds: RunReadBounds,
}

/// Effective limits captured before the first admission append.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunReadBounds {
    pub journal: JournalLimits,
    pub output: crate::OutputLimits,
    #[serde(with = "positive_limit")]
    pub audit_total_bytes: Option<usize>,
    #[serde(with = "positive_limit")]
    audit_event_bytes: Option<usize>,
    #[serde(with = "positive_limit")]
    audit_event_count: Option<usize>,
}

// JournalLimits also serves low-level operations with optional caps. Run
// records, in contrast, must never contain an unresolved journal limit.
mod positive_limit {
    use serde::{Deserialize, Serialize};
    use std::num::NonZeroUsize;

    pub fn serialize<S: serde::Serializer>(value: &Option<usize>, s: S) -> Result<S::Ok, S::Error> {
        value
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| serde::ser::Error::custom("missing or zero journal limit"))?
            .serialize(s)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<usize>, D::Error> {
        NonZeroUsize::deserialize(d).map(|n| Some(n.get()))
    }
}

impl RunReadBounds {
    pub fn from_manifest_with_operational_limits(
        manifest: &contract::Manifest,
        limits: &policy::OperationalLimits,
    ) -> std::io::Result<Self> {
        let audit = AuditLimits::from_config(&manifest.audit);
        Ok(Self {
            journal: JournalLimits::from(&manifest.runtime),
            output: crate::OutputLimits::from_runtime_with_limits(&manifest.runtime, limits)?,
            audit_total_bytes: audit.max_total_bytes,
            audit_event_bytes: audit.max_event_bytes,
            audit_event_count: audit.max_event_count,
        })
    }

    /// Default-policy convenience for tests. Production callers pass the
    /// active contract's operational limits.
    #[cfg(any(test, feature = "test-support"))]
    pub fn from_manifest(manifest: &contract::Manifest) -> std::io::Result<Self> {
        Self::from_manifest_with_operational_limits(manifest, &policy::OperationalLimits::default())
    }

    pub fn audit(&self) -> JournalLimits {
        JournalLimits {
            max_event_bytes: self.audit_event_bytes,
            max_total_bytes: self.audit_total_bytes,
            max_event_count: self.audit_event_count,
            max_state_bytes: None,
            scan_window_bytes: None,
        }
    }

    pub(crate) fn audit_limits(&self) -> AuditLimits {
        AuditLimits {
            max_event_bytes: self.audit_event_bytes,
            max_total_bytes: self.audit_total_bytes,
            max_event_count: self.audit_event_count,
        }
    }

    pub(crate) fn set_audit_limits(&mut self, limits: AuditLimits) -> Result<(), JournalError> {
        self.audit_total_bytes =
            Some(limits.max_total_bytes.ok_or(JournalError::InvalidLimit {
                resource: "audit total bytes",
            })?);
        self.audit_event_bytes =
            Some(limits.max_event_bytes.ok_or(JournalError::InvalidLimit {
                resource: "audit event bytes",
            })?);
        self.audit_event_count =
            Some(limits.max_event_count.ok_or(JournalError::InvalidLimit {
                resource: "audit event count",
            })?);
        Ok(())
    }
}

// Low-level writers without a contract use shipped defaults; run paths pass
// captured bounds derived from the active contract's operational limits.
impl From<JournalLimits> for RunReadBounds {
    fn from(journal: JournalLimits) -> Self {
        Self {
            journal,
            output: crate::OutputLimits::from_runtime_with_limits(
                &RuntimeLimits::default(),
                &policy::OperationalLimits::default(),
            )
            .expect("validated default limits"),
            audit_total_bytes: Some(policy::DEFAULT_MAX_AUDIT_TOTAL_BYTES),
            audit_event_bytes: Some(DEFAULT_MAX_JOURNAL_EVENT_BYTES),
            audit_event_count: Some(DEFAULT_MAX_JOURNAL_EVENT_COUNT),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JournalLimits {
    #[serde(with = "positive_limit")]
    pub max_event_bytes: Option<usize>,
    #[serde(with = "positive_limit")]
    pub max_total_bytes: Option<usize>,
    #[serde(with = "positive_limit")]
    pub max_event_count: Option<usize>,
    #[serde(with = "positive_limit")]
    pub max_state_bytes: Option<usize>,
    #[serde(with = "positive_limit")]
    pub scan_window_bytes: Option<usize>,
}

impl Default for JournalLimits {
    fn default() -> Self {
        Self {
            max_event_bytes: Some(DEFAULT_MAX_JOURNAL_EVENT_BYTES),
            max_total_bytes: Some(DEFAULT_MAX_JOURNAL_TOTAL_BYTES),
            max_event_count: Some(DEFAULT_MAX_JOURNAL_EVENT_COUNT),
            max_state_bytes: Some(DEFAULT_MAX_STATE_BYTES),
            scan_window_bytes: Some(DEFAULT_JOURNAL_SCAN_WINDOW_BYTES),
        }
    }
}

impl From<&RuntimeLimits> for JournalLimits {
    fn from(runtime: &RuntimeLimits) -> Self {
        Self {
            max_event_bytes: runtime
                .journal_event_limit_bytes
                .or(Some(DEFAULT_MAX_JOURNAL_EVENT_BYTES)),
            max_total_bytes: runtime
                .journal_total_limit_bytes
                .or(Some(DEFAULT_MAX_JOURNAL_TOTAL_BYTES)),
            max_event_count: runtime
                .journal_event_count_limit
                .or(Some(DEFAULT_MAX_JOURNAL_EVENT_COUNT)),
            max_state_bytes: runtime.state_limit_bytes.or(Some(DEFAULT_MAX_STATE_BYTES)),
            scan_window_bytes: runtime
                .journal_scan_window_bytes
                .or(Some(DEFAULT_JOURNAL_SCAN_WINDOW_BYTES)),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JournalStats {
    pub bytes: usize,
    pub events: usize,
}

#[derive(Debug)]
pub struct JournalScan {
    pub events: Vec<Value>,
    pub stats: JournalStats,
}

#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("invalid journal JSON at line {line}: {source}")]
    InvalidLine {
        line: usize,
        source: serde_json::Error,
    },
    #[error("journal event payload must serialize to an object")]
    InvalidPayload,
    #[error("invalid run event: {0}")]
    InvalidEvent(String),
    /// A check-and-append precondition observed a conflicting durable state
    /// (for example a racing peer already accepted a different answer). The
    /// caller maps this to Conflict; it is never a corruption signal.
    #[error("journal precondition failed: {0}")]
    PreconditionFailed(String),
    #[error("invalid form answer: {0}")]
    InvalidAnswer(String),
    #[error("journal {resource} exceeds {limit} bytes (attempted {actual})")]
    LimitExceeded {
        resource: &'static str,
        actual: usize,
        limit: usize,
    },
    #[error("journal event count exceeds {limit} (attempted {actual})")]
    EventCountExceeded { actual: usize, limit: usize },
    #[error("invalid journal limit: {resource} must be greater than zero")]
    InvalidLimit { resource: &'static str },
}

/// Writer context survives conversion through io::Error. Display remains
/// transparent; redact the path before logging and log the source only
/// through [`JournalIo::safe_cause`], never its raw display.
#[derive(Debug, thiserror::Error)]
#[error("{source}")]
pub struct JournalIo {
    pub operation: &'static str,
    pub path: Utf8PathBuf,
    pub source: std::io::Error,
}

pub(crate) trait WriterResult<T> {
    fn at(self, operation: &'static str, path: &Utf8Path) -> Result<T, JournalError>;
}

impl<T, E: Into<JournalError>> WriterResult<T> for Result<T, E> {
    fn at(self, operation: &'static str, path: &Utf8Path) -> Result<T, JournalError> {
        self.map_err(|error| match error.into() {
            JournalError::Io(source) if JournalIo::context(&source).is_none() => {
                JournalError::Io(std::io::Error::new(
                    source.kind(),
                    JournalIo {
                        operation,
                        path: path.to_owned(),
                        source,
                    },
                ))
            }
            other => other,
        })
    }
}

impl JournalIo {
    pub fn context(error: &std::io::Error) -> Option<&Self> {
        error.get_ref()?.downcast_ref()
    }

    pub fn os_code(error: &std::io::Error) -> Option<i32> {
        Self::context(error)
            .map_or(error, |io| &io.source)
            .raw_os_error()
    }

    /// Safe log cause for a wrapped I/O failure. Only a direct OS error has
    /// a fixed strerror display safe to log; custom sources may embed paths
    /// or secrets, so a known path-bearing payload maps to a static
    /// category and any other custom source maps to its typed failure kind.
    pub fn safe_cause(&self) -> String {
        if self.source.raw_os_error().is_some() {
            self.source.to_string()
        } else if self.source.get_ref().is_some_and(|source| {
            source
                .downcast_ref::<super::metrics_index::NonPlainDirectory>()
                .is_some()
        }) {
            "not_plain_directory".to_owned()
        } else {
            crate::engine::io_failure_kind(self.source.kind()).to_owned()
        }
    }
}

impl JournalError {
    /// Typed local diagnostic category; never includes payload or error text.
    pub(crate) fn failure_kind(&self) -> &'static str {
        match self {
            Self::Io(error) => crate::engine::io_failure_kind(error.kind()),
            Self::Json(_) => "serialization",
            Self::InvalidLine { .. } => "invalid",
            Self::InvalidPayload => "invalid",
            Self::InvalidEvent(_) => "invalid",
            Self::PreconditionFailed(_) => "precondition_failed",
            Self::InvalidAnswer(_) => "invalid",
            Self::LimitExceeded { .. } => "limit_exceeded",
            Self::EventCountExceeded { .. } => "event_count_exceeded",
            Self::InvalidLimit { .. } => "invalid_limit",
        }
    }

    /// Numeric OS code only; never formats the error display.
    pub(crate) fn os_code(&self) -> Option<i32> {
        match self {
            Self::Io(error) => JournalIo::os_code(error),
            _ => None,
        }
    }
}

pub struct JournalWriter {
    pub(crate) trace_journal: Arc<Mutex<super::traces::TraceJournal>>,
    pub(crate) read_recorder: Option<contract::ReadRecorder>,
    pub(crate) run_id: String,
    pub(crate) journal_path: Utf8PathBuf,
    pub(crate) file: Arc<Mutex<File>>,
    pub(crate) state: Arc<Mutex<crate::RunState>>,
    /// Per-journal LLM reservation accounting, shared by writers cloned for
    /// parallel tasks and every gateway over them.
    pub(crate) llm_reservations: Arc<Mutex<LlmReservations>>,
    pub(crate) state_path: Utf8PathBuf,
    pub(crate) mirror_stdout: bool,
    pub(crate) event_sender: Option<broadcast::Sender<RunEvent>>,
    pub(crate) bounds: RunReadBounds,
    pub(crate) stats: Arc<Mutex<JournalStats>>,
    /// Post-repair journal byte length after this writer's last successful
    /// append, unset until the first one. Resync fails closed when the
    /// repaired file is shorter: durable history shrank outside the
    /// journal lock (B09).
    pub(crate) floor_len: Arc<Mutex<Option<u64>>>,
    /// Sibling observation stream (`audit.jsonl`). Opened lazily on the
    /// first persisted observation record so a policy that persists none
    /// never creates the file.
    pub(crate) audit_path: Utf8PathBuf,
    pub(crate) audit_file: Arc<Mutex<Option<File>>>,
    pub(crate) audit_policy: AuditPolicy,
    pub(crate) audit_limits: AuditLimits,
    pub(crate) audit_stats: Arc<Mutex<Option<JournalStats>>>,
    /// Set once audit persistence degrades (limit breach or write failure)
    /// so the durable `audit_degraded` record is emitted exactly once and
    /// later observation records skip persistence instead of failing runs.
    pub(crate) audit_degraded: Arc<Mutex<bool>>,
}

#[derive(Debug, Default, Clone, Serialize)]
pub(crate) struct JournalMetrics {
    pub(crate) steps_total: u64,
    pub(crate) steps_succeeded: u64,
    pub(crate) steps_failed: u64,
    pub(crate) steps_skipped: u64,
    pub(crate) repair_attempts: u64,
    pub(crate) regenerate_attempts: u64,
    pub(crate) llm_calls: u64,
    pub(crate) tokens_input: u64,
    pub(crate) tokens_output: u64,
    pub(crate) tokens_cached_input: u64,
    pub(crate) tokens_cache_creation_input: u64,
    pub(crate) steps_executed: u64,
    pub(crate) budget_charged: u64,
    pub(crate) tokens_total: u64,
    pub(crate) cost_microusd: u64,
    pub(crate) duration_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wrapped(operation: &'static str, source: std::io::Error) -> JournalError {
        JournalError::Io(std::io::Error::new(
            source.kind(),
            JournalIo {
                operation,
                path: Utf8PathBuf::from("audit.jsonl"),
                source,
            },
        ))
    }

    fn safe_cause_of(error: &JournalError) -> String {
        match error {
            JournalError::Io(outer) => JournalIo::context(outer)
                .expect("fixture must carry JournalIo context")
                .safe_cause(),
            other => panic!("fixture must be an I/O error: {other:?}"),
        }
    }

    #[test]
    fn safe_cause_never_logs_custom_source_text() {
        let sentinel = format!("CRED_SENTINEL_{}", uuid::Uuid::now_v7().simple());
        let path = format!("/secret/store/{sentinel}/audit.jsonl");
        let source = std::io::Error::other(format!("store blew up at {path} token={sentinel}"));
        // Prove the fixture really carries the secret in its display.
        assert!(source.to_string().contains(&sentinel));
        let cause = safe_cause_of(&wrapped("append_audit", source));
        assert_eq!(
            cause,
            crate::engine::io_failure_kind(std::io::ErrorKind::Other)
        );
        assert!(
            !cause.contains(&sentinel),
            "credential text must never reach the log: {cause}"
        );
        assert!(
            !cause.contains(&path),
            "path text must never reach the log: {cause}"
        );
    }

    #[test]
    fn safe_cause_maps_non_plain_directory_to_a_static_category() {
        let dir =
            std::env::temp_dir().join(format!("qcg-safe-cause-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(&dir).expect("test dir should be created");
        let blocker =
            Utf8PathBuf::from_path_buf(dir.join("block")).expect("temp path must be UTF-8");
        std::fs::write(&blocker, b"block").expect("blocker file should be written");
        let source = crate::journal::metrics_index::require_directory(&blocker)
            .expect_err("a file must fail the directory check");
        // Prove the fixture really carries the store path in its display.
        assert!(source.to_string().contains(blocker.as_str()));
        let cause = safe_cause_of(&wrapped("check_metrics_directory", source));
        assert_eq!(cause, "not_plain_directory");
        assert!(
            !cause.contains(blocker.as_str()),
            "store path must never reach the log: {cause}"
        );
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    #[test]
    fn safe_cause_keeps_direct_os_errors_human_readable() {
        let cause = safe_cause_of(&wrapped(
            "probe_os_cause",
            std::io::Error::from_raw_os_error(13),
        ));
        assert!(
            cause.contains("Permission denied") || cause.contains("os error 13"),
            "direct OS error cause must stay human-readable: {cause}"
        );
    }
}
