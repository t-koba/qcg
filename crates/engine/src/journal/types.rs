use api::RunEvent;
use camino::{Utf8Path, Utf8PathBuf};
use contract::RuntimeLimits;
use policy::{
    AuditLimits, AuditPolicy, DEFAULT_JOURNAL_SCAN_WINDOW_BYTES, DEFAULT_MAX_JOURNAL_EVENT_BYTES,
    DEFAULT_MAX_JOURNAL_EVENT_COUNT, DEFAULT_MAX_JOURNAL_TOTAL_BYTES, DEFAULT_MAX_STATE_BYTES,
};
use serde::Serialize;
use serde_json::Value;
use std::fs::File;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JournalLimits {
    pub max_event_bytes: Option<usize>,
    pub max_total_bytes: Option<usize>,
    pub max_event_count: Option<usize>,
    pub max_state_bytes: Option<usize>,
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
/// transparent; redact the path before logging and never log source text.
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
    pub(crate) state_path: Utf8PathBuf,
    pub(crate) mirror_stdout: bool,
    pub(crate) event_sender: Option<broadcast::Sender<RunEvent>>,
    pub(crate) limits: JournalLimits,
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
