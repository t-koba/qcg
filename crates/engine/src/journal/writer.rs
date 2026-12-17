use api::RunEvent;
use camino::{Utf8Path, Utf8PathBuf};
use chrono::Utc;
use serde::Serialize;
use serde_json::{Value, json};
use std::fs::{File, OpenOptions};
use std::sync::{Arc, Mutex, PoisonError};
use tokio::sync::broadcast;

use crate::llm_gateway::LlmReservations;
use crate::mcp_url_pending::{self, PrivateMcpInteraction};

use super::metrics_index::{self, WriteGuard};
use super::read::{journal_metrics, open_optional, read_journal_values};
use super::serialize::{append_serialized_json_line, serialize_bounded};
use super::types::{
    JournalError, JournalIo, JournalLimits, JournalScan, JournalStats, JournalWriter,
    RunReadBounds, WriterResult,
};

/// Both durable append paths hold the journal lock and have refreshed the
/// durable byte count. A later admission must not replace the first identity.
fn record_initial_identity(
    path: &Utf8Path,
    stats: &JournalStats,
    kind: &str,
    event: &Value,
    bounds: RunReadBounds,
) -> Result<(), JournalError> {
    if stats.bytes != 0 || !matches!(kind, "run_queued" | "run_started") {
        return Ok(());
    }
    let identity = super::JournalIdentity {
        generator_path: serde::Deserialize::deserialize(&event["generator_path"])?,
        package_sha256: serde::Deserialize::deserialize(&event["package_sha256"])?,
        contract_sha256: serde::Deserialize::deserialize(&event["contract_sha256"])?,
        read_bounds: bounds,
    };
    let bytes = serialize_bounded(
        &identity,
        Some(super::JOURNAL_IDENTITY_MAX_BYTES),
        "journal identity",
    )?;
    let record = path.with_file_name(super::JOURNAL_IDENTITY_FILE);
    files::write_sidecar_atomic(&record, &bytes).at("write_journal_identity", &record)
}

/// Adopts a matching ordinary cache. Reset children refold from durable events
/// because their scheduler gates are intentionally not serialized in state.json.
fn resync_durable_state(
    journal_path: &Utf8Path,
    state_path: &Utf8Path,
    limits: JournalLimits,
    durable_seq: u64,
) -> Result<(crate::RunState, JournalStats), JournalError> {
    let cache = match read_state_file(state_path, limits.max_state_bytes) {
        Ok(bytes) => {
            ensure_supported_state_schema(&bytes)?;
            serde_json::from_slice::<crate::RunState>(&bytes).ok()
        }
        Err(error @ JournalError::LimitExceeded { .. }) => return Err(error),
        Err(_) => None,
    };
    let JournalScan { events, stats } =
        read_journal_values(journal_path, limits).at("read_journal", journal_path)?;
    let reset_admission = events.iter().any(|event| {
        event["t"] == super::traces::overlay::KIND
            || (event["t"] == "run_forked"
                && (event.get("reset_overlay_sha256").is_some()
                    || event
                        .get("binding")
                        .and_then(|binding| binding.as_object())
                        .is_some_and(|binding| binding.contains_key("reset_candidate_sha256"))))
    });
    let mut state = match cache {
        Some(state)
            if !reset_admission
                && state.schema_version == crate::RUN_STATE_SCHEMA_VERSION
                && state.last_seq == durable_seq =>
        {
            state
        }
        _ => crate::RunState::fold_values(&events)?,
    };
    super::traces::TraceJournal::restore(&mut state, &events, journal_path, limits);
    Ok((state, stats))
}

/// Rejects newer schemas, including integers serde_json represents as f64.
fn ensure_supported_state_schema(bytes: &[u8]) -> Result<(), JournalError> {
    let Some(version) = serde_json::from_slice::<Value>(bytes)
        .ok()
        .and_then(|state| state.get("schema_version")?.as_number().cloned())
    else {
        return Ok(());
    };
    if version.as_u64().map_or_else(
        || {
            version
                .as_f64()
                .is_some_and(|version| version >= u64::MAX as f64)
        },
        |version| version > u64::from(crate::RUN_STATE_SCHEMA_VERSION),
    ) {
        return Err(JournalError::InvalidEvent(format!(
            "unsupported state schema_version {version}; this runtime implements {}",
            crate::RUN_STATE_SCHEMA_VERSION
        )));
    }
    Ok(())
}

/// Sibling lock file serializing all journal writers for one run across
/// processes and threads. Every journal append holds this lock from the
/// latest-state read through seq assignment, file append, and state.json
/// update so concurrent writers cannot assign duplicate seq values.
pub fn journal_lock_path(journal_path: &Utf8Path) -> Utf8PathBuf {
    journal_path.with_file_name(".journal.lock")
}

/// Marker written when a run reaches a terminal event through a graceful
/// writer path. A truncated tail found WITH this marker present means
/// durable history was damaged after a clean shutdown (tamper) and refuses
/// repair; WITHOUT the marker the truncation is a crash remnant and
/// repairs as before (Sensitive-8). The marker is removed on the next
/// successful non-terminal append, so a continued run never carries a stale
/// shutdown claim.
pub fn clean_shutdown_marker_path(journal_path: &Utf8Path) -> Utf8PathBuf {
    journal_path.with_file_name(".clean_shutdown")
}

/// Magic marker content: any regular file is not enough, since an
/// attacker (or stray tool) with directory write access could plant one.
/// Content is checked on read; absence still reads as no marker (Q2).
const CLEAN_SHUTDOWN_MAGIC: &[u8] = b"clean-shutdown-v1\n";

pub(crate) fn write_clean_shutdown_marker(journal_path: &Utf8Path) -> Result<(), JournalError> {
    let marker = clean_shutdown_marker_path(journal_path);
    std::fs::write(&marker, CLEAN_SHUTDOWN_MAGIC).at("write_shutdown_marker", &marker)
}

/// Reads only enough bytes to recognize the terminal marker. Missing or
/// different content is not a shutdown claim; I/O and a symlink fail closed
/// for callers that use the marker as evidence.
pub(crate) fn clean_shutdown_marker_is_valid(
    journal_path: &Utf8Path,
) -> Result<bool, JournalError> {
    let marker = clean_shutdown_marker_path(journal_path);
    read_shutdown_marker(&marker).at("read_shutdown_marker", &marker)
}

fn read_shutdown_marker(marker: &Utf8Path) -> Result<bool, JournalError> {
    let metadata = match std::fs::symlink_metadata(marker) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(JournalError::Io(error)),
    };
    if metadata.file_type().is_symlink() {
        return Err(JournalError::InvalidEvent(
            "clean-shutdown marker is a symbolic link; refusing repair as possible tampering"
                .into(),
        ));
    }
    if !metadata.is_file() {
        return Err(JournalError::InvalidEvent(
            "clean-shutdown marker is not a regular file; refusing to trust it".into(),
        ));
    }
    if metadata.len() != CLEAN_SHUTDOWN_MAGIC.len() as u64 {
        return Ok(false);
    }
    let mut file = File::open(marker)?;
    let opened = file.metadata()?;
    if !opened.is_file() || opened.len() != CLEAN_SHUTDOWN_MAGIC.len() as u64 {
        return Ok(false);
    }
    let mut bytes = [0_u8; CLEAN_SHUTDOWN_MAGIC.len()];
    use std::io::Read as _;
    file.read_exact(&mut bytes)?;
    let mut extra = [0_u8; 1];
    if file.read(&mut extra)? != 0 {
        return Ok(false);
    }
    Ok(bytes == CLEAN_SHUTDOWN_MAGIC)
}

fn clear_clean_shutdown_marker(journal_path: &Utf8Path) -> Result<(), JournalError> {
    let marker = clean_shutdown_marker_path(journal_path);
    match std::fs::remove_file(&marker) {
        Ok(()) => Ok(()),
        // Absence is the common case (runs that never terminated cleanly);
        // any other removal failure propagates so a stale marker can never
        // silently survive into a continued run.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).at("remove_shutdown_marker", &marker),
    }
}

/// Syncs the journal parent directory so the directory entry is durable
/// alongside the file bytes (Q2): same bar as `state.json` mapping persist
/// (file plus parent directory sync). Unix opens the directory and syncs;
/// non-Unix has no directory handle and relies on the file sync (best
/// effort, documented).
pub(crate) fn sync_parent_dir(journal_path: &Utf8Path) -> Result<(), JournalError> {
    // The path feeds only the Unix directory sync below.
    #[cfg(not(unix))]
    let _ = journal_path;
    #[cfg(unix)]
    {
        let Some(parent) = journal_path.parent() else {
            return Ok(());
        };
        std::fs::File::open(parent)
            .and_then(|dir| dir.sync_all())
            .at("sync_journal_directory", parent)?;
    }
    Ok(())
}

/// Events that commit admission, external effects, scheduling checkpoints, or
/// terminal state must reach the journal before the atomic state projection.
fn event_requires_journal_sync(kind: &str) -> bool {
    api::is_terminal_event_kind(kind)
        || matches!(
            kind,
            "run_queued"
                | "llm_cost_unresolved"
                | "operation_started"
                | "effect_intent"
                | "operation_finished"
                | "run_yielded"
                | "elapsed_accounted"
        )
}

#[cfg(test)]
std::thread_local! {
    static FAIL_NEXT_JOURNAL_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn fail_next_journal_sync_for_test() {
    FAIL_NEXT_JOURNAL_SYNC.with(|fail| fail.set(true));
}

fn sync_journal(file: &File, journal_path: &Utf8Path) -> Result<(), JournalError> {
    #[cfg(test)]
    if FAIL_NEXT_JOURNAL_SYNC.with(|fail| fail.replace(false)) {
        return Err(std::io::Error::other("injected journal sync failure"))
            .at("sync_journal", journal_path);
    }
    file.sync_data().at("sync_journal", journal_path)?;
    sync_parent_dir(journal_path)
}

pub(crate) fn acquire_journal_lock(journal_path: &Utf8Path) -> Result<File, JournalError> {
    let path = journal_lock_path(journal_path);
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .at("open_journal_lock", &path)?;
    file.lock().at("lock_journal", &path)?;
    Ok(file)
}

/// Acquires an exclusive boundary lock through the read-only lock-file handle.
pub fn acquire_journal_read_lock(journal_path: &Utf8Path) -> std::io::Result<File> {
    let file = File::open(journal_lock_path(journal_path))?;
    file.lock().map(|()| file)
}

/// Latest durable seq without folding the whole journal: scan the tail
/// backwards for the last newline-terminated JSON line carrying `seq`.
/// Bounded to the final 64 KiB plus one over-long line so a huge journal
/// never forces a full read before the configured limits are checked.
/// `limits` bounds every fallback read: a fixed default would fail closed
/// on journals that are legal under the caller's configured limits (B09).
pub fn read_last_seq_from_tail(
    journal_path: &Utf8Path,
    limits: JournalLimits,
) -> Result<u64, JournalError> {
    Ok(read_last_seq_from_file_tail(journal_path, limits)?
        .max(state_json_seq_floor(journal_path, limits.max_state_bytes)?))
}

/// Tail seq of one JSONL file without the state.json floor. Used for the
/// audit stream, whose seq space is independent of `state.last_seq`.
pub fn read_last_seq_from_file_tail(
    journal_path: &Utf8Path,
    limits: JournalLimits,
) -> Result<u64, JournalError> {
    read_tail(journal_path, limits).at("read_tail", journal_path)
}

fn read_tail(journal_path: &Utf8Path, limits: JournalLimits) -> Result<u64, JournalError> {
    let Some(mut file) = open_optional(journal_path)? else {
        return Ok(0);
    };
    let len = file.metadata()?.len();
    if len == 0 {
        return Ok(0);
    }
    let tail_window = limits
        .scan_window_bytes
        .map(|value| value as u64)
        .unwrap_or(64 * 1024)
        .max(4 * 1024);
    const MAX_LINE: u64 = 1024 * 1024;
    let window = len.min(tail_window + MAX_LINE);
    let start = len.saturating_sub(window);
    use std::io::{Read as _, Seek as _};
    file.seek(std::io::SeekFrom::Start(start))?;
    let mut bytes = Vec::with_capacity(window as usize);
    (&mut file).take(window).read_to_end(&mut bytes)?;
    // Skip a possibly partial first line when the window is truncated.
    let mut slice = bytes.as_slice();
    if start > 0 {
        match slice.iter().position(|byte| *byte == b'\n') {
            Some(pos) => slice = &slice[pos + 1..],
            // The whole window is one partial line: resolve it below.
            None => slice = &[][..],
        }
    }
    let mut last_seq = 0_u64;
    for line in slice.split(|byte| *byte == b'\n') {
        if line.is_empty() {
            continue;
        }
        // Ignore the torn tail: it has no trailing newline in the file.
        // The caller repairs it under the same lock before assigning seq.
        if let Ok(value) = serde_json::from_slice::<Value>(line)
            && let Some(seq) = value.get("seq").and_then(Value::as_u64)
        {
            last_seq = last_seq.max(seq);
        }
    }
    if start > 0 && last_seq == 0 {
        // The truncated window yielded no seq: either the final line
        // alone exceeds the window (B09) or the tail is corrupt. A stale
        // state.json must not stand in here: the persisted state may lag
        // a crashed peer's append, so resolve the final line with a
        // bounded backward scan, then with a full scan bounded by the
        // caller's limits when the bounded scan cannot resolve it. Limit
        // violations propagate: guessing a seq here would risk duplicates,
        // so resync fails closed instead.
        // Seq values grow with file order, so any complete line the
        // window scan above found would already be the global max; only
        // the found-nothing case needs this resolution.
        let huge = match read_huge_tail_seq(file, len, limits) {
            Ok(seq) => seq,
            Err(first) => {
                let scan = read_journal_values(journal_path, limits).map_err(|second| {
                    // Both resolution paths failed: report both so the
                    // bounded-scan detail is not lost behind the full-scan
                    // failure.
                    JournalError::InvalidEvent(format!(
                        "journal tail seq resolution failed (bounded scan: {first}; full scan: {second})"
                    ))
                })?;
                // Explicit, not defaulted (Q2): an empty journal resolves to
                // 0, but a non-empty journal with no seq is corruption and
                // fails closed instead of silently restarting at 0.
                if scan.events.is_empty() {
                    0
                } else {
                    scan.events
                        .iter()
                        .filter_map(|event| event.get("seq").and_then(Value::as_u64))
                        .max()
                        .ok_or_else(|| {
                            JournalError::InvalidEvent(
                                "journal tail holds events without seq; refusing to guess".into(),
                            )
                        })?
                }
            }
        };
        last_seq = huge;
    }
    Ok(last_seq)
}

/// Seq of a final line larger than the tail window, found by scanning
/// backwards in bounded chunks. The scan never reads more than one event:
/// `max_event_bytes` caps it when configured (append enforces the same
/// cap, so a longer line is corruption or a narrowed limit and fails
/// closed); without a configured cap the scan stops at the file start.
/// Returns an error when no complete line exists or the line carries no
/// seq; the caller falls back to a bounded full scan.
fn read_huge_tail_seq(
    mut file: File,
    len: u64,
    limits: JournalLimits,
) -> Result<u64, JournalError> {
    use std::io::{Read as _, Seek as _};
    const CHUNK: u64 = 64 * 1024;
    // No configured bound means the whole tail scans: the cap stays
    // `None` instead of a fake numeric ceiling.
    let cap = limits.max_event_bytes.map(|cap| cap as u64);
    // Locate the start of the last complete line by walking backwards;
    // then read that one line forward in a single bounded read.
    let mut cursor = len;
    let mut scanned = 0_u64;
    // End offset of the final complete line, fixed on the first
    // iteration: trailing newlines terminate lines instead of starting
    // an empty one. The caller repairs a torn (unterminated) tail before
    // resync, so anything else at the end is durable.
    let mut line_end: Option<u64> = None;
    loop {
        if cursor == 0 {
            // No newline in the whole file: it is a single line.
            return read_single_line_seq(&mut file, 0, line_end.unwrap_or(0), cap);
        }
        let take = cursor.min(CHUNK);
        file.seek(std::io::SeekFrom::Start(cursor - take))?;
        let mut chunk = vec![0_u8; take as usize];
        file.read_exact(&mut chunk)?;
        let mut effective = chunk.as_slice();
        if line_end.is_none() {
            let stripped = effective
                .iter()
                .rev()
                .take_while(|byte| **byte == b'\n')
                .count();
            line_end = Some(cursor - stripped as u64);
            effective = &effective[..effective.len() - stripped];
        }
        if let Some(pos) = effective.iter().rposition(|byte| *byte == b'\n') {
            // Scanning newest-first, the first newline found starts the
            // final complete line.
            let line_start = cursor - take + pos as u64 + 1;
            return read_single_line_seq(&mut file, line_start, line_end.unwrap_or(cursor), cap);
        }
        // No newline in this chunk: the line extends further back.
        // Fail as soon as the line provably exceeds the cap instead of
        // reading it to the file start. Counter overflow fails closed
        // instead of saturating past the cap check (E13).
        scanned = scanned.checked_add(take).ok_or_else(|| {
            JournalError::InvalidEvent("journal tail scan offset overflowed".into())
        })?;
        if cap.is_some_and(|cap| scanned > cap) {
            return Err(JournalError::InvalidEvent(
                "journal final line exceeds the event size limit".into(),
            ));
        }
        cursor -= take;
    }
}

/// Reads `[start, end)` as one journal line and returns its `seq`.
/// Length is enforced against `cap` before any allocation.
fn read_single_line_seq(
    file: &mut File,
    start: u64,
    end: u64,
    cap: Option<u64>,
) -> Result<u64, JournalError> {
    use std::io::{Read as _, Seek as _};
    // `end` always bounds `start` at every call site (file length or a
    // located line end); a violation fails closed instead of clamping to an
    // empty line (E13).
    let line_len = end.checked_sub(start).ok_or_else(|| {
        JournalError::InvalidEvent("journal tail offsets are inconsistent".into())
    })?;
    if line_len == 0 {
        return Err(JournalError::InvalidEvent(
            "journal tail holds no complete line".into(),
        ));
    }
    if cap.is_some_and(|cap| line_len > cap) {
        return Err(JournalError::InvalidEvent(
            "journal final line exceeds the event size limit".into(),
        ));
    }
    file.seek(std::io::SeekFrom::Start(start))?;
    let mut line = vec![0_u8; line_len as usize];
    file.read_exact(&mut line)?;
    let value: Value = serde_json::from_slice(&line)
        .map_err(|_| JournalError::InvalidEvent("journal final line is not JSON".into()))?;
    value
        .get("seq")
        .and_then(Value::as_u64)
        .ok_or_else(|| JournalError::InvalidEvent("journal final line carries no seq".into()))
}

/// state.json as a seq lower bound only, combined with the window scan
/// via max. The persisted state is written after its journal append, so it
/// is never newer than the journal: staleness only lowers it, which max
/// absorbs. Conversion failures propagate (Q2): an unreadable or corrupt
/// state file fails closed instead of silently equating with a zero bound.
/// Absence (no state file yet) is the only case that resolves to 0.
fn state_json_seq_floor(
    journal_path: &Utf8Path,
    max_state_bytes: Option<usize>,
) -> Result<u64, JournalError> {
    let state_path = journal_path.with_file_name("state.json");
    match read_state_file(&state_path, max_state_bytes).at("read_state", &state_path) {
        Ok(bytes) => {
            let value: Value = serde_json::from_slice(&bytes).map_err(|error| {
                JournalError::InvalidEvent(format!(
                    "state.json is corrupt and cannot bound the journal tail: {error}"
                ))
            })?;
            value
                .get("last_seq")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    JournalError::InvalidEvent(
                        "state.json has no usable last_seq; refusing to guess the tail seq".into(),
                    )
                })
        }
        Err(JournalError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error),
    }
}

/// Reads the state cache without allocating beyond its configured size limit.
/// `None` retains the caller's explicit unbounded policy; production runtime
/// limits resolve to the documented state-size default before reaching here.
fn read_state_file(
    path: &Utf8Path,
    max_state_bytes: Option<usize>,
) -> Result<Vec<u8>, JournalError> {
    use std::io::Read as _;

    let Some(limit) = max_state_bytes else {
        return std::fs::read(path).map_err(JournalError::Io);
    };
    let mut file = File::open(path)?;
    let Some(read_limit) = limit.checked_add(1) else {
        // `usize::MAX` is the maximum representable policy limit; the
        // detection byte cannot be represented. Preserve the previous
        // read-to-end behavior instead of rejecting even a missing cache.
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        return Ok(bytes);
    };
    let read_limit_u64 = u64::try_from(read_limit).map_err(|_| JournalError::LimitExceeded {
        resource: "state",
        actual: usize::MAX,
        limit,
    })?;
    let mut bytes = Vec::new();
    file.take(read_limit_u64).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(JournalError::LimitExceeded {
            resource: "state",
            actual: read_limit,
            limit,
        });
    }
    Ok(bytes)
}

// Only the locked, resynchronized budget can attest to terminal spend.
fn set_terminal_metrics(
    object: &mut serde_json::Map<String, Value>,
    budget: &crate::BudgetState,
    run_id: &str,
    journal_path: &Utf8Path,
) -> Result<(), JournalError> {
    match journal_metrics(budget) {
        Ok(metrics) => {
            object.insert("metrics".into(), serde_json::to_value(metrics)?);
        }
        Err(cause) => {
            object.remove("metrics");
            tracing::warn!(
                diagnostic_code = "terminal_metrics_failed",
                operation = "compute_journal_metrics",
                run_id = %policy::sanitize_diagnostic_value(run_id),
                journal_path = %policy::sanitize_diagnostic_value(journal_path.as_str()),
                failure_kind = "invalid_budget_metrics",
                cause,
                "terminal event without metrics"
            );
        }
    }
    Ok(())
}

/// Stamps the identity fields every journal record carries.
fn stamp_event(object: &mut serde_json::Map<String, Value>, kind: &str, seq: u64, run_id: &str) {
    object.insert("t".into(), Value::String(kind.into()));
    object.insert("ts".into(), Value::String(Utc::now().to_rfc3339()));
    object.insert("seq".into(), Value::Number(seq.into()));
    object.insert("run_id".into(), Value::String(run_id.into()));
    object.insert(
        "trace_id".into(),
        Value::String(api::trace_id_for_run(run_id)),
    );
    object.insert("span_id".into(), Value::String(api::span_id_for_seq(seq)));
}

/// Emits the `audit_write_failed` operator warning for a journal I/O
/// context. `cause` goes through `JournalIo::safe_cause` so a custom error
/// source (which may embed paths or secrets) never reaches the log; the
/// boundary test calls this same helper so regressing the cause expression
/// here fails that test.
fn warn_audit_write_failed(run_id: &str, error: &std::io::Error, io: &JournalIo) {
    tracing::warn!(diagnostic_code = "audit_write_failed", operation = io.operation,
        run_id = %policy::sanitize_diagnostic_value(run_id),
        object = %policy::sanitize_diagnostic_value(io.path.as_str()),
        failure_kind = ?error.kind(), os_code = ?io.source.raw_os_error(),
        cause = %io.safe_cause(),
        "audit write failed; degrading observation records");
}

impl JournalWriter {
    pub fn create(
        path: &Utf8Path,
        run_id: impl Into<String>,
        mirror_stdout: bool,
        event_sender: Option<broadcast::Sender<RunEvent>>,
    ) -> Result<Self, JournalError> {
        Self::create_with_limits(
            path,
            run_id,
            mirror_stdout,
            event_sender,
            JournalLimits::default(),
        )
    }

    pub fn create_with_limits(
        path: &Utf8Path,
        run_id: impl Into<String>,
        mirror_stdout: bool,
        event_sender: Option<broadcast::Sender<RunEvent>>,
        limits: impl Into<RunReadBounds>,
    ) -> Result<Self, JournalError> {
        let bounds = limits.into();
        let audit_limits = bounds.audit_limits();
        Self::create_with_policies(
            path,
            run_id,
            mirror_stdout,
            event_sender,
            bounds,
            policy::AuditPolicy::default(),
            audit_limits,
        )
    }

    /// Opens the durable journal plus the sibling observation stream under
    /// one lock. The durable fold never reads the observation stream, so an
    /// audit policy can never change resume/replay semantics.
    pub fn create_with_policies(
        path: &Utf8Path,
        run_id: impl Into<String>,
        mirror_stdout: bool,
        event_sender: Option<broadcast::Sender<RunEvent>>,
        limits: impl Into<RunReadBounds>,
        audit_policy: policy::AuditPolicy,
        audit_limits: policy::AuditLimits,
    ) -> Result<Self, JournalError> {
        let mut bounds = limits.into();
        let limits = bounds.journal;
        validate_limits(limits)?;
        if let Err(resource) = audit_limits.validate() {
            return Err(JournalError::InvalidLimit { resource });
        }
        bounds.set_audit_limits(audit_limits)?;
        let run_id = run_id.into();
        if run_id.trim().is_empty() {
            return Err(JournalError::InvalidEvent(
                "journal run_id must be non-empty".into(),
            ));
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).at("create_journal_directory", parent)?;
        }
        let audit_path = audit_path_for(path);
        // Repair and initial fold hold the cross-process journal lock so a
        // live writer can never race with torn-tail truncation.
        let _journal_guard = acquire_journal_lock(path)?;
        let state_path = path.with_file_name("state.json");
        match read_state_file(&state_path, limits.max_state_bytes).at("read_state", &state_path) {
            Ok(bytes) => ensure_supported_state_schema(&bytes)?,
            Err(JournalError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        repair_truncated_tail_locked(path, limits)?;
        // Observation persistence is optional: its repair uses its own bounds
        // and degrades independently of the durable journal.
        let mut audit_seed_failed =
            repair_truncated_tail_locked(&audit_path, audit_read_limits(audit_limits)).is_err();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .at("open_journal", path)?;
        // Single scan feeds both stats and the fold; a second full read
        // would double I/O on every open.
        let scan = read_journal_values(path, limits).at("read_journal", path)?;
        let mut state = crate::RunState::fold_values(&scan.events)?;
        // The folded state's schema version is the constant it was built
        // from, so it carries no information here: the journal's own
        // schema version is checked by the fold, and a persisted state
        // file's version is checked where the file is read.
        if let Some(existing) = state.run_id.as_deref()
            && existing != run_id
        {
            return Err(JournalError::InvalidEvent(format!(
                "journal run_id mismatch: expected `{run_id}`, found `{existing}`"
            )));
        }
        // Seed identity at creation: folded run state never observes an
        // ownerless identity, even before the first event folds. The audit
        // seq is recovered from the observation stream alone: durable and
        // audit seqs share one space, but only audit records advance
        // `audit_seq`.
        state.run_id = Some(run_id.clone());
        // A crash between updating the private sidecar and committing its
        // reference (or between retiring a reference and deleting the payload)
        // can leave unreferenced entries. Reads still verify the exact pin.
        let metadata = path.parent().unwrap_or(Utf8Path::new(""));
        if let Err(error) = mcp_url_pending::recover(metadata, &state) {
            tracing::warn!(
                diagnostic_code = "mcp_url_metadata_recovery_failed",
                operation = "recover_pending_mcp_urls",
                run_id = %policy::sanitize_diagnostic_value(run_id.as_str()),
                metadata = %policy::sanitize_diagnostic_value(metadata.as_str()),
                failure_kind = error.failure_kind(),
                os_code = ?error.os_code(),
                "could not reconcile private MCP URL metadata"
            );
        }
        if !matches!(state.terminal, Some(crate::TerminalState::Interrupted))
            && state.terminal.is_some()
        {
            crate::engine::prune_pending_payloads(metadata);
        }
        let audit_stats = match read_journal_values(&audit_path, audit_read_limits(audit_limits)) {
            Ok(scan) => Some(scan.stats),
            // A stream that already breaches the configured audit bounds
            // degrades instead of failing the run: observation records are
            // policy data. The durable `audit_degraded` record is emitted by
            // the first observation append (or never, when none is written).
            Err(_) => {
                audit_seed_failed = true;
                None
            }
        };
        let audit_tail =
            match read_last_seq_from_file_tail(&audit_path, audit_read_limits(audit_limits)) {
                Ok(tail) => tail,
                Err(_) => {
                    audit_seed_failed = true;
                    0
                }
            };
        state.audit_seq = audit_tail;
        let trace_journal =
            super::traces::TraceJournal::restore(&mut state, &scan.events, path, limits);
        state
            .persist_atomic_with_limits(&state_path, limits.max_state_bytes)
            .at("persist_run_state", &state_path)?;
        Ok(Self {
            trace_journal: Arc::new(Mutex::new(trace_journal)),
            read_recorder: None,
            run_id,
            journal_path: path.to_owned(),
            file: Arc::new(Mutex::new(file)),
            state: Arc::new(Mutex::new(state)),
            llm_reservations: Arc::new(Mutex::new(LlmReservations::default())),
            state_path,
            mirror_stdout,
            event_sender,
            bounds,
            stats: Arc::new(Mutex::new(scan.stats)),
            // Unset until the first successful append: creation itself
            // repairs, so a create-time length is not a valid floor yet.
            floor_len: Arc::new(Mutex::new(None)),
            audit_path,
            audit_file: Arc::new(Mutex::new(None)),
            audit_policy,
            audit_limits,
            audit_stats: Arc::new(Mutex::new(audit_stats)),
            audit_degraded: Arc::new(Mutex::new(audit_seed_failed)),
        })
    }

    /// Appends one record. Durable kinds take the durability path; observation
    /// kinds are classified by [`policy::event_class`] and persisted
    /// according to the resolved audit policy.
    pub fn event(&self, kind: &str, payload: impl Serialize) -> Result<(), JournalError> {
        if policy::event_class(kind) == policy::EventClass::Observation {
            return self.observation_event(kind, payload);
        }
        self.durable_event(kind, payload)
    }

    /// Persists one observation record, or skips it per policy. Never fails
    /// the run: a write failure or limit breach degrades audit persistence
    /// and records one durable `audit_degraded` marker.
    fn observation_event(&self, kind: &str, payload: impl Serialize) -> Result<(), JournalError> {
        match self.audit_policy.mode_for(kind) {
            policy::AuditMode::Off => return Ok(()),
            policy::AuditMode::Full | policy::AuditMode::Digest => {}
        }
        if *self
            .audit_degraded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
        {
            return Ok(());
        }
        let payload = serialize_bounded(&payload, self.bounds.journal.max_event_bytes, "event")?;
        let mut value = serde_json::from_slice::<Value>(&payload)?;
        if !value.is_object() {
            value = json!({ "value": value });
        }
        if self.audit_policy.mode_for(kind) == policy::AuditMode::Digest {
            value = audit_digest(&value)?;
        }
        let journal_guard = acquire_journal_lock(&self.journal_path)?;
        let metrics = if metrics_index::relevant(kind) {
            WriteGuard::acquire(&self.journal_path, &self.run_id)
        } else {
            WriteGuard::Unindexed
        };
        if let Err(error) =
            repair_truncated_tail_locked(&self.audit_path, audit_read_limits(self.audit_limits))
        {
            drop(metrics);
            drop(journal_guard);
            self.degrade_audit(kind, &error)?;
            return Ok(());
        }
        let mut outcome = Ok(());
        let event = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            // A route marker must refer to a unique sequence even when a
            // control append or another route writer advanced either stream.
            let mut tail = state.last_seq.max(state.audit_seq);
            if matches!(metrics, WriteGuard::Indexed(..)) {
                tail = tail
                    .max(read_last_seq_from_file_tail(
                        &self.journal_path,
                        self.bounds.journal,
                    )?)
                    .max(read_last_seq_from_file_tail(
                        &self.audit_path,
                        audit_read_limits(self.audit_limits),
                    )?);
            }
            let seq = tail
                .checked_add(1)
                .ok_or_else(|| JournalError::InvalidEvent("journal seq overflowed".into()))?;
            let event_run_id = self.run_id.clone();
            {
                let object = value.as_object_mut().ok_or(JournalError::InvalidPayload)?;
                stamp_event(object, kind, seq, &event_run_id);
                let parent_scope = object
                    .get("node")
                    .and_then(Value::as_str)
                    .map(|node| format!("step:{node}"))
                    .unwrap_or_else(|| "run".to_string());
                object.insert(
                    "parent_span_id".into(),
                    Value::String(api::span_id_for_scope(&event_run_id, &parent_scope)),
                );
            }
            let event = RunEvent::from_flat(&value).map_err(JournalError::InvalidEvent)?;
            let bytes =
                serialize_bounded(&value, self.audit_limits.max_event_bytes, "audit event")?;
            let mut audit_file = self
                .audit_file
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let open_error = match audit_file.as_mut() {
                Some(_) => None,
                None => match OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&self.audit_path)
                {
                    Ok(file) => {
                        *audit_file = Some(file);
                        None
                    }
                    Err(error) => Some(error),
                },
            };
            if let Some(error) = open_error {
                outcome = Err(error).at("open_audit", &self.audit_path);
            } else {
                let mut audit_stats = self
                    .audit_stats
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                metrics.before_append(seq);
                let mut stats = audit_stats.take().unwrap_or_default();
                let limits = audit_append_limits(self.audit_limits);
                let file = audit_file.as_mut().ok_or(JournalError::InvalidPayload)?;
                match append_serialized_json_line(file, bytes, &mut stats, limits)
                    .at("append_audit", &self.audit_path)
                {
                    Ok(()) => {
                        state.audit_seq = seq;
                        *audit_stats = Some(stats);
                    }
                    Err(error) => outcome = Err(error),
                }
            }
            event
        };
        // Release the journal lock before any degradation record: the
        // durable path takes it again, and a lock held on one descriptor
        // blocks a second acquisition even in the same thread.
        drop(metrics);
        drop(journal_guard);
        if let Err(error) = &outcome {
            self.degrade_audit(kind, error)?;
        }
        if self.mirror_stdout {
            let line = serde_json::to_string(&event)?;
            tracing::info!("{line}");
        }
        if let Some(sender) = &self.event_sender {
            let _ = sender.send(event);
        }
        Ok(())
    }

    fn degrade_audit(&self, kind: &str, error: &JournalError) -> Result<(), JournalError> {
        let first = {
            let mut degraded = self
                .audit_degraded
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let first = !*degraded;
            *degraded = true;
            first
        };
        if first {
            if let JournalError::Io(error) = error
                && let Some(io) = JournalIo::context(error)
            {
                warn_audit_write_failed(&self.run_id, error, io);
            }
            let reason = match error {
                JournalError::LimitExceeded { .. } | JournalError::EventCountExceeded { .. } => {
                    "limit"
                }
                _ => "write_failure",
            };
            self.durable_event(
                "audit_degraded",
                json!({ "reason": reason, "record": kind }),
            )?;
        }
        Ok(())
    }

    /// Reconcile a retained sidecar during service restart. The recovered
    /// journal generation must still be current under the writer lock.
    pub fn reconcile_mcp_url_pending(
        journal_path: &Utf8Path,
        state: &crate::RunState,
        limits: JournalLimits,
    ) -> Result<(), JournalError> {
        let metadata = journal_path.parent().unwrap_or(Utf8Path::new(""));
        if !mcp_url_pending::exists(metadata)? {
            return Ok(());
        }
        let _guard = acquire_journal_lock(journal_path)?;
        if read_last_seq_from_tail(journal_path, limits)? == state.last_seq {
            mcp_url_pending::recover(metadata, state)?;
        }
        Ok(())
    }

    /// Publish a pending MCP request. The full question and opaque request
    /// state stay in the private sidecar, including for form-mode input.
    pub fn mcp_input_pending(
        &self,
        mut descriptor: Value,
        elicitation: &crate::McpElicitation,
        request_state: Option<String>,
    ) -> Result<(), JournalError> {
        let pending_key = descriptor
            .get("pending_key")
            .and_then(Value::as_str)
            .ok_or(JournalError::InvalidPayload)?;
        let question = &elicitation.question;
        let url_consent = question.mcp_urls.is_some();
        let (pin, entry) = mcp_url_pending::encode(&PrivateMcpInteraction::new(
            pending_key,
            descriptor.get("operation_id").and_then(Value::as_str),
            elicitation,
            request_state,
        ))?;
        descriptor[mcp_url_pending::PIN] = Value::String(pin);
        let entry = Some((question.id.clone(), entry));
        descriptor["question_id"] = json!(question.id);
        descriptor["url_consent"] = json!(url_consent);
        self.durable_event_with_private_url("mcp_input_pending", descriptor, entry)
    }

    /// State-bearing forms of otherwise observational events must bypass audit filtering.
    pub fn durable_event(&self, kind: &str, payload: impl Serialize) -> Result<(), JournalError> {
        self.durable_event_with_private_url(kind, payload, None)
    }

    fn durable_event_with_private_url(
        &self,
        kind: &str,
        payload: impl Serialize,
        private_url: Option<(String, Value)>,
    ) -> Result<(), JournalError> {
        let payload = serialize_bounded(&payload, self.bounds.journal.max_event_bytes, "event")?;
        let mut value = serde_json::from_slice::<Value>(&payload)?;
        if !value.is_object() {
            value = json!({ "value": value });
        }
        let object = value.as_object_mut().ok_or(JournalError::InvalidPayload)?;
        // Cross-process serialization: hold the journal lock while
        // resynchronizing seq, appending, and persisting state.json.
        let _journal_guard = acquire_journal_lock(&self.journal_path)?;
        let metrics = if metrics_index::relevant(kind) {
            WriteGuard::acquire(&self.journal_path, &self.run_id)
        } else {
            WriteGuard::Unindexed
        };
        // Repair a torn tail under the same lock before assigning seq so a
        // crash fragment can never fuse with the next append into an
        // InvalidLine. The file handle uses O_APPEND, so truncation remains
        // correct for subsequent writes.
        repair_truncated_tail_locked(&self.journal_path, self.bounds.journal)?;
        let (line, event) = {
            let mut file = self.file.lock().unwrap_or_else(PoisonError::into_inner);
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let mut stats = self.stats.lock().unwrap_or_else(PoisonError::into_inner);
            let mut floor = self
                .floor_len
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            // Byte-offset checkpoint (B09): every byte this writer ever
            // observed was a complete line or peer-torn residue the repair
            // above just stripped. A post-repair file shorter than the
            // previous checkpoint means something truncated durable history
            // outside the journal lock; assigning seq on top would reuse
            // seq values, so fail closed instead.
            let repaired_len = std::fs::metadata(&self.journal_path)
                .map(|metadata| metadata.len())
                .at("journal_metadata", &self.journal_path)?;
            if let Some(min_len) = *floor
                && repaired_len < min_len
            {
                return Err(JournalError::InvalidEvent(format!(
                    "journal truncated outside the journal lock ({} bytes, checkpoint was {min_len}); refusing to assign seq",
                    repaired_len,
                )));
            }
            // A peer writer may have appended while this writer was busy.
            // Resynchronize from durable state so seq stays unique and
            // monotonic even across processes. Any resync failure is
            // fail-closed: continuing with a stale memory seq would risk
            // duplicates and last-writer-wins state.
            let durable_seq = read_last_seq_from_tail(&self.journal_path, self.bounds.journal)?;
            if durable_seq > state.last_seq {
                // Sequence numbers include observations; only the durable
                // scan measures the events and bytes subject to these limits.
                (*state, *stats) = resync_durable_state(
                    &self.journal_path,
                    &self.state_path,
                    self.bounds.journal,
                    durable_seq,
                )?;
            }
            // Durable and observation records share one seq space. After a
            // resync (or refold) the in-memory audit counter may lag the
            // observation stream; recover it from disk so a later audit
            // append cannot reuse a seq. A stream that cannot be resolved
            // degrades audit persistence instead of failing the run.
            match read_last_seq_from_file_tail(
                &self.audit_path,
                audit_read_limits(self.audit_limits),
            ) {
                Ok(audit_tail) => state.audit_seq = state.audit_seq.max(audit_tail),
                Err(_) => {
                    *self
                        .audit_degraded
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner) = true;
                }
            }
            // Seq overflow fails closed: wrapping would duplicate seq values
            // and fork journal state (E13).
            let seq = state
                .last_seq
                .max(state.audit_seq)
                .max(durable_seq)
                .checked_add(1)
                .ok_or_else(|| JournalError::InvalidEvent("journal seq overflowed".into()))?;
            if let Some(payload_run_id) = object.get("run_id").and_then(Value::as_str)
                && payload_run_id != self.run_id
            {
                return Err(JournalError::InvalidEvent(format!(
                    "journal event run_id mismatch: expected `{}`, found `{payload_run_id}`",
                    self.run_id
                )));
            }
            if api::is_terminal_event_kind(kind) {
                set_terminal_metrics(object, &state.budget, &self.run_id, &self.journal_path)?;
            }
            let event_run_id = self.run_id.clone();
            stamp_event(object, kind, seq, &event_run_id);
            let parent_scope = object
                .get("node")
                .and_then(Value::as_str)
                .map(|node| format!("step:{node}"))
                .unwrap_or_else(|| "run".to_string());
            if !matches!(kind, "run_queued" | "run_started") {
                object.insert(
                    "parent_span_id".into(),
                    Value::String(api::span_id_for_scope(&event_run_id, &parent_scope)),
                );
            }
            let metadata = self.journal_path.parent().unwrap_or(Utf8Path::new(""));
            let private_answer = if kind == "user_answered" {
                mcp_url_pending::prepare_answer(metadata, &state, &mut value)?
            } else {
                None
            };
            let event = RunEvent::from_flat(&value).map_err(JournalError::InvalidEvent)?;
            let first_queued = kind == "run_queued" && state.queued_at.is_none();
            let mut next_state = state.clone();
            next_state.apply(&value)?;
            let state_bytes =
                serialize_bounded(&next_state, self.bounds.journal.max_state_bytes, "state")?;
            let bytes = serialize_bounded(&value, self.bounds.journal.max_event_bytes, "event")?;
            let line = String::from_utf8(bytes.clone()).map_err(|error| {
                JournalError::InvalidEvent(format!("journal event is not UTF-8: {error}"))
            })?;
            let retires_private_url = matches!(
                kind,
                "mcp_input_pending" | "mcp_continuation_resumed" | "mcp_continuation_consumed"
            ) && value
                .get("pending_key")
                .and_then(Value::as_str)
                .and_then(|key| state.mcp_pending.get(key))
                .and_then(mcp_url_pending::descriptor_pin)
                .is_some();
            let changes_private_url =
                private_url.is_some() || private_answer.is_some() || retires_private_url;
            if let Some(entries) = private_answer {
                mcp_url_pending::write(metadata, &entries)?;
            }
            if let Some((id, entry)) = private_url {
                mcp_url_pending::put(metadata, id, entry, &state)?;
            }
            record_initial_identity(&self.journal_path, &stats, kind, &value, self.bounds)?;
            metrics.before_append(seq);
            append_serialized_json_line(&mut *file, bytes, &mut stats, self.bounds.journal)
                .at("append_journal", &self.journal_path)?;
            drop(metrics);
            super::counters::observe(kind, &value, first_queued);
            // Q2: commit admission, effect/operation mappings, scheduler
            // checkpoints, and terminal state to the journal before the
            // atomic state projection. In particular, a queued admission must
            // be durable before its caller can publish a fork to readers.
            if changes_private_url || event_requires_journal_sync(kind) {
                sync_journal(&file, &self.journal_path)?;
            }
            *state = next_state;
            if retires_private_url || api::is_terminal_event_kind(kind) && kind != "run_interrupted"
            {
                mcp_url_pending::prune(metadata, &state)?;
            }
            if api::is_terminal_event_kind(kind) && kind != "run_interrupted" {
                crate::engine::prune_pending_payloads(metadata);
            }
            crate::RunState::persist_serialized_atomic(&self.state_path, &state_bytes)
                .at("persist_run_state", &self.state_path)?;
            self.trace_journal
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .persist(
                    &mut state,
                    &value,
                    self.read_recorder.as_ref(),
                    &self.journal_path,
                    self.bounds.journal,
                    &file,
                );
            // Advance the truncation checkpoint only after the append and
            // its state persist both succeeded: this length is the new
            // floor every future resync must meet or exceed. The length is
            // read once and reused here: a second metadata call could
            // observe a peer's concurrent append and record a floor this
            // writer never verified (single I/O pass). When the length
            // cannot be observed, the previous floor stands: both are valid
            // lower bounds, and inventing a length here could only mask a
            // future truncation.
            let appended_len = std::fs::metadata(&self.journal_path)
                .map(|metadata| metadata.len())
                .at("journal_metadata", &self.journal_path)?;
            *floor = Some(appended_len);
            // Clean-shutdown marker (Sensitive-8): a terminal event seals
            // the journal, so the marker is written; any other event means
            // the run continues, so a stale marker is cleared before the
            // call reports success. A failed terminal marker is a durability
            // hole and fails the operation (Q2): warn-only would leave a
            // sealed run without its shutdown claim, so both write and
            // clear failures propagate.
            if api::is_terminal_event_kind(kind) {
                write_clean_shutdown_marker(&self.journal_path)?;
            } else {
                clear_clean_shutdown_marker(&self.journal_path)?;
            }
            (line, event)
        };
        if self.mirror_stdout && kind != super::traces::overlay::KIND {
            // The mirrored line is the already-redacted journal line
            // (secret values are digests or placeholders by construction),
            // shown on the operator's own terminal for direct runs only.
            // Library output routes through tracing, never stdout directly
            // (Q2): the CLI subscriber renders it to the terminal.
            tracing::info!("{line}");
        }
        if let Some(sender) = &self.event_sender
            && kind != super::traces::overlay::KIND
        {
            // A send failure only means no receiver is listening; the event
            // is already durable above, so it is intentionally ignored here
            // and documented as best-effort broadcast (E13).
            let _ = sender.send(event);
        }
        Ok(())
    }

    /// Single durable append without a long-lived writer. Holds the
    /// cross-process journal lock from torn-tail repair through fresh fold,
    /// seq assignment, append, and state.json persist so service-side control
    /// events never duplicate seq values assigned by a running engine.
    pub fn append_single_event(
        journal_path: &Utf8Path,
        run_id: &str,
        kind: &str,
        payload: Value,
        limits: impl Into<RunReadBounds>,
        event_sender: Option<broadcast::Sender<RunEvent>>,
    ) -> Result<RunEvent, JournalError> {
        Self::append_single_event_if(
            journal_path,
            run_id,
            kind,
            payload,
            limits,
            event_sender,
            |_| Ok(()),
        )
    }

    /// Check-and-append under the journal lock: folds the latest durable
    /// state, runs `check` against it, and appends only when the check
    /// passes. Racing peers serialize here, so exactly one conflicting
    /// acceptance wins; the loser observes `PreconditionFailed`.
    pub fn append_single_event_if(
        journal_path: &Utf8Path,
        run_id: &str,
        kind: &str,
        payload: Value,
        limits: impl Into<RunReadBounds>,
        event_sender: Option<broadcast::Sender<RunEvent>>,
        check: impl FnOnce(&crate::RunState) -> Result<(), JournalError>,
    ) -> Result<RunEvent, JournalError> {
        let mut events = Self::append_events_if(
            journal_path,
            run_id,
            vec![(kind, payload)],
            limits,
            event_sender,
            check,
        )?;
        events
            .pop()
            .ok_or_else(|| JournalError::InvalidEvent("journal batch produced no events".into()))
    }

    /// Atomic multi-append under a single journal-lock hold: one repair, one
    /// fold, one check, consecutive seq values, one state persist. No other
    /// writer can interleave between the batched events. (A crash mid-batch
    /// still leaves a prefix durable; batches group logically joint
    /// settlements, not transactions.)
    pub fn append_events_if(
        journal_path: &Utf8Path,
        run_id: &str,
        events: Vec<(&str, Value)>,
        limits: impl Into<RunReadBounds>,
        event_sender: Option<broadcast::Sender<RunEvent>>,
        check: impl FnOnce(&crate::RunState) -> Result<(), JournalError>,
    ) -> Result<Vec<RunEvent>, JournalError> {
        if events.is_empty() {
            return Err(JournalError::InvalidEvent(
                "journal batch must hold at least one event".into(),
            ));
        }
        Self::append_events_with(journal_path, run_id, limits, event_sender, |state| {
            check(state)?;
            Ok(events)
        })
    }

    /// Select a reconciliation batch from the fresh state under the journal
    /// lock. An empty batch is an idempotent no-op. Partial appends remain
    /// visible to the next reconciliation after an error or process exit.
    pub fn append_events_with<'a>(
        journal_path: &Utf8Path,
        run_id: &str,
        limits: impl Into<RunReadBounds>,
        event_sender: Option<broadcast::Sender<RunEvent>>,
        select: impl FnOnce(&crate::RunState) -> Result<Vec<(&'a str, Value)>, JournalError>,
    ) -> Result<Vec<RunEvent>, JournalError> {
        let bounds = limits.into();
        let limits = bounds.journal;
        validate_limits(limits)?;
        if run_id.trim().is_empty() {
            return Err(JournalError::InvalidEvent(
                "journal run_id must be non-empty".into(),
            ));
        }
        if let Some(parent) = journal_path.parent() {
            std::fs::create_dir_all(parent).at("create_journal_directory", parent)?;
        }
        let _journal_guard = acquire_journal_lock(journal_path)?;
        repair_truncated_tail_locked(journal_path, limits)?;
        let (mut state, mut stats) =
            crate::RunState::fold_admission_with_stats(journal_path, limits)
                .at("fold_run_journal", journal_path)?;
        let reset_queue_required = state.reset_queue_required;
        if !reset_queue_required || state.pending_reset.is_some() {
            super::traces::overlay::complete(&state)?;
        }
        if let Some(existing) = state.run_id.as_deref()
            && existing != run_id
        {
            return Err(JournalError::InvalidEvent(format!(
                "journal run_id mismatch: expected `{run_id}`, found `{existing}`"
            )));
        }
        // Control mutations persist state.json; preserve the observation
        // seq recovered from the sibling stream so a later audit append
        // cannot reuse a seq. A stream that cannot be resolved keeps the
        // folded value: audit persistence degrades on its own path.
        if let Ok(audit_tail) = read_last_seq_from_file_tail(
            &audit_path_for(journal_path),
            JournalLimits {
                max_event_bytes: limits.max_event_bytes,
                ..JournalLimits::default()
            },
        ) {
            state.audit_seq = state.audit_seq.max(audit_tail);
        }
        let events = select(&state)?;
        if reset_queue_required && (events.len() != 1 || events[0].0 != "run_queued") {
            return Err(JournalError::InvalidEvent(
                "reset admission requires exactly one run_queued event".into(),
            ));
        }
        if events.is_empty() {
            return Ok(Vec::new());
        }
        // Normalize every payload before appending so validation failures
        // reject the whole batch before anything appends.
        let mut normalized = Vec::with_capacity(events.len());
        for (kind, mut value) in events {
            if !value.is_object() {
                value = json!({ "value": value });
            }
            {
                let object = value.as_object_mut().ok_or(JournalError::InvalidPayload)?;
                if let Some(payload_run_id) = object.get("run_id").and_then(Value::as_str)
                    && payload_run_id != run_id
                {
                    return Err(JournalError::InvalidEvent(format!(
                        "journal event run_id mismatch: expected `{run_id}`, found `{payload_run_id}`"
                    )));
                }
            }
            normalized.push((kind, value));
        }
        // The batch continues the run unless it seals it: clear a stale
        // clean-shutdown marker before appending so a continued run never
        // carries a shutdown claim into a later torn tail (Sensitive-8).
        // Clearing before the first append keeps marker failures from
        // masking append outcomes.
        let batch_seals_run = normalized
            .iter()
            .any(|(kind, _)| api::is_terminal_event_kind(kind));
        if !batch_seals_run {
            clear_clean_shutdown_marker(journal_path)?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(journal_path)
            .at("open_journal", journal_path)?;
        let event_run_id = run_id.to_string();
        let mut appended = Vec::with_capacity(normalized.len());
        let mut needs_sync = false;
        // One shared lease probe for the whole relevant portion of the batch.
        let mut metrics = None;
        for (kind, mut value) in normalized {
            let guard = metrics_index::relevant(kind)
                .then(|| metrics.get_or_insert_with(|| WriteGuard::acquire(journal_path, run_id)));
            // Reject duplicate or out-of-order service writes instead of
            // silently keeping last-writer-wins state. The observation
            // stream shares this seq space, so the next seq clears both
            // counters. Seq overflow fails closed instead of wrapping into
            // duplicates (E13).
            let seq = state
                .last_seq
                .max(state.audit_seq)
                .checked_add(1)
                .ok_or_else(|| JournalError::InvalidEvent("journal seq overflowed".into()))?;
            {
                let object = value.as_object_mut().ok_or(JournalError::InvalidPayload)?;
                // Recovery may deliberately leave totals unavailable. A supplied
                // value requests metrics, never overrides the folded batch prefix.
                if api::is_terminal_event_kind(kind)
                    && object.get("metrics").is_some_and(|v| !v.is_null())
                {
                    set_terminal_metrics(object, &state.budget, run_id, journal_path)?;
                }
                stamp_event(object, kind, seq, &event_run_id);
            }
            let metadata = journal_path.parent().unwrap_or(Utf8Path::new(""));
            let private_answer = if kind == "user_answered" {
                mcp_url_pending::prepare_answer(metadata, &state, &mut value)?
            } else {
                None
            };
            let event = RunEvent::from_flat(&value).map_err(JournalError::InvalidEvent)?;
            let first_queued = kind == "run_queued" && state.queued_at.is_none();
            state.apply(&value)?;
            let bytes = serialize_bounded(&value, limits.max_event_bytes, "event")?;
            record_initial_identity(journal_path, &stats, kind, &value, bounds)?;
            if let Some(guard) = guard {
                guard.before_append(seq);
            }
            if let Some(entries) = private_answer {
                mcp_url_pending::write(metadata, &entries)?;
                needs_sync = true;
            }
            append_serialized_json_line(&mut file, bytes, &mut stats, limits)
                .at("append_journal", journal_path)?;
            super::counters::observe(kind, &value, first_queued);
            needs_sync |= event_requires_journal_sync(kind);
            if kind != super::traces::overlay::KIND {
                appended.push(event);
            }
        }
        drop(metrics);
        if needs_sync {
            sync_journal(&file, journal_path)?;
        }
        let state_bytes = serialize_bounded(&state, limits.max_state_bytes, "state")?;
        let state_path = journal_path.with_file_name("state.json");
        crate::RunState::persist_serialized_atomic(&state_path, &state_bytes)
            .at("persist_run_state", &state_path)?;
        // A sealing batch writes the clean-shutdown marker after the state
        // persist (Sensitive-8). A marker failure is a durability hole and
        // fails the batch (Q2): warn-only would leave a sealed run without
        // its shutdown claim.
        if batch_seals_run {
            if !matches!(state.terminal, Some(crate::TerminalState::Interrupted)) {
                let metadata = journal_path.parent().unwrap_or(Utf8Path::new(""));
                mcp_url_pending::prune(metadata, &state)?;
                crate::engine::prune_pending_payloads(metadata);
            }
            write_clean_shutdown_marker(journal_path)?;
        }
        if let Some(sender) = &event_sender {
            for event in &appended {
                // Broadcast only: the batch is durable, so a missing
                // receiver is intentionally ignored here and documented as
                // best-effort (E13).
                let _ = sender.send(event.clone());
            }
        }
        Ok(appended)
    }

    pub(crate) fn with_read_recorder(
        &self,
        recorder: contract::ReadRecorder,
    ) -> Result<Self, JournalError> {
        let mut writer = self.clone_for_parallel()?;
        writer.read_recorder = Some(recorder);
        Ok(writer)
    }

    pub fn clone_for_parallel(&self) -> Result<Self, JournalError> {
        Ok(Self {
            trace_journal: Arc::clone(&self.trace_journal),
            read_recorder: self.read_recorder.clone(),
            run_id: self.run_id.clone(),
            journal_path: self.journal_path.clone(),
            file: Arc::clone(&self.file),
            state: Arc::clone(&self.state),
            llm_reservations: Arc::clone(&self.llm_reservations),
            state_path: self.state_path.clone(),
            mirror_stdout: self.mirror_stdout,
            event_sender: self.event_sender.clone(),
            bounds: self.bounds,
            stats: Arc::clone(&self.stats),
            floor_len: Arc::clone(&self.floor_len),
            audit_path: self.audit_path.clone(),
            audit_file: Arc::clone(&self.audit_file),
            audit_policy: self.audit_policy.clone(),
            audit_limits: self.audit_limits,
            audit_stats: Arc::clone(&self.audit_stats),
            audit_degraded: Arc::clone(&self.audit_degraded),
        })
    }

    /// Read one operation's status without cloning the folded run state.
    pub fn operation_status(&self, operation_id: &str) -> Option<crate::OperationStatus> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .operation_records
            .get(operation_id)
            .map(|record| record.status)
    }

    pub fn state(&self) -> crate::RunState {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Observation stream path for one run: a sibling of the durable journal.
pub fn audit_path_for(journal_path: &Utf8Path) -> Utf8PathBuf {
    journal_path.with_file_name("audit.jsonl")
}

/// Digest projection for `AuditMode::Digest`: every string in the
/// observation payload is replaced by its content digest. Types and schema
/// shape are preserved, so the record still parses as its typed event while
/// the content itself is not retained.
fn audit_digest(value: &Value) -> Result<Value, JournalError> {
    use sha2::Digest as _;
    fn digest_strings(value: &mut Value) {
        match value {
            Value::String(text) => {
                let digest = hex::encode(sha2::Sha256::digest(text.as_bytes()));
                *text = format!("sha256:{digest}");
            }
            Value::Array(items) => {
                for item in items {
                    digest_strings(item);
                }
            }
            Value::Object(map) => {
                for item in map.values_mut() {
                    digest_strings(item);
                }
            }
            Value::Null | Value::Bool(_) | Value::Number(_) => {}
        }
    }
    let mut digested = value.clone();
    digest_strings(&mut digested);
    Ok(digested)
}

/// Limits used when scanning the observation stream (seed, resync, merge).
pub(crate) fn audit_read_limits(limits: policy::AuditLimits) -> JournalLimits {
    JournalLimits {
        max_event_bytes: limits.max_event_bytes,
        max_total_bytes: limits.max_total_bytes,
        max_event_count: limits.max_event_count,
        max_state_bytes: None,
        scan_window_bytes: None,
    }
}

/// Limits enforced while appending observation records.
pub(crate) fn audit_append_limits(limits: policy::AuditLimits) -> JournalLimits {
    audit_read_limits(limits)
}

pub(crate) fn validate_limits(limits: JournalLimits) -> Result<(), JournalError> {
    for (resource, value) in [
        ("max_event_bytes", limits.max_event_bytes),
        ("max_total_bytes", limits.max_total_bytes),
        ("max_event_count", limits.max_event_count),
        ("max_state_bytes", limits.max_state_bytes),
        ("scan_window_bytes", limits.scan_window_bytes),
    ] {
        if value == Some(0) {
            return Err(JournalError::InvalidLimit { resource });
        }
    }
    Ok(())
}

/// Repair a torn trailing line before appending. Callers must hold the
/// cross-process journal lock: repairing while a peer writer is appending
/// would mistake a live partial write for crash residue and truncate it.
///
/// The reader ignores an incomplete final line without a newline, but
/// appending after it would fuse two JSON objects into one invalid line.
/// Only newline-terminated lines are durable: a trailing fragment without
/// a newline is either committed (valid complete JSON gains its newline)
/// or truncated to the last newline boundary. Middle-line corruption is
/// never silently dropped and still surfaces as `InvalidLine` on read.
/// Bounded torn-tail repair for maintenance paths that already hold the
/// journal lock and the run execution lease with no live writer.
pub fn repair_truncated_tail_locked(
    path: &Utf8Path,
    limits: JournalLimits,
) -> Result<(), JournalError> {
    repair_tail(path, limits).at("repair_tail", path)
}

fn repair_tail(path: &Utf8Path, limits: JournalLimits) -> Result<(), JournalError> {
    let Some(mut file) = open_optional(path)? else {
        return Ok(());
    };
    // Bounded tail inspection: only the configured scan window plus one
    // line is read before the configured limits are enforced, so a huge
    // journal never forces a full read here (C05).
    let scan_window = limits
        .scan_window_bytes
        .map(|value| value as u64)
        .unwrap_or(1024 * 1024)
        .max(4 * 1024);
    let len = file.metadata()?.len();
    let start = len.saturating_sub(scan_window);
    use std::io::{Read as _, Seek as _};
    if start > 0 {
        file.seek(std::io::SeekFrom::Start(start))?;
    }
    let mut bytes = Vec::with_capacity((len - start) as usize);
    (&mut file).take(scan_window).read_to_end(&mut bytes)?;
    if bytes.is_empty() || bytes.last() == Some(&b'\n') {
        return Ok(());
    }
    if start == 0 {
        return repair_tail_bytes(path, &bytes, 0);
    }
    // When truncated, the last newline in the window bounds the torn tail.
    // Without any newline the tail may extend before the window; backscan
    // in bounded windows instead of loading the whole journal (C05).
    match bytes.iter().rposition(|byte| *byte == b'\n') {
        Some(pos) => {
            let tail = bytes[pos + 1..].to_vec();
            let tail_start = start + pos as u64 + 1;
            repair_tail_at(path, &tail, tail_start)
        }
        None => repair_tail_backscan(path, file, start, bytes, scan_window),
    }
}

/// Extends a newline-free tail scan towards the file start in bounded
/// windows. Memory stays flat: one window buffer plus a capped tail. A tail
/// that outgrows the cap is corruption too large to repair blindly and
/// fails closed instead of loading an unbounded journal into memory.
fn repair_tail_backscan(
    path: &Utf8Path,
    mut file: File,
    mut scan_end: u64,
    mut tail: Vec<u8>,
    scan_window: u64,
) -> Result<(), JournalError> {
    // The backscan bound scales with the configured window so repair memory
    // stays flat and proportional to one explicit contract bound.
    let max_backscan = scan_window.saturating_mul(16);
    use std::io::{Read as _, Seek as _};
    loop {
        let scan_start = scan_end.saturating_sub(scan_window);
        file.seek(std::io::SeekFrom::Start(scan_start))?;
        let mut chunk = vec![0u8; (scan_end - scan_start) as usize];
        file.read_exact(&mut chunk)?;
        if let Some(pos) = chunk.iter().rposition(|byte| *byte == b'\n') {
            let mut full_tail = chunk[pos + 1..].to_vec();
            full_tail.extend_from_slice(&tail);
            let tail_start = scan_start + pos as u64 + 1;
            return repair_tail_at(path, &full_tail, tail_start);
        }
        if tail.len() + chunk.len() > max_backscan as usize {
            return Err(JournalError::InvalidEvent(format!(
                "journal tail exceeds {max_backscan} bytes without a line boundary; refusing unbounded repair"
            )));
        }
        chunk.extend_from_slice(&tail);
        tail = chunk;
        if scan_start == 0 {
            return repair_tail_bytes(path, &tail, 0);
        }
        scan_end = scan_start;
    }
}

fn repair_tail_bytes(path: &Utf8Path, bytes: &[u8], base: u64) -> Result<(), JournalError> {
    let last_newline = bytes.iter().rposition(|byte| *byte == b'\n');
    let tail_start = last_newline.map(|pos| pos + 1).unwrap_or(0);
    repair_tail_at(path, &bytes[tail_start..], base + tail_start as u64)
}

fn repair_tail_at(path: &Utf8Path, tail: &[u8], tail_start: u64) -> Result<(), JournalError> {
    // Tamper gate (Sensitive-8): a torn tail on a journal that shut down
    // cleanly is damage to durable history, not a crash remnant. The marker
    // must read as a non-symlink regular file with the exact magic content
    // below; absence reads as no marker, while any other inspection failure
    // propagates so a possibly tampered journal never repairs on an
    // unreadable marker (fail closed). Coupling note (Q2): the marker
    // write itself fails the operation on failure (see `JournalWriter::event`
    // and `append_events_if`), so a missing marker at repair time means the
    // terminal event never reported success — either no terminal event ran
    // or its failure already surfaced. The truncated tail still repairs
    // conservatively (prior events survive, the fragment is dropped), never
    // by inventing events.
    let clean_shutdown = clean_shutdown_marker_is_valid(path)?;
    if clean_shutdown {
        return Err(JournalError::InvalidEvent(
            "journal tail is truncated but a clean-shutdown marker is present; refusing repair as possible tampering".into(),
        ));
    }
    if tail.iter().all(u8::is_ascii_whitespace) {
        // Trailing whitespace without a newline carries no event; truncate
        // it so the next append starts on a clean line.
        truncate_to(path, tail_start)?;
        return Ok(());
    }
    match serde_json::from_slice::<serde_json::Value>(tail) {
        Ok(_) => {
            // Complete JSON without its newline: commit it so the event is
            // preserved with the same semantics as a clean shutdown.
            let file = OpenOptions::new().append(true).open(path)?;
            use std::io::Write as _;
            let mut file = file;
            file.write_all(b"\n")?;
            file.sync_data()?;
            Ok(())
        }
        Err(_) => {
            // Torn JSON, partial UTF-8, or over-long fragment: drop only the
            // trailing fragment so prior newline-terminated events survive
            // and the next append does not fuse lines.
            truncate_to(path, tail_start)?;
            Ok(())
        }
    }
}

fn truncate_to(path: &Utf8Path, len: u64) -> Result<(), JournalError> {
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    file.sync_data()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{JournalWriter, clean_shutdown_marker_path};
    use crate::JournalLimits;
    use serde_json::json;

    fn marker_fail_dir(case: &str) -> (std::path::PathBuf, camino::Utf8PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "journal-marker-fail-{case}-{}-{}",
            std::process::id(),
            uuid::Uuid::now_v7()
        ));
        std::fs::create_dir_all(&dir).expect("test dir should be created");
        let path = camino::Utf8PathBuf::from_path_buf(dir.join("journal.jsonl"))
            .expect("temporary path must be UTF-8");
        (dir, path)
    }

    #[test]
    fn journal_identity_precedes_first_append_and_survives_reopen() {
        let (dir, path) = marker_fail_dir("identity");
        let record = dir.join("journal-identity.json");
        let started = |generator_path: &str| {
            json!({
                "generator":"test", "generator_path":generator_path, "contract_sha256":"abc",
                "inputs":{}, "resource_hashes":[], "step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version":api::JOURNAL_SCHEMA_VERSION, "elapsed_budget_mode":"wall_clock"
            })
        };
        let journal = JournalWriter::create(&path, "test", false, None).unwrap();
        std::fs::create_dir(&record).unwrap();
        assert!(matches!(
            journal.event("run_started", started("first")),
            Err(crate::JournalError::Io(_))
        ));
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
        std::fs::remove_dir(&record).unwrap();
        journal.event("run_started", started("first")).unwrap();
        let original = std::fs::read(&record).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&original).unwrap(),
            json!({
                "generator_path":"first", "contract_sha256":"abc", "package_sha256":null, "read_bounds": crate::RunReadBounds::from(JournalLimits::default())
            })
        );
        journal.event("run_started", started("second")).unwrap();
        assert_eq!(std::fs::read(&record).unwrap(), original);
        drop(journal);
        let reopened = JournalWriter::create(&path, "test", false, None).unwrap();
        reopened.event("run_started", started("third")).unwrap();
        assert_eq!(std::fs::read(&record).unwrap(), original);
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn persisted_state_with_schema_version(
        dir: &std::path::Path,
        version: u32,
    ) -> camino::Utf8PathBuf {
        let path = dir.join("state.json");
        let mut value =
            serde_json::to_value(crate::RunState::default()).expect("default state serializes");
        value["schema_version"] = json!(version);
        value["last_seq"] = json!(1);
        value["removed_files"] = if version < crate::RUN_STATE_SCHEMA_VERSION {
            json!({"agent": ["out/stale.txt"]})
        } else {
            json!(["out/stale.txt"])
        };
        std::fs::write(&path, serde_json::to_vec(&value).expect("state serializes"))
            .expect("state file should be written");
        camino::Utf8PathBuf::from_path_buf(path).expect("temporary path must be UTF-8")
    }

    #[test]
    fn reset_cache_cannot_replace_a_missing_durable_overlay() {
        let (dir, path) = marker_fail_dir("reset-cache");
        let events = [
            json!({"t": "step_finished", "seq": 1, "ts": "2026-01-01T00:00:00Z",
            "run_id": "child", "trace_id": "trace", "span_id": "span",
            "node": "a", "status": "success", "output": 42, "files": []}),
            json!({"t": "run_forked", "seq": 2, "ts": "2026-01-01T00:00:01Z",
            "run_id": "child", "trace_id": "trace", "span_id": "span",
            "source_run_id": "source", "source_seq": 1, "source_contract_sha256": "a".repeat(64),
            "binding": {"binding_version": 1, "plan_digest": "b".repeat(64),
                "reset_candidate_sha256": "c".repeat(64)},
            "reset_overlay_sha256": "d".repeat(64)}),
        ];
        std::fs::write(
            &path,
            events
                .iter()
                .map(|event| format!("{event}\n"))
                .collect::<String>(),
        )
        .unwrap();
        let mut forged = crate::RunState::fold_values(&events[..1]).unwrap();
        forged.last_seq = 2;
        forged.nodes.clear();
        forged.vars.clear_step_projection("a", "a");
        let state_path = path.with_file_name("state.json");
        forged.persist_atomic(&state_path).unwrap();
        assert!(
            super::resync_durable_state(&path, &state_path, JournalLimits::default(), 2).is_err()
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_persisted_state_from_another_schema_is_not_adopted() {
        // The persisted state is a cache of the journal fold, so its
        // schema version decides how it is read: a state that declares
        // another schema version is never adopted, an older one is
        // recomputed from the journal (the durable truth) and a newer
        // one is refused rather than silently downgraded.
        let (dir, path) = marker_fail_dir("state-schema");
        {
            let journal = JournalWriter::create(&path, "schema-run", false, None)
                .expect("journal should open");
            journal
                .event(
                    "run_started",
                    json!({
                        "generator": "schema-run@1.0.0",
                        "generator_path": "schema-run",
                        "contract_sha256": "abc",
                        "inputs": {},
                        "resource_hashes": [],

                        "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                        "schema_version": api::JOURNAL_SCHEMA_VERSION,
                        "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
                    }),
                )
                .expect("run_started should append");
        }
        let current = persisted_state_with_schema_version(&dir, crate::RUN_STATE_SCHEMA_VERSION);
        let (current_fold, _) =
            super::resync_durable_state(&path, &current, JournalLimits::default(), 1)
                .expect("a current-schema ordinary cache should be adopted");
        assert_eq!(
            current_fold.removed_files,
            std::collections::BTreeSet::from(["out/stale.txt".to_string()])
        );
        let older = persisted_state_with_schema_version(&dir, crate::RUN_STATE_SCHEMA_VERSION - 1);
        let (recomputed, _) =
            super::resync_durable_state(&path, &older, JournalLimits::default(), 1)
                .expect("an older state must be recomputed from the journal");
        assert!(
            recomputed.removed_files.is_empty(),
            "an older state is not adopted, the journal decides: {recomputed:?}"
        );
        let newer = persisted_state_with_schema_version(&dir, crate::RUN_STATE_SCHEMA_VERSION + 1);
        let error = super::resync_durable_state(&path, &newer, JournalLimits::default(), 1)
            .expect_err("a newer state must be refused");
        assert!(
            matches!(&error, crate::JournalError::InvalidEvent(message)
                if message.contains("unsupported state schema_version")),
            "the refusal must name the version: {error}"
        );
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    #[test]
    fn oversized_state_cache_reads_fail_closed_without_replacing_cache() {
        let (dir, path) = marker_fail_dir("oversized-state-cache");
        drop(
            JournalWriter::create(&path, "state-cache-run", false, None)
                .expect("journal should open"),
        );
        let state_path = path.with_file_name("state.json");
        let mut original = br#"{"schema_version":1,"last_seq":0}"#.to_vec();
        original.resize(96, b' ');
        std::fs::write(&state_path, &original).expect("oversized state should be written");
        let limits = JournalLimits {
            max_state_bytes: Some(64),
            ..JournalLimits::default()
        };

        let error = match JournalWriter::create_with_limits(
            &path,
            "state-cache-run",
            false,
            None,
            limits,
        ) {
            Ok(_) => panic!("writer open must reject an oversized state cache"),
            Err(error) => error,
        };
        assert!(matches!(
            error,
            crate::JournalError::LimitExceeded {
                resource: "state",
                actual: 65,
                limit: 64,
            }
        ));
        assert_eq!(std::fs::read(&state_path).unwrap(), original);

        let error = super::resync_durable_state(&path, &state_path, limits, 0)
            .expect_err("state resync must reject an oversized cache");
        assert!(matches!(
            error,
            crate::JournalError::LimitExceeded {
                resource: "state",
                actual: 65,
                limit: 64,
            }
        ));
        assert_eq!(std::fs::read(&state_path).unwrap(), original);

        let error = super::read_last_seq_from_tail(&path, limits)
            .expect_err("tail sequence lookup must reject an oversized cache");
        assert!(matches!(
            error,
            crate::JournalError::LimitExceeded {
                resource: "state",
                actual: 65,
                limit: 64,
            }
        ));
        assert_eq!(std::fs::read(&state_path).unwrap(), original);
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    #[test]
    fn maximum_state_limit_accepts_missing_and_existing_cache() {
        let (dir, path) = marker_fail_dir("maximum-state-limit");
        let limits = JournalLimits {
            max_state_bytes: Some(usize::MAX),
            ..JournalLimits::default()
        };
        drop(
            JournalWriter::create_with_limits(&path, "maximum-limit-run", false, None, limits)
                .expect("a missing cache is valid at the maximum state limit"),
        );
        drop(
            JournalWriter::create_with_limits(&path, "maximum-limit-run", false, None, limits)
                .expect("an existing cache is valid at the maximum state limit"),
        );
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    #[test]
    fn opening_journal_refuses_newer_state_without_overwriting_it() {
        let (dir, path) = marker_fail_dir("open-newer-state-schema");
        drop(JournalWriter::create(&path, "schema-run", false, None).expect("journal should open"));
        let state_path =
            persisted_state_with_schema_version(&dir, crate::RUN_STATE_SCHEMA_VERSION + 1);
        let original_state =
            std::fs::read(&state_path).expect("newer state file should be readable");

        let error = match JournalWriter::create(&path, "schema-run", false, None) {
            Ok(_) => panic!("opening must refuse a state from a newer runtime"),
            Err(error) => error,
        };
        assert!(
            matches!(&error, crate::JournalError::InvalidEvent(message)
                if message.contains("unsupported state schema_version")),
            "the refusal must name the unsupported version: {error}"
        );
        assert_eq!(
            std::fs::read(&state_path).expect("newer state must remain readable"),
            original_state,
            "open must refuse before replacing state.json with a recomputed cache"
        );
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    #[test]
    fn opening_journal_refuses_out_of_range_state_schema_without_overwriting_it() {
        let (dir, path) = marker_fail_dir("open-out-of-range-state-schema");
        drop(JournalWriter::create(&path, "schema-run", false, None).expect("journal should open"));
        let state_path =
            persisted_state_with_schema_version(&dir, crate::RUN_STATE_SCHEMA_VERSION + 1);
        let original = std::fs::read_to_string(&state_path).expect("state should be readable");
        let old_version = format!("\"schema_version\":{}", crate::RUN_STATE_SCHEMA_VERSION + 1);
        let oversized =
            original.replacen(&old_version, "\"schema_version\":18446744073709551616", 1);
        assert_ne!(
            oversized, original,
            "the state fixture must contain its schema version"
        );
        std::fs::write(&state_path, oversized.as_bytes())
            .expect("oversized state should be written");
        let original_state =
            std::fs::read(&state_path).expect("oversized state should be readable");

        let error = match JournalWriter::create(&path, "schema-run", false, None) {
            Ok(_) => panic!("opening must refuse an out-of-range newer schema"),
            Err(error) => error,
        };
        assert!(
            matches!(&error, crate::JournalError::InvalidEvent(message)
                if message.contains("unsupported state schema_version")),
            "the refusal must identify the unsupported version: {error}"
        );
        assert_eq!(
            std::fs::read(&state_path).expect("state must remain readable"),
            original_state,
            "open must refuse before replacing state.json with a recomputed cache"
        );
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    fn start_run(journal: &JournalWriter) {
        journal
            .event(
                "run_started",
                json!({
                    "generator": "marker-fail@1.0.0",
                    "generator_path": "marker-fail",
                    "contract_sha256": "abc",
                    "inputs": {},
                    "resource_hashes": [],

                    "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                    "schema_version": api::JOURNAL_SCHEMA_VERSION,
                    "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
                }),
            )
            .expect("run_started should append");
    }

    #[test]
    fn terminal_metrics_include_peer_charges() {
        let (dir, path) = marker_fail_dir("peer-charge");
        let writer = JournalWriter::create(&path, "run", false, None).unwrap();
        start_run(&writer);
        let peer = JournalWriter::create(&path, "run", false, None).unwrap();
        peer.event("budget_charged", json!({"node":"a", "amount":1}))
            .unwrap();
        writer
            .event("run_finished", json!({"status":"success"}))
            .unwrap();
        let journal = std::fs::read_to_string(&path).unwrap();
        let terminal: serde_json::Value =
            serde_json::from_str(journal.lines().last().unwrap()).unwrap();
        assert_eq!(terminal["metrics"]["budget_charged"], 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn terminal_metrics_omit_caller_values_without_start_time() {
        let (dir, path) = marker_fail_dir("missing-start");
        let writer = JournalWriter::create(&path, "run", false, None).unwrap();
        writer
            .event(
                "run_error",
                json!({"error":"early failure", "metrics":{"budget_charged":42}}),
            )
            .unwrap();
        let terminal: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert!(terminal.get("metrics").is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn control_terminal_metrics_require_a_start_and_use_locked_charges() {
        for started in [false, true] {
            let (dir, path) = marker_fail_dir("control-metrics");
            let writer = JournalWriter::create(&path, "run", false, None).unwrap();
            if started {
                start_run(&writer);
                writer
                    .event("budget_charged", json!({"node":"a", "amount":3}))
                    .unwrap();
            }
            JournalWriter::append_single_event(
                &path,
                "run",
                "run_error",
                json!({"error":"failure", "metrics":{"budget_charged":42}}),
                JournalLimits::default(),
                None,
            )
            .unwrap();
            let journal = std::fs::read_to_string(&path).unwrap();
            let terminal: serde_json::Value =
                serde_json::from_str(journal.lines().last().unwrap()).unwrap();
            if started {
                assert_eq!(terminal["metrics"]["budget_charged"], 3);
            } else {
                assert!(terminal.get("metrics").is_none());
            }
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn failed_terminal_marker_fails_the_event_operation() {
        // Q2: a failed terminal marker is a durability hole, so the event
        // operation fails instead of warn-only. A directory planted at the
        // marker path makes the marker write fail on any platform with real
        // filesystem semantics (no mocks).
        let (dir, path) = marker_fail_dir("event");
        let journal = JournalWriter::create(&path, "marker-fail-run", false, None)
            .expect("journal should open");
        start_run(&journal);
        std::fs::create_dir(clean_shutdown_marker_path(&path))
            .expect("marker-path directory should be created");
        let error = journal
            .event("run_finished", json!({ "status": "success" }))
            .expect_err("a failed terminal marker must fail the operation");
        assert!(
            matches!(error, crate::JournalError::Io(_)),
            "the marker write failure must propagate as an error: {error}"
        );
        std::fs::remove_dir(clean_shutdown_marker_path(&path))
            .expect("marker-path directory should be removable");
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    fn audit_test_journal(
        case: &str,
        policy: policy::AuditPolicy,
        limits: policy::AuditLimits,
    ) -> (std::path::PathBuf, camino::Utf8PathBuf, JournalWriter) {
        let (dir, path) = marker_fail_dir(case);
        let journal = JournalWriter::create_with_policies(
            &path,
            format!("audit-{case}"),
            false,
            None,
            JournalLimits::default(),
            policy,
            limits,
        )
        .expect("journal should open");
        (dir, path, journal)
    }

    #[test]
    fn audit_policy_off_keeps_observation_records_out_of_both_streams() {
        let (dir, path, journal) = audit_test_journal(
            "off",
            policy::AuditPolicy {
                default_mode: policy::AuditMode::Off,
                classes: std::collections::BTreeMap::new(),
            },
            policy::AuditLimits::from_config(&policy::AuditConfig::default()),
        );
        journal
            .event(
                "llm_delta",
                json!({ "provider": "p", "model": "m", "index": 0, "text": "observation" }),
            )
            .expect("filtered observation record must not fail the run");
        journal
            .event(
                "run_finished",
                json!({ "status": "success", "metrics": {} }),
            )
            .expect("durable record must append");
        let durable = std::fs::read_to_string(&path).expect("journal should read");
        assert!(!durable.contains("llm_delta"));
        assert!(durable.contains("run_finished"));
        assert!(
            !super::audit_path_for(&path).exists(),
            "a policy that persists no observation record must not create the stream"
        );
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    #[test]
    fn audit_digest_replaces_the_payload_with_its_digest() {
        let (dir, path, journal) = audit_test_journal(
            "digest",
            policy::AuditPolicy {
                default_mode: policy::AuditMode::Digest,
                classes: std::collections::BTreeMap::new(),
            },
            policy::AuditLimits::from_config(&policy::AuditConfig::default()),
        );
        journal
            .event(
                "llm_delta",
                json!({ "provider": "p", "model": "m", "index": 0, "text": "super-secret" }),
            )
            .expect("digest record should append");
        journal
            .event(
                "run_finished",
                json!({ "status": "success", "metrics": {} }),
            )
            .expect("durable record must append");
        let audit = std::fs::read_to_string(super::audit_path_for(&path))
            .expect("audit stream should exist");
        assert!(audit.contains("llm_delta"));
        assert!(
            !audit.contains("super-secret"),
            "digest must not retain content"
        );
        assert!(audit.contains("sha256"));
        let durable = std::fs::read_to_string(&path).expect("journal should read");
        assert!(!durable.contains("llm_delta"));
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    #[test]
    fn queued_admission_sync_failure_propagates_from_append() {
        assert!(super::event_requires_journal_sync("run_queued"));
        assert!(super::event_requires_journal_sync("run_finished"));
        assert!(super::event_requires_journal_sync("operation_started"));
        assert!(!super::event_requires_journal_sync("run_started"));
        assert!(!super::event_requires_journal_sync("step_started"));

        let (dir, path) = marker_fail_dir("queued-sync");
        JournalWriter::create(&path, "queued-sync", false, None).expect("journal should open");
        JournalWriter::append_single_event(
            &path,
            "queued-sync",
            "run_started",
            json!({
                "generator": "sync-test@0.1.0",
                "generator_path": "sync-test",
                "contract_sha256": "abc",
                "inputs": {},
                "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
            }),
            JournalLimits::default(),
            None,
        )
        .expect("run_started should append");

        super::fail_next_journal_sync_for_test();
        let error = JournalWriter::append_single_event(
            &path,
            "queued-sync",
            "run_queued",
            json!({
                "generator": "sync-test@0.1.0",
                "generator_path": "sync-test",
                "contract_sha256": "abc",
                "inputs": {},
                "resource_hashes": [],
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
                "priority": 0,
                "parent_run_id": "parent",
            }),
            JournalLimits::default(),
            None,
        )
        .expect_err("a failed admission sync must reach the append caller");
        assert!(
            matches!(error, super::JournalError::Io(_)),
            "the injected sync failure must propagate: {error}"
        );
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    #[test]
    fn unresolved_llm_liability_sync_failure_propagates_from_append() {
        assert!(super::event_requires_journal_sync("llm_cost_unresolved"));

        let (dir, path) = marker_fail_dir("llm-liability-sync");
        JournalWriter::create(&path, "llm-liability-sync", false, None)
            .expect("journal should open");
        super::fail_next_journal_sync_for_test();
        let error = JournalWriter::append_single_event(
            &path,
            "llm-liability-sync",
            "llm_cost_unresolved",
            json!({
                "node": "llm",
                "provider": "test",
                "model": "test",
                "tokens": {
                    "input": 1,
                    "output": 0,
                    "cached_input": 0,
                    "cache_creation_input": 0,
                },
                "liability": "actual_cost_unrepresentable",
            }),
            JournalLimits::default(),
            None,
        )
        .expect_err("liability sync failure must reach the append caller");
        assert!(
            matches!(error, super::JournalError::Io(_)),
            "the injected sync failure must propagate: {error}"
        );
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    #[test]
    fn audit_limit_breach_degrades_without_failing_the_run() {
        let mut limits = policy::AuditLimits::from_config(&policy::AuditConfig::default());
        limits.max_event_count = Some(1);
        let (dir, path, journal) =
            audit_test_journal("degrade", policy::AuditPolicy::default(), limits);
        journal
            .event(
                "llm_delta",
                json!({ "provider": "p", "model": "m", "index": 0, "text": "first" }),
            )
            .expect("first observation record should append");
        journal
            .event(
                "llm_delta",
                json!({ "provider": "p", "model": "m", "index": 0, "text": "second" }),
            )
            .expect("a breach must degrade, never fail");
        journal
            .event(
                "run_finished",
                json!({ "status": "success", "metrics": {} }),
            )
            .expect("the run must still settle");
        let durable = std::fs::read_to_string(&path).expect("journal should read");
        assert!(durable.contains("audit_degraded"));
        assert!(!durable.contains("second"));
        let audit = std::fs::read_to_string(super::audit_path_for(&path))
            .expect("audit stream should exist");
        assert!(audit.contains("first"));
        assert!(!audit.contains("second"));
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    #[test]
    fn observation_repair_uses_audit_bounds_and_never_blocks_continuation() {
        let (dir, path) = marker_fail_dir("repair-boundary");
        let durable_limits = JournalLimits {
            scan_window_bytes: Some(4 * 1024),
            ..JournalLimits::default()
        };
        let audit_limits = policy::AuditLimits::from_config(&policy::AuditConfig::default());
        let audit_path = super::audit_path_for(&path);
        let started = || {
            json!({
                "generator":"test", "generator_path":"test", "contract_sha256":"abc",
                "package_sha256":null, "inputs":{}, "resource_hashes":[],
                "step_budget_baseline":api::StepBudgetBaseline::INITIAL,
                "schema_version":api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode":policy::ElapsedBudgetMode::WallClock
            })
        };
        let resumed = || {
            json!({
                "run_id":"audit-repair", "step_budget_baseline":api::StepBudgetBaseline::INITIAL
            })
        };
        let open = || {
            JournalWriter::create_with_policies(
                &path,
                "audit-repair",
                false,
                None,
                durable_limits,
                policy::AuditPolicy::default(),
                audit_limits,
            )
        };
        let journal = open().expect("journal should open");
        journal.event("run_started", started()).unwrap();
        journal
            .event(
                "llm_delta",
                json!({ "provider":"p", "model":"m", "index":0, "text":"x".repeat(70 * 1024) }),
            )
            .unwrap();
        drop(journal);

        // The 70 KiB tail exceeds the durable repair window but fits the
        // audit stream's independent scan bound.
        let length = std::fs::metadata(&audit_path).unwrap().len();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&audit_path)
            .unwrap()
            .set_len(length - 1)
            .unwrap();
        let journal = open().expect("audit tail repair must use the audit scan bound");
        assert!(std::fs::read(&audit_path).unwrap().ends_with(b"\n"));
        journal.event("run_resumed", resumed()).unwrap();

        // A directory at the observation path makes both live repair and the
        // next reopen fail, while the durable run must remain continuable.
        std::fs::remove_file(&audit_path).unwrap();
        std::fs::create_dir(&audit_path).unwrap();
        journal
            .event(
                "llm_delta",
                json!({ "provider":"p", "model":"m", "index":1, "text":"dropped" }),
            )
            .expect("audit repair failure must degrade without failing the run");
        drop(journal);

        let reopened =
            open().expect("audit-only startup repair failure must not block durable recovery");
        reopened.event("run_resumed", resumed()).unwrap();
        let durable = std::fs::read_to_string(&path).unwrap();
        assert!(durable.contains("audit_degraded"));
        assert!(durable.contains("run_resumed"));
        assert!(!durable.contains("dropped"));
        drop(reopened);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    // Unix-only: the fault needs a dangling audit symlink (privilege-free
    // to create on Unix, unlike Windows); the redaction logic under test is
    // platform-independent. Symlink fault tests stay Unix-gated by repo
    // precedent (e.g. gateway and idempotency linked-parent tests).
    #[cfg(unix)]
    #[test]
    fn audit_write_failure_redacts_custom_cause_at_emission_boundary() {
        // Boundary: a custom-source I/O failure in the audit write path must
        // degrade durably without failing the run, and the emitted
        // `audit_write_failed` record must carry its diagnostic code and
        // useful fields without the custom source text. The capture pattern
        // follows `metrics_report_failure_hides_store_path_in_cause`: the
        // synthetic sentinel proves the fixture really carries the secret,
        // then asserts redaction at the emission boundary.
        let sentinel = format!("SENTINEL_{}", uuid::Uuid::now_v7().simple());
        let (dir, path, journal) = audit_test_journal(
            "redact",
            policy::AuditPolicy {
                default_mode: policy::AuditMode::Full,
                classes: std::collections::BTreeMap::new(),
            },
            policy::AuditLimits::from_config(&policy::AuditConfig::default()),
        );
        let audit_path = super::audit_path_for(&path);
        // A real failure through the writer: a dangling audit symlink reads
        // as missing for repair/tail scans but refuses the append open, so
        // the failure lands in the `open_audit` degradation path.
        std::os::unix::fs::symlink("/nonexistent-qcg-audit-target", &audit_path)
            .expect("audit symlink should be created");
        let logs = crate::test_support::capture_warns(|| {
            journal
                .event(
                    "llm_delta",
                    json!({ "provider": "p", "model": "m", "index": 0, "text": "first" }),
                )
                .expect("an audit write failure must degrade, never fail");
            journal
                .event(
                    "run_finished",
                    json!({ "status": "success", "metrics": {} }),
                )
                .expect("the run must still settle");
        });
        assert!(
            logs.contains("audit_write_failed"),
            "diagnostic code must stay: {logs}"
        );
        assert!(
            logs.contains("open_audit"),
            "context operation must stay: {logs}"
        );
        assert!(
            logs.contains("failure_kind"),
            "failure_kind must stay: {logs}"
        );
        assert!(logs.contains("os_code"), "os_code must stay: {logs}");
        assert!(logs.contains("cause"), "cause field must stay: {logs}");
        let durable = std::fs::read_to_string(&path).expect("journal should read");
        assert!(
            durable.contains("audit_degraded"),
            "degradation must stay durable: {durable}"
        );
        // A custom-source failure through the same audit error boundary must
        // not leak its message into the emitted record.
        // `other` is `new(ErrorKind::Other, ..)` by definition: a custom
        // source with the sentinel message.
        let custom = std::io::Error::other(format!("audit sink blew up: {sentinel}"));
        assert!(
            custom.to_string().contains(&sentinel),
            "fixture must really carry the secret"
        );
        use super::WriterResult;
        let wrapped = Err::<(), std::io::Error>(custom)
            .at("append_audit", &audit_path)
            .expect_err("fixture must be an audit I/O error");
        let crate::JournalError::Io(error) = wrapped else {
            panic!("fixture must be an I/O error: {wrapped:?}");
        };
        let io = super::JournalIo::context(&error).expect("fixture must carry JournalIo context");
        assert!(
            error.to_string().contains(&sentinel),
            "fixture must carry the secret in its display: {error}"
        );
        assert_eq!(
            io.safe_cause(),
            crate::engine::io_failure_kind(std::io::ErrorKind::Other)
        );
        let logs = crate::test_support::capture_warns(|| {
            // The production emission helper itself: regressing its cause
            // expression (e.g. back to the raw source) fails this test.
            super::warn_audit_write_failed("audit-redact", &error, io);
        });
        assert!(
            logs.contains("audit_write_failed"),
            "diagnostic code must stay: {logs}"
        );
        assert!(
            logs.contains("append_audit"),
            "context operation must stay: {logs}"
        );
        assert!(
            logs.contains("failure_kind"),
            "failure_kind must stay: {logs}"
        );
        assert!(logs.contains("cause"), "cause field must stay: {logs}");
        assert!(
            logs.contains("io_error"),
            "custom source must map to its typed failure kind: {logs}"
        );
        assert!(
            !logs.contains("SENTINEL"),
            "credential text must never reach the log: {logs}"
        );
        assert!(
            !logs.contains(&sentinel),
            "planted secret value must never reach the log: {logs}"
        );
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }

    #[test]
    fn broken_metrics_index_does_not_block_terminal_append() {
        use super::metrics_index::{DIRECTORY, Lease, Marker};
        use std::fs;

        fn fold_is_readable(path: &camino::Utf8Path, terminal: &str) {
            let text = fs::read_to_string(path).expect("journal should read");
            let values: Vec<serde_json::Value> = text
                .lines()
                .map(|line| serde_json::from_str(line).expect("journal line should parse"))
                .collect();
            assert!(
                values.last().is_some_and(|last| last["t"] == terminal),
                "terminal event should be durable"
            );
            crate::RunState::fold_values(&values).expect("journal should fold");
        }

        // Writers tolerate a broken lock both without an exporter and
        // after an exporter has locked the original file. Only the latter
        // normally needs a valid pending directory.
        for case in [
            "metrics-lock",
            "metrics-replaced-lock",
            "metrics-directory",
            "metrics-slots",
            "metrics-signal",
        ] {
            let (dir, standalone) = marker_fail_dir(case);
            let root = standalone.parent().unwrap();
            let path = root.join("run/meta/journal.jsonl");
            start_run(&JournalWriter::create(&path, "run", false, None).unwrap());
            let lease = (case != "metrics-lock").then(|| Lease::acquire(root).unwrap());
            if case == "metrics-signal" {
                fs::create_dir(root.join(super::metrics_index::RECOVERY)).unwrap();
            }
            if case == "metrics-directory" {
                fs::remove_dir(root.join(DIRECTORY)).unwrap();
            } else if case == "metrics-slots" {
                for slot in ["run.staged", "run.failed"] {
                    fs::create_dir(root.join(DIRECTORY).join(slot)).unwrap();
                }
            } else {
                let lock = root.join(".otlp-metrics.lock");
                if lease.is_some() {
                    fs::rename(&lock, root.join("original.lock")).unwrap();
                }
                fs::create_dir(lock).unwrap();
            }
            JournalWriter::append_single_event(
                &path,
                "run",
                "run_finished",
                json!({"status":"success", "metrics":{}}),
                JournalLimits::default(),
                None,
            )
            .expect("metrics acquisition must not veto a terminal append");
            fold_is_readable(&path, "run_finished");
            assert_eq!(
                fs::read_to_string(path.parent().unwrap().join(super::metrics_index::FALLBACK))
                    .unwrap(),
                format!("2 {}\n", u64::MAX)
            );
            drop(lease);
            if case == "metrics-lock" {
                assert!(
                    matches!(Lease::acquire(root), Err(message) if message.starts_with("cannot open OTLP metrics store lock"))
                );
            }
            fs::remove_dir_all(dir).unwrap();
        }

        // Unreadable marker content no longer blocks the terminal append.
        // The marker stays invalid (it never claims the failed seq), so the
        // metrics reader keeps fail-closing on it instead of silently
        // omitting the event from cumulative totals.
        {
            let (dir, standalone) = marker_fail_dir("metrics-invalid");
            let root = standalone.parent().unwrap();
            let path = root.join("run/meta/journal.jsonl");
            start_run(&JournalWriter::create(&path, "run", false, None).unwrap());
            let lease = Lease::acquire(root).unwrap();
            let pending = root.join(DIRECTORY).join("run.pending");
            fs::write(&pending, "invalid").unwrap();
            JournalWriter::append_single_event(
                &path,
                "run",
                "run_finished",
                json!({"status":"success", "metrics":{}}),
                JournalLimits::default(),
                None,
            )
            .expect("an unreadable marker must not block the terminal append");
            fold_is_readable(&path, "run_finished");
            assert_eq!(
                fs::read_to_string(&pending).unwrap(),
                "invalid",
                "the failed update must not claim the missed seq"
            );
            assert!(
                Marker::new(root, "run").unwrap().read().is_err(),
                "the reader must keep fail-closing on the broken marker"
            );
            fs::remove_file(&pending).unwrap();
            drop(lease);
            fs::remove_dir_all(dir).unwrap();
        }

        // A broken staging slot leaves the old range truthful, and a later
        // success unions over the missed seq: no lost seq in the range.
        {
            let (dir, standalone) = marker_fail_dir("metrics-staged");
            let root = standalone.parent().unwrap();
            let path = root.join("run/meta/journal.jsonl");
            start_run(&JournalWriter::create(&path, "run", false, None).unwrap());
            let lease = Lease::acquire(root).unwrap();
            let interrupted =
                || json!({"reason":{"code":"interrupted","message":"test interruption"}});
            JournalWriter::append_single_event(
                &path,
                "run",
                "run_interrupted",
                interrupted(),
                JournalLimits::default(),
                None,
            )
            .expect("healthy marker update should append");
            let marker = Marker::new(root, "run").unwrap();
            assert_eq!(marker.read().unwrap(), Some(2..=2));
            let staged = root.join(DIRECTORY).join("run.staged");
            fs::create_dir(&staged).unwrap();
            JournalWriter::append_single_event(
                &path,
                "run",
                "run_interrupted",
                interrupted(),
                JournalLimits::default(),
                None,
            )
            .expect("a broken staging slot must not block the append");
            fold_is_readable(&path, "run_interrupted");
            assert_eq!(
                marker.read().unwrap(),
                Some(2..=2),
                "the failed update must not claim the missed seq"
            );
            fs::remove_dir(&staged).unwrap();
            JournalWriter::append_single_event(
                &path,
                "run",
                "run_finished",
                json!({"status":"success", "metrics":{}}),
                JournalLimits::default(),
                None,
            )
            .expect("the append should succeed after the repair");
            fold_is_readable(&path, "run_finished");
            assert_eq!(
                marker.read().unwrap(),
                Some(2..=4),
                "the repaired update must re-cover the missed seq"
            );
            drop(lease);
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn failed_terminal_marker_fails_the_batch_operation() {
        // Q2: the batch append path carries the same bar: a sealing batch
        // whose marker write fails reports the failure instead of sealing
        // silently without its shutdown claim.
        let (dir, path) = marker_fail_dir("batch");
        JournalWriter::create(&path, "marker-fail-batch", false, None)
            .expect("journal should open");
        JournalWriter::append_single_event(
            &path,
            "marker-fail-batch",
            "run_started",
            json!({
                "generator": "marker-fail@1.0.0",
                "generator_path": "marker-fail",
                "contract_sha256": "abc",
                "inputs": {},
                "resource_hashes": [],

                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
            }),
            JournalLimits::default(),
            None,
        )
        .expect("run_started should append");
        std::fs::create_dir(clean_shutdown_marker_path(&path))
            .expect("marker-path directory should be created");
        let error = JournalWriter::append_single_event(
            &path,
            "marker-fail-batch",
            "run_finished",
            json!({ "status": "success", "metrics": {} }),
            JournalLimits::default(),
            None,
        )
        .expect_err("a failed batch terminal marker must fail the operation");
        let crate::JournalError::Io(io) = error else {
            panic!("expected marker I/O failure: {error}");
        };
        let context = super::JournalIo::context(&io).unwrap();
        assert_eq!(context.operation, "write_shutdown_marker");
        assert_eq!(context.path, clean_shutdown_marker_path(&path));
        assert_eq!(io.to_string(), context.source.to_string());
        std::fs::remove_dir(clean_shutdown_marker_path(&path))
            .expect("marker-path directory should be removable");
        std::fs::remove_dir_all(&dir).expect("test dir should be removed");
    }
}
