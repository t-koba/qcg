use crate::read_store::ReadStore;
use crate::summaries::run_meta_dir;
use crate::types::{RunRecord, ServiceError};
use camino::{Utf8Path, Utf8PathBuf};
use engine::{JournalError, JournalWriter, RunState};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt as _;
use std::sync::Arc;
use steps::deterministic_registry;

mod cancel;
mod coordination;
mod fork;
mod settlement;
#[cfg(test)]
pub(crate) use cancel::request_remote_cancel;
pub(crate) use cancel::{
    CancelFailure, consume_cancel_control, control_dir, has_pending_cancel_control,
    list_pending_cancel_controls, list_pending_cancel_controls_quiet,
    request_remote_cancel_with_id,
};
pub(crate) use coordination::{
    ADMISSION_SHARDS, RunExecutionLock, RunStoreLock, bump_scan_count, change_run_membership,
    claim_run_execution_owner, init_membership_generation, is_coordination_entry,
    is_store_coordination_name, lock_run_admission, lock_run_execution, lock_run_handoff,
    lock_runs_directory, lock_runs_directory_shared, read_membership, read_run_execution_owner,
    shard_name, try_lock_existing_run_execution, try_lock_run_admission, try_lock_run_execution,
    try_lock_run_handoff,
};
#[cfg(test)]
pub(crate) use coordination::{RUN_COORDINATION_SHARD_COUNT, try_read_membership};
pub use coordination::{
    RunAdmissionLock, SnapshotLockError, StoreMaintenanceLock, try_lock_store_maintenance,
};
#[cfg(test)]
pub(crate) use fork::prepare_checkpoint_fork;
pub(crate) use fork::prepare_checkpoint_fork_prepared;
pub(crate) use settlement::{
    cancel_scan_as_journal, cancel_scan_io, cancel_scan_path, settle_confirmed_denial,
    settle_unresolved_effect,
};
#[cfg(test)]
pub(crate) use tests::inject_cleanup_remove_failure;

const FORK_ADMISSION_MARKER: &str = "fork-admission.pending";

fn fork_admission_marker(run_dir: &Utf8Path) -> Utf8PathBuf {
    run_meta_dir(run_dir).join(FORK_ADMISSION_MARKER)
}

/// A fresh fork is not a visible run until its own `run_queued` is durable.
/// Readers check this marker while preparation copies the source journal.
pub(crate) fn fork_admission_pending(run_dir: &Utf8Path) -> Result<bool, ServiceError> {
    let metadata = run_meta_dir(run_dir);
    match std::fs::symlink_metadata(&metadata) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Ok(meta) if meta.file_type().is_symlink() || !meta.is_dir() => {
            return Err(ServiceError::Invalid(format!(
                "run metadata `{metadata}` is not a plain directory"
            )));
        }
        Ok(_) => {}
        Err(error) => return Err(ServiceError::Io(error)),
    }
    let marker = fork_admission_marker(run_dir);
    match std::fs::symlink_metadata(&marker) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() => Err(ServiceError::Invalid(
            format!("fork admission marker `{marker}` is not a plain file"),
        )),
        Ok(_) => Ok(true),
        Err(error) => Err(ServiceError::Io(error)),
    }
}

pub(crate) fn mark_fork_admission_pending(run_dir: &Utf8Path) -> Result<(), ServiceError> {
    if fork_admission_pending(run_dir)? {
        return Err(ServiceError::Invalid(
            "fork admission marker already exists".into(),
        ));
    }
    let marker = fork_admission_marker(run_dir);
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&marker)?;
    file.sync_all()?;
    crate::fork_commit::sync_fork_dir(&run_meta_dir(run_dir))?;
    Ok(())
}

pub(crate) fn clear_fork_admission_pending(run_dir: &Utf8Path) -> Result<(), ServiceError> {
    if !fork_admission_pending(run_dir)? {
        return Ok(());
    }
    let _membership = change_run_membership(run_dir)?;
    let marker = fork_admission_marker(run_dir);
    std::fs::remove_file(marker)?;
    crate::fork_commit::sync_fork_dir(&run_meta_dir(run_dir))?;
    Ok(())
}

pub(crate) fn discard_pending_fork(run_dir: &Utf8Path) -> Result<(), ServiceError> {
    if fork_admission_pending(run_dir)? {
        let _ = wipe_incomplete_run_dir(run_dir)?;
    }
    Ok(())
}

pub(crate) const JOURNAL_IDENTITY_REFUSAL: &str = "run journal-identity.json is missing or invalid: pre-sidecar runs and records without valid read_bounds require offline identity conversion (docs/operations.md)";

pub(crate) fn resolve_write_bounds(
    run_dir: &Utf8Path,
    manifest: &contract::Manifest,
    limits: &policy::OperationalLimits,
) -> Result<engine::RunReadBounds, ServiceError> {
    let metadata_dir = run_meta_dir(run_dir);
    let identity_path = metadata_dir.join(engine::JOURNAL_IDENTITY_FILE);
    match std::fs::symlink_metadata(&identity_path) {
        Ok(_) => ReadStore::resolve_bounds(run_dir),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let journal_path = metadata_dir.join("journal.jsonl");
            match std::fs::symlink_metadata(&journal_path) {
                Ok(metadata) if metadata.file_type().is_file() && metadata.len() == 0 => Ok(
                    engine::RunReadBounds::from_manifest_with_operational_limits(manifest, limits)?,
                ),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(
                    engine::RunReadBounds::from_manifest_with_operational_limits(manifest, limits)?,
                ),
                Ok(_) => Err(ServiceError::Invalid(JOURNAL_IDENTITY_REFUSAL.into())),
                Err(error) => Err(ServiceError::Io(error)),
            }
        }
        Err(error) => Err(ServiceError::Io(error)),
    }
}

fn journal_target(
    record: &RunRecord,
) -> Result<(String, Utf8PathBuf, engine::RunReadBounds), ServiceError> {
    let run_id = record
        .run_dir
        .file_name()
        .ok_or_else(|| ServiceError::Invalid("run directory must have a run id".into()))?
        .to_string();
    let path = run_meta_dir(&record.run_dir).join("journal.jsonl");
    let bounds = resolve_write_bounds(
        &record.run_dir,
        &record.contract.manifest,
        &record.contract.operational_limits,
    )?;
    Ok((run_id, path, bounds))
}

/// Settle any active interval at a known service handoff. The caller holds
/// the execution lease after the prior engine task has exited; this opens the
/// journal with the run's configured limits and live event sender so the
/// durable ledger and subscribers observe the same checked recovery event.
pub(crate) fn settle_active_elapsed(record: &RunRecord) -> Result<(), ServiceError> {
    let (run_id, journal_path, limits) = journal_target(record)?;
    let journal = JournalWriter::create_with_limits(
        &journal_path,
        run_id,
        false,
        Some(record.events.clone()),
        limits,
    )
    .map_err(ServiceError::journal)?;
    engine::settle_active_elapsed(&journal, chrono::Utc::now()).map_err(|error| match error {
        engine::EngineError::Journal(error) => ServiceError::journal(error),
        other => ServiceError::invalid(other),
    })
}

pub(crate) fn write_run_event(
    record: &RunRecord,
    kind: &str,
    payload: Value,
) -> Result<(), ServiceError> {
    write_run_event_if(record, kind, payload, |_| Ok(())).map(drop)
}

/// Check-and-append variant of [`write_run_event`]: `check` observes the
/// freshly folded durable state under the journal lock, so racing peers
/// serialize and exactly one conflicting acceptance wins.
pub(crate) fn write_run_event_if(
    record: &RunRecord,
    kind: &str,
    payload: Value,
    check: impl FnOnce(&RunState) -> Result<(), JournalError>,
) -> Result<api::RunEvent, ServiceError> {
    let (run_id, journal_path, limits) = journal_target(record)?;
    JournalWriter::append_single_event_if(
        &journal_path,
        &run_id,
        kind,
        payload,
        limits,
        Some(record.events.clone()),
        check,
    )
    .map_err(|error| match error {
        JournalError::PreconditionFailed(detail) => ServiceError::PreconditionFailed(detail),
        JournalError::InvalidAnswer(detail) => ServiceError::InvalidAnswer(detail),
        error => ServiceError::journal(error),
    })
}

/// The caller holds admission ownership. Acquire execution before writing,
/// and use the journal's fresh fold to avoid a second terminal append.
pub(crate) fn try_interrupt_admission(
    run_dir: &Utf8Path,
    code: model::FailureCode,
    message: &str,
    expected_seq: Option<u64>,
) -> Result<bool, ServiceError> {
    let Some(_execution) = try_lock_existing_run_execution(run_dir)? else {
        return Ok(false);
    };
    let run_id = run_dir
        .file_name()
        .ok_or_else(|| ServiceError::invalid("run directory has no file name"))?;
    let journal = run_meta_dir(run_dir).join("journal.jsonl");
    if expected_seq.is_some() {
        // Recovery requires a durable queue and leaves a torn tail untouched
        // rather than letting the writer repair evidence from another failure.
        use std::io::{Read as _, Seek as _, SeekFrom};
        let mut file = File::open(&journal)?;
        file.seek(SeekFrom::End(-1))?;
        let mut last = [0];
        file.read_exact(&mut last)?;
        if last[0] != b'\n' {
            return Err(ServiceError::invalid(
                "fork journal has an unterminated tail",
            ));
        }
    }
    let bounds = ReadStore::resolve_bounds(run_dir)?;
    JournalWriter::append_events_with(&journal, run_id, bounds, None, |state| {
        if expected_seq.is_some_and(|seq| state.last_seq != seq) {
            return Err(JournalError::PreconditionFailed(
                "fork journal changed during recovery".into(),
            ));
        }
        Ok(if state.terminal.is_some() {
            Vec::new()
        } else {
            vec![(
                "run_interrupted",
                json!({"reason": model::FailureDetail::new(code, message)}),
            )]
        })
    })
    .map_err(ServiceError::journal)?;
    Ok(true)
}

pub(crate) fn direct_run_id(workspace: &Utf8Path) -> String {
    let digest = hex::encode(Sha256::digest(workspace.as_str().as_bytes()));
    format!("direct-{digest}")
}

/// Direct CLI journals are owned only by their original invocation, never
/// adopted by the service scheduler. A missing package alone is not enough:
/// malformed or legacy service admissions must still fail closed.
pub(crate) fn is_direct_run(run_dir: &Utf8Path, state: &engine::RunState) -> bool {
    let Some(id) = run_dir.file_name() else {
        return false;
    };
    state.package_sha256.is_none()
        && state.run_id.as_deref() == Some(id)
        && id.strip_prefix("direct-").is_some_and(|digest| {
            digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        })
}

pub(crate) fn is_regular_directory(path: &Utf8Path) -> Result<bool, ServiceError> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => Ok(metadata.file_type().is_dir()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(ServiceError::Io(error)),
    }
}

/// Refuses a symbolic link at `path`; a missing path passes only when `missing_ok`.
pub(crate) fn refuse_symlink(
    path: impl AsRef<std::path::Path>,
    missing_ok: bool,
    message: impl FnOnce() -> String,
) -> Result<(), ServiceError> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(ServiceError::Invalid(message())),
        Ok(_) => Ok(()),
        Err(error) if missing_ok && error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(ServiceError::Io(error)),
    }
}

pub(crate) fn is_regular_file(path: &Utf8Path) -> Result<bool, ServiceError> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => Ok(metadata.file_type().is_file()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(ServiceError::Io(error)),
    }
}

fn remove_run_dir_all(run_dir: &Utf8Path) -> std::io::Result<()> {
    #[cfg(test)]
    if tests::take_remove_dir_failure_for_test(run_dir) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "injected run directory removal failure",
        ));
    }
    std::fs::remove_dir_all(run_dir)
}

pub(crate) fn remove_run_directory(run_dir: &Utf8Path) -> Result<(), ServiceError> {
    let _membership = change_run_membership(run_dir)?;
    // Establish the removal first while the membership lease is held: the
    // journal stays authoritative until the directory is gone, so a failed
    // removal keeps the run — and its unconsumed metrics observations —
    // intact for retry or export.
    remove_run_dir_all(run_dir)?;
    reclaim_otlp_metrics_markers(run_dir);
    Ok(())
}

/// Reclaim this run's OTLP metrics marker slots from the store index under
/// the caller's membership lease, after the directory removal is
/// established. The lease still excludes concurrent index writers across
/// the whole mutation; reclaiming last keeps a failed removal from
/// discarding observations for a run that still exists.
///
/// Best-effort, like the journal writer's marker updates (the journal stays
/// authoritative): a sidecar failure warns with typed operator fields and
/// never fails the deletion. Absence — a never-created index
/// directory or missing slots — is success. Reader acknowledgement stays
/// safe: removing a missing file is a no-op.
fn reclaim_otlp_metrics_markers(run_dir: &Utf8Path) {
    let Some(run_id) = run_dir.file_name() else {
        return;
    };
    let runs_dir = run_dir
        .parent()
        .filter(|parent| !parent.as_str().is_empty())
        .unwrap_or(Utf8Path::new("."));
    if let Err(error) = engine::metrics_index::Marker::reclaim(runs_dir, run_id) {
        let object = runs_dir.join(engine::metrics_index::DIRECTORY);
        let error = ServiceError::Io(error);
        let (cause, failure_kind, os_code) = error.diagnostic_fields();
        tracing::warn!(
            diagnostic_code = "otlp_metrics_marker_reclaim_failed",
            operation = "remove_metrics_markers",
            object = %policy::sanitize_diagnostic_value(object.as_str()),
            run_id = %policy::sanitize_diagnostic_value(run_id),
            cause,
            failure_kind = ?failure_kind,
            os_code = ?os_code,
            "failed to reclaim OTLP metrics markers after run directory removal"
        );
    }
}

// An empty directory still counts towards the capped membership census.
fn ensure_run_directory(run_dir: &Utf8Path) -> Result<bool, ServiceError> {
    if is_regular_directory(run_dir)? {
        return Ok(false);
    }
    let _membership = change_run_membership(run_dir)?;
    match std::fs::create_dir(run_dir) {
        Ok(()) => Ok(true),
        Err(error)
            if error.kind() == std::io::ErrorKind::AlreadyExists
                && is_regular_directory(run_dir)? =>
        {
            Ok(false)
        }
        Err(error) => Err(error.into()),
    }
}

fn create_directory_if_missing(path: &Utf8Path) -> Result<(), ServiceError> {
    match std::fs::create_dir(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && path.is_dir() => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn prepare_api_run_directory(run_dir: &Utf8Path) -> Result<(), ServiceError> {
    ensure_run_directory(run_dir)?;
    create_directory_if_missing(&run_meta_dir(run_dir))?;
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(run_meta_dir(run_dir).join("journal.jsonl"))?;
    Ok(())
}

pub(crate) fn journal_is_empty(path: &Utf8Path) -> std::io::Result<bool> {
    Ok(std::fs::metadata(path)?.len() == 0)
}

/// Wipe an incomplete admission under its admission lease, keeping meta/control.
/// Cancel publication can race preparation, so never remove the whole directory.
/// Partial idempotency sidecars/blobs carry no completed admission and are removed;
/// host-cgroup evidence instead refuses the wipe until exclusively reconciled.
fn wipe_incomplete_run_dir(
    run_dir: &Utf8Path,
) -> Result<Vec<api::RunDiagnosticCause>, ServiceError> {
    use crate::summaries::run_meta_dir;
    let binding = engine::host_cgroup::binding_path(&run_meta_dir(run_dir));
    match std::fs::symlink_metadata(&binding) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
        Ok(_) => {
            return Err(ServiceError::Invalid(format!(
                "host-cgroup evidence at `{binding}`; refusing incomplete-admission wipe; reconcile/delete under exclusive ownership"
            )));
        }
    }
    let keep = run_meta_dir(run_dir).join("control");
    // Refuse linked mailboxes, including swaps; never follow them during wiping.
    refuse_symlink(&keep, true, || {
        format!("cancel control directory `{keep}` is a symlink; refusing wipe")
    })?;
    // Enumerated no-follow deletion preserves concurrent mailbox publication.
    // Recurse only into real ancestors of keep; remove links as links.
    fn wipe_except(dir: &Utf8Path, keep: &Utf8Path) -> Result<(), ServiceError> {
        if Some(dir) == keep.parent() {
            // Remove the journal before a pending marker can disappear, even when a
            // contended list falls back to an unlocked census or cleanup stops early.
            match std::fs::remove_file(dir.join("journal.jsonl")) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(ServiceError::Io(error)),
        };
        for entry in entries {
            let entry = entry.map_err(ServiceError::Io)?;
            let path = Utf8PathBuf::from_path_buf(entry.path()).map_err(|path| {
                ServiceError::Invalid(format!("run path is not UTF-8: {}", path.display()))
            })?;
            if path == keep {
                // Revalidate against swaps since the outer probe.
                match std::fs::symlink_metadata(&path) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        return Err(ServiceError::Invalid(format!(
                            "cancel control directory `{keep}` became a symlink; refusing wipe"
                        )));
                    }
                    Ok(_) => continue,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(ServiceError::Io(error)),
                }
            }
            // Vanished entries are races; other inspection failures must surface.
            let is_real_dir = match std::fs::symlink_metadata(&path) {
                Ok(metadata) => metadata.is_dir(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(ServiceError::Io(error)),
            };
            if is_real_dir && keep.starts_with(&path) {
                wipe_except(&path, keep)?;
            } else if is_real_dir {
                std::fs::remove_dir_all(&path)?;
            } else {
                std::fs::remove_file(&path)?;
            }
        }
        Ok(())
    }
    let _membership = change_run_membership(run_dir)?;
    wipe_except(run_dir, &keep)?;
    // Remove only empty directories; concurrent mailbox publication survives.
    // No-follow probing must not mistake a linked mailbox for absence.
    let keep_missing = match std::fs::symlink_metadata(&keep) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Ok(_) => false,
        Err(error) => return Err(ServiceError::Io(error)),
    };
    let mut cleanup_failures = Vec::new();
    if keep_missing {
        // Cleanup failure leaves an adoptable directory; warn without losing
        // the mailbox. Failures are classified by typed `io::ErrorKind` into
        // static per-site categories and returned for the per-run diagnostic
        // state; cleanup, result, and settlement semantics are unchanged.
        // `NotFound` means already gone: not a failure, no diagnostic.
        let meta = run_meta_dir(run_dir);
        if let Some(cause) = try_remove_empty_dir(&meta, true, run_dir) {
            cleanup_failures.push(cause);
        }
        if let Some(cause) = try_remove_empty_dir(run_dir, false, run_dir) {
            cleanup_failures.push(cause);
        }
    }
    Ok(cleanup_failures)
}

/// Static classification for empty-directory removal failures at the
/// stale-incomplete wipe site. `NotFound` means already gone: not a failure,
/// so no diagnostic. Every other kind maps to a fixed per-site category.
/// The typed cause feeds the bearer-protected diagnostics endpoint; the
/// local operator log carries the same code plus the operation, site, host
/// paths, and safe OS cause below (never error displays or secrets).
pub(crate) fn cleanup_remove_cause(
    is_meta: bool,
    kind: std::io::ErrorKind,
) -> Option<api::RunDiagnosticCause> {
    use api::RunDiagnosticCause::*;
    if kind == std::io::ErrorKind::NotFound {
        return None;
    }
    if is_meta {
        match kind {
            std::io::ErrorKind::DirectoryNotEmpty => Some(AdmissionMetaCleanupNotEmpty),
            std::io::ErrorKind::PermissionDenied => Some(AdmissionMetaCleanupDenied),
            _ => Some(AdmissionMetaCleanupFailed),
        }
    } else {
        match kind {
            std::io::ErrorKind::DirectoryNotEmpty => Some(AdmissionRunCleanupNotEmpty),
            std::io::ErrorKind::PermissionDenied => Some(AdmissionRunCleanupDenied),
            _ => Some(AdmissionRunCleanupFailed),
        }
    }
}

fn cleanup_remove_diagnostic_code(cause: api::RunDiagnosticCause) -> &'static str {
    use api::RunDiagnosticCause::*;
    match cause {
        AdmissionMetaCleanupNotEmpty => "admission_meta_cleanup_not_empty",
        AdmissionMetaCleanupDenied => "admission_meta_cleanup_denied",
        AdmissionMetaCleanupFailed => "admission_meta_cleanup_failed",
        AdmissionRunCleanupNotEmpty => "admission_run_cleanup_not_empty",
        AdmissionRunCleanupDenied => "admission_run_cleanup_denied",
        AdmissionRunCleanupFailed => "admission_run_cleanup_failed",
        _ => "admission_cleanup_incomplete",
    }
}

/// Attempts to remove one empty directory at the wipe site, returning the
/// static failure cause when the typed removal fails. `NotFound` is already
/// clean: no warn, no diagnostic. All other failures warn locally with the
/// stable diagnostic code plus actionable context (operation, site, sanitized
/// host paths, readable OS cause) and return their fixed category for the
/// bearer-protected diagnostics endpoint. No secret, URL, or
/// generator-controlled text ever reaches logs, journals, events,
/// or responses: only the fixed code, operation/site labels, sanitized host
/// paths, the readable `cause` (OS error display, never a path), the safe
/// `ErrorKind` label, and the numeric OS code.
pub(crate) fn try_remove_empty_dir(
    path: &Utf8Path,
    is_meta: bool,
    run_dir: &Utf8Path,
) -> Option<api::RunDiagnosticCause> {
    // Local-operator context: fixed operation/site labels plus the sanitized
    // affected host paths identify the wipe target; `cause` carries the readable
    // OS error display (or "injected" for the test-only fault) while
    // `failure_kind` + `os_code` carry the typed OS cause. The stable
    // `diagnostic_code` stays for alerting; journals, events, responses,
    // and the diagnostics endpoint carry only the typed cause.
    let site: &'static str = if is_meta { "meta" } else { "run" };
    #[cfg(test)]
    if let Some(kind) = tests::take_cleanup_remove_failure(run_dir, is_meta) {
        if let Some(cause) = cleanup_remove_cause(is_meta, kind) {
            let os_code: Option<i32> = None;
            tracing::warn!(
                diagnostic_code = cleanup_remove_diagnostic_code(cause),
                operation = "admission_cleanup_remove_empty_dir",
                site = site,
                path = %policy::sanitize_diagnostic_value(path.as_str()),
                run_dir = %policy::sanitize_diagnostic_value(run_dir.as_str()),
                cause = "injected",
                failure_kind = ?kind,
                os_code = ?os_code,
                "incomplete wipe left an empty directory"
            );
            return Some(cause);
        }
        return None;
    }
    match std::fs::remove_dir(path.as_std_path()) {
        Ok(()) => None,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            let kind = error.kind();
            let os_code = error.raw_os_error();
            if let Some(cause) = cleanup_remove_cause(is_meta, kind) {
                tracing::warn!(
                    diagnostic_code = cleanup_remove_diagnostic_code(cause),
                    operation = "admission_cleanup_remove_empty_dir",
                    site = site,
                    path = %policy::sanitize_diagnostic_value(path.as_str()),
                    run_dir = %policy::sanitize_diagnostic_value(run_dir.as_str()),
                    cause = %error,
                    failure_kind = ?kind,
                    os_code = ?os_code,
                    "incomplete wipe left an empty directory"
                );
                Some(cause)
            } else {
                None
            }
        }
    }
}

/// Reusable admission snapshot: events, seed/queue inputs and one state fold.
pub(crate) struct AdoptSnapshot {
    pub(crate) adopted: bool,
    pub(crate) events: Vec<Value>,
    pub(crate) state: Option<RunState>,
    /// Static cleanup evidence observed while building this snapshot: the
    /// wiped-contents cause plus any typed empty-directory removal failure
    /// causes from the same wipe site. The fresh record admitted from this
    /// snapshot retains the causes in memory, so cleanup evidence needs no
    /// global or unbounded state.
    pub(crate) cleanup: Vec<api::RunDiagnosticCause>,
}

impl AdoptSnapshot {
    fn empty() -> Self {
        Self {
            adopted: false,
            events: Vec::new(),
            state: None,
            cleanup: Vec::new(),
        }
    }

    /// Empty snapshot that still carries stale-cleanup evidence: admission
    /// wiped a stale incomplete run's contents while preserving the cancel
    /// mailbox (empty directories are removed only when the mailbox is
    /// already gone). `cleanup_failures` carries the typed removal-failure
    /// causes observed at that same wipe site, if any.
    fn cleaned(cleanup_failures: Vec<api::RunDiagnosticCause>) -> Self {
        let mut cleanup = Vec::with_capacity(1 + cleanup_failures.len());
        cleanup.push(api::RunDiagnosticCause::AdmissionStaleIncompleteWiped);
        for cause in cleanup_failures {
            if !cleanup.contains(&cause) {
                cleanup.push(cause);
            }
        }
        Self {
            adopted: false,
            events: Vec::new(),
            state: None,
            cleanup,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
}

/// Adopt only the reserved identity with its own run_queued after all run_forked
/// events. Copied fork history is not completed admission. Partial preparation
/// is wiped with its cancel mailbox preserved; foreign identities fail closed.
pub(crate) fn try_adopt_run_dir_with_snapshot(
    run_dir: &Utf8Path,
    run_id: &str,
) -> Result<AdoptSnapshot, ServiceError> {
    use crate::summaries::{read_events_from_meta, run_meta_dir};
    // Single attempt (E03): every caller holds the per-run admission lock,
    // which serializes prepare/wipe/adopt for one run id, so no concurrent
    // admission can complete a journal while this probe runs.
    match std::fs::symlink_metadata(run_dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(AdoptSnapshot::empty());
        }
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
            return Err(ServiceError::Invalid(
                "run directory is not a plain directory; refusing adoption".into(),
            ));
        }
        Ok(_) => {}
        Err(error) => return Err(ServiceError::Io(error)),
    }
    let metadata_dir = run_meta_dir(run_dir);
    match std::fs::symlink_metadata(&metadata_dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // Incomplete preparation: preserve the cancel mailbox.
            let cleanup_failures = wipe_incomplete_run_dir(run_dir)?;
            return Ok(AdoptSnapshot::cleaned(cleanup_failures));
        }
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
            return Err(ServiceError::Invalid(
                "run metadata is not a plain directory; refusing adoption".into(),
            ));
        }
        Ok(_) => {}
        Err(error) => return Err(ServiceError::Io(error)),
    }
    let journal_path = metadata_dir.join("journal.jsonl");
    // No-follow metadata suffices under admission ownership.
    match std::fs::symlink_metadata(&journal_path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // Incomplete preparation: preserve the cancel mailbox.
            let cleanup_failures = wipe_incomplete_run_dir(run_dir)?;
            return Ok(AdoptSnapshot::cleaned(cleanup_failures));
        }
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(ServiceError::Invalid(format!(
                "run journal `{journal_path}` is a symlink; refusing adoption"
            )));
        }
        Ok(metadata) if metadata.len() == 0 => {
            // Empty preparation: preserve the cancel mailbox.
            let cleanup_failures = wipe_incomplete_run_dir(run_dir)?;
            return Ok(AdoptSnapshot::cleaned(cleanup_failures));
        }
        Ok(_) => {}
        Err(error) => return Err(ServiceError::Io(error)),
    }
    let admission_pending = fork_admission_pending(run_dir)?;
    if admission_pending {
        // Fork admission copies its pinned package before appending the child
        // `run_queued`. A marker with no package is therefore incomplete;
        // clean it without resolving journal limits from missing state.
        let package_dir = crate::run_package::package_dir(run_dir);
        match std::fs::symlink_metadata(&package_dir) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let cleanup_failures = wipe_incomplete_run_dir(run_dir)?;
                return Ok(AdoptSnapshot::cleaned(cleanup_failures));
            }
            Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
                return Err(ServiceError::Invalid(
                    "fork generator package is not a plain directory; refusing adoption".into(),
                ));
            }
            Ok(_) => {}
            Err(error) => return Err(ServiceError::Io(error)),
        }
    }
    // Reuse one read for folding and admission identity.
    let events = read_events_from_meta(&run_meta_dir(run_dir))?;
    let state = if admission_pending {
        RunState::fold_admission_values(&events)
    } else {
        RunState::fold_values(&events)
    }
    .map_err(ServiceError::invalid)?;
    let (admitted, cleanup_failures) = check_run_admission(run_dir, run_id, &events, &state)?;
    if !admitted {
        // The refusal path wiped a stale incomplete run's contents (see
        // `check_run_admission`); carry that cleanup evidence so the fresh
        // record admitted from this snapshot retains it in memory.
        return Ok(AdoptSnapshot::cleaned(cleanup_failures));
    }
    Ok(AdoptSnapshot {
        adopted: true,
        events,
        state: Some(state),
        cleanup: Vec::new(),
    })
}

/// Check a single admission snapshot under the per-run admission lease.
/// Callers must verify plain run/meta directories before permitting cleanup.
/// Recovery applies this gate to forks only: ordinary crash recovery retains
/// its existing handling of journals without a service admission marker.
pub(crate) fn check_run_admission(
    run_dir: &Utf8Path,
    run_id: &str,
    events: &[Value],
    state: &RunState,
) -> Result<(bool, Vec<api::RunDiagnosticCause>), ServiceError> {
    match state.run_id.as_deref() {
        Some(existing) if existing == run_id => {}
        Some(_) => {
            return Err(ServiceError::Invalid(format!(
                "run directory for `{run_id}` holds a different run; refusing adoption"
            )));
        }
        None => {
            return Err(ServiceError::Invalid(format!(
                "run `{run_id}` journal has no initialization event; refusing adoption"
            )));
        }
    }
    // Only an admission after the last fork marker completes this run.
    let last_fork_seq = events
        .iter()
        .filter(|event| event.get("t").and_then(Value::as_str) == Some("run_forked"))
        .filter_map(|event| event.get("seq").and_then(Value::as_u64))
        .max();
    let pending_marker = fork_admission_pending(run_dir)?;
    let initialized = (!pending_marker || last_fork_seq.is_some())
        && events.iter().any(|event| {
            event.get("t").and_then(Value::as_str) == Some("run_queued")
                && event.get("run_id").and_then(Value::as_str) == Some(run_id)
                && last_fork_seq.is_none_or(|fork_seq| {
                    event
                        .get("seq")
                        .and_then(Value::as_u64)
                        .is_some_and(|seq| seq > fork_seq)
                })
        });
    if !initialized {
        if let Some(fork_seq) = last_fork_seq {
            // Preparation writes the fork marker, then either an ordinary
            // state patch or a typed reset overlay (never both) before
            // admission. Any other post-marker record may represent execution
            // or effects, so preserve it and refuse cleanup.
            let reset_bound = events
                .iter()
                .rev()
                .find(|event| event["t"] == "run_forked" && event["seq"].as_u64() == Some(fork_seq))
                .and_then(|fork| fork.get("binding"))
                .and_then(|binding| binding.get("reset_candidate_sha256"))
                .is_some();
            let mut state_patched = false;
            let mut overlay_seen = false;
            for event in events
                .iter()
                .filter(|event| event["seq"].as_u64().is_some_and(|seq| seq > fork_seq))
            {
                match event["t"].as_str() {
                    Some("state_patched") if !reset_bound && !state_patched && !overlay_seen => {
                        state_patched = true;
                    }
                    Some("child_reset_overlay") if reset_bound && !overlay_seen => {
                        overlay_seen = true;
                    }
                    _ => {
                        return Err(ServiceError::Invalid(format!(
                            "incomplete fork `{run_id}` has unexpected post-marker history; refusing cleanup"
                        )));
                    }
                }
            }
        }
        // Under admission ownership, non-admission writers cannot change this verdict.
        let cleanup_failures = wipe_incomplete_run_dir(run_dir)?;
        return Ok((false, cleanup_failures));
    }
    crate::fork_commit::verify(run_dir, run_id, events)?;
    // A crash after the child's queue append but before marker removal leaves
    // a complete, adoptable run. Clear visibility only after validating the
    // same admission snapshot under the per-run lock.
    if pending_marker {
        clear_fork_admission_pending(run_dir)?;
    }
    Ok((true, Vec::new()))
}

/// Flush a directory entry after publication. Unix pins O_DIRECTORY |
/// O_NOFOLLOW; non-Unix is a no-op (weaker power-loss durability). Non-Unix
/// mailbox operations require trusted writers because pathname races remain.
/// Shared with idempotency storage to keep platform behavior in one place.
#[cfg(unix)]
pub fn sync_dir_entry(dir: &Utf8Path) -> std::io::Result<()> {
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(dir)?
        .sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
pub fn sync_dir_entry(_dir: &Utf8Path) -> std::io::Result<()> {
    Ok(())
}

/// Direct and service executions use the same lease, including retention and
/// deletion. Admission fences creation against removal of the lock directory.
pub(crate) fn lock_direct_run(metadata_dir: &Utf8Path) -> Result<RunExecutionLock, ServiceError> {
    let run_dir = metadata_dir.parent().expect("direct metadata has a parent");
    try_lock_run_execution(run_dir)?.ok_or_else(|| {
        ServiceError::Invalid(format!(
            "output metadata `{metadata_dir}` is already active in another qcg run"
        ))
    })
}

pub fn direct_run_meta_dir(workspace: &Utf8Path) -> Utf8PathBuf {
    let run_id = direct_run_id(workspace);
    workspace
        .parent()
        .unwrap_or_else(|| Utf8Path::new("."))
        .join(".data/runs")
        .join(&run_id)
        .join("meta")
}

/// Best-effort warning when a direct execution uses a different runs
/// directory that is owned by a live server. Cross-process runs coordinate
/// only through provider quotas; the server's `max_active_runs` does not apply
/// here. The service's own store is excluded, even when addressed through an
/// alias, because its lock is already known to this execution.
pub(crate) fn warn_if_shared_runs_dir_owned(
    workspace: &Utf8Path,
    service_runs_dir: &Utf8Path,
) -> bool {
    let runs_dir = workspace
        .parent()
        .unwrap_or_else(|| Utf8Path::new("."))
        .join(".data/runs");
    if same_existing_directory(&runs_dir, service_runs_dir) {
        return false;
    }
    let lock_path = runs_dir.join(".service.lock");
    let lock_file = match OpenOptions::new().read(true).write(true).open(&lock_path) {
        Ok(lock_file) => lock_file,
        Err(_) => return false,
    };
    match lock_file.try_lock() {
        Ok(_) => false,
        Err(std::fs::TryLockError::WouldBlock) => {
            tracing::warn!(
                diagnostic_code = "direct_runs_directory_owned",
                operation = "check_shared_runs_directory",
                object = %policy::sanitize_diagnostic_value(lock_path.as_str()),
                cause = "would_block",
                "runs directory is owned by a running server; direct execution bypasses its max_active_runs limit"
            );
            true
        }
        Err(std::fs::TryLockError::Error(_)) => false,
    }
}

fn same_existing_directory(left: &Utf8Path, right: &Utf8Path) -> bool {
    if left == right {
        return true;
    }
    matches!(
        (
            std::fs::canonicalize(left.as_std_path()),
            std::fs::canonicalize(right.as_std_path()),
        ),
        (Ok(left), Ok(right)) if left == right
    )
}

/// Builds the full application step registry over an already-resolved runtime.
/// The registry uses the same operational limits as the runtime's contracts.
pub fn app_registry(runtime: Arc<llm::LlmRuntime>) -> engine::StepRegistry {
    let mut registry = steps::deterministic_registry_with_mcp_and_operational_limits(
        Arc::new(runtime.mcp.clone()),
        runtime.operational_limits,
    );
    llm_steps::register_llm_steps(&mut registry, runtime);
    #[cfg(feature = "test-probe")]
    registry.register(steps::test_probe::RecoverProbeStep);
    registry
}

/// Resolves the registry's `[operational_limits]` as an explicit value.
/// Missing registry paths resolve to shipped defaults; an existing regular
/// registry file must parse and validate.
pub fn resolve_operational_limits(
    providers_path: Option<&Utf8Path>,
) -> Result<policy::OperationalLimits, ServiceError> {
    llm::LlmRouter::resolve_operational_limits(providers_path)
        .map_err(|error| ServiceError::Invalid(error.to_string()))
}

/// Resolves the standalone subscription OIDC inputs for `qcg auth`. Missing
/// registry means shipped defaults; a present but invalid section refuses the
/// operation through the registry's strict parser.
pub fn subscription_auth_config(
    providers_path: Option<&Utf8Path>,
) -> Result<policy::SubscriptionAuthConfig, ServiceError> {
    llm::LlmRouter::subscription_auth_config(providers_path)
        .map_err(|error| ServiceError::Invalid(error.to_string()))
}

/// Loads the authoritative provider registry (or built-ins when none is
/// configured) as one shared runtime with the default container timeouts.
pub fn load_llm_runtime(
    providers_path: Option<&Utf8Path>,
) -> Result<Arc<llm::LlmRuntime>, ServiceError> {
    load_llm_runtime_with_container_timeouts(providers_path, policy::ContainerTimeouts::default())
}

/// Loads the authoritative provider registry (or built-ins when none is
/// configured) and freezes its MCP container timeouts into the runtime.
pub fn load_llm_runtime_with_container_timeouts(
    providers_path: Option<&Utf8Path>,
    timeouts: policy::ContainerTimeouts,
) -> Result<Arc<llm::LlmRuntime>, ServiceError> {
    let mut runtime = match llm::LlmRouter::load_optional(providers_path) {
        Ok(Some(router)) => router.into_runtime(),
        Ok(None) => llm::LlmRuntime::builtins(),
        Err(error) => return Err(ServiceError::Invalid(error.to_string())),
    };
    runtime.mcp = runtime.mcp.with_container_timeouts(timeouts);
    Ok(Arc::new(runtime))
}

/// Assembles the full application step registry, resolving the LLM runtime
/// from an explicit providers path or the standard search locations.
pub fn app_registry_with_providers(
    providers_path: Option<&Utf8Path>,
) -> Result<engine::StepRegistry, ServiceError> {
    Ok(app_registry(load_llm_runtime(providers_path)?))
}

pub fn built_in_step_param_schemas() -> BTreeMap<String, Value> {
    let mut registry = deterministic_registry();
    llm_steps::register_fake_llm_steps(&mut registry);
    registry.params_schemas()
}

pub fn step_param_schemas_markdown() -> Result<String, ServiceError> {
    let mut markdown = String::new();
    for (step_type, schema) in built_in_step_param_schemas() {
        markdown.push_str("### `");
        markdown.push_str(&step_type);
        markdown.push_str("`\n\n```json\n");
        markdown.push_str(&serde_json::to_string_pretty(&schema)?);
        markdown.push_str("\n```\n\n");
    }
    Ok(markdown)
}

#[cfg(test)]
mod tests;
