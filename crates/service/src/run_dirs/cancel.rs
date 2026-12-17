#[cfg(not(unix))]
use super::refuse_symlink;
use super::{
    cancel_scan_io, cancel_scan_path, create_directory_if_missing, ensure_run_directory,
    sync_dir_entry,
};
use crate::summaries::run_meta_dir;
use crate::types::ServiceError;
use camino::{Utf8Path, Utf8PathBuf};
#[cfg(test)]
use engine::JournalLimits;
use engine::{JournalError, JournalWriter};
use serde_json::{Value, json};
use std::fs::File;
use std::io::Write as _;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt as _;
#[cfg(unix)]
use std::os::unix::io::{AsRawFd as _, FromRawFd as _};

/// Durable cross-process cancel mailbox. Peers never append
/// `user_cancel_requested` directly while an owner may be running; they
/// record a control file and the owner converts it to a single journal
/// event under its own writer (A01/A02). Control files carry a stable
/// `operation_id` so duplicate deliveries collapse to one journal event.
pub(crate) fn control_dir(run_dir: &Utf8Path) -> Utf8PathBuf {
    crate::summaries::run_meta_dir(run_dir).join("control")
}

/// Age after which an unconfirmed publish temp is considered abandoned.
/// A live publisher's temp is fresh, so the scanner side never touches it.
const CANCEL_TMP_TTL: std::time::Duration = std::time::Duration::from_secs(60);

/// Pin the mailbox inode with O_DIRECTORY | O_NOFOLLOW; staging and Linux
/// publication use directory-relative names to resist pathname swaps.
#[cfg(unix)]
pub(super) fn open_control_dir_pinned(dir: &Utf8Path) -> Result<File, ServiceError> {
    create_directory_if_missing(dir)?;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(dir)
        .map_err(ServiceError::Io)
}

/// Create an owner-only, no-follow temp relative to the pin; EEXIST retries.
#[cfg(unix)]
fn create_cancel_temp_at(dir_fd: &File, name: &str) -> Result<File, ServiceError> {
    let owned = std::ffi::CString::new(name)
        .map_err(|_| ServiceError::Invalid("cancel staging name contains a NUL byte".into()))?;
    // SAFETY: dir_fd is an open directory fd and `owned` is valid.
    let raw = unsafe {
        libc::openat(
            dir_fd.as_raw_fd(),
            owned.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            0o600 as libc::mode_t as libc::c_uint,
        )
    };
    if raw < 0 {
        return Err(ServiceError::Io(std::io::Error::last_os_error()));
    }
    // SAFETY: `raw` is a freshly opened owned fd.
    Ok(unsafe { File::from_raw_fd(raw) })
}

/// Unlink relative to the pin; callers surface cleanup failures.
#[cfg(unix)]
fn remove_cancel_temp_at(dir_fd: &File, name: &str) -> std::io::Result<()> {
    let Ok(owned) = std::ffi::CString::new(name) else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "cancel staging name contains a NUL byte",
        ));
    };
    // SAFETY: dir_fd is an open directory fd and `owned` is valid.
    let rc = unsafe { libc::unlinkat(dir_fd.as_raw_fd(), owned.as_ptr(), 0) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Safe log cause for a failed staging cleanup. Only a direct OS error has
/// a fixed strerror display safe to log; a custom error may embed paths or
/// secrets, so it maps to its typed failure kind instead. Kind text plus the
/// numeric code mirrors the `io_cause` redaction rule at the API boundary:
/// never arbitrary error text.
fn cancel_cleanup_cause(cleanup: &std::io::Error) -> String {
    if cleanup.raw_os_error().is_some() {
        format!("{cleanup}")
    } else {
        format!("{:?}", cleanup.kind())
    }
}

/// Best-effort staging-temp reclaim for the Linux `publish_cancel_control`:
/// unlinks `tmp_name` relative to the pinned directory. An `ENOENT` (already
/// reclaimed, e.g. by the concurrent reaper) is silent success, matching
/// `discard_staging` in crates/files: the goal state is "temp gone", and only
/// a surviving temp needs attention. Any other failure warns with the typed
/// `cancel_control_staging_cleanup_failed` diagnostic and never replaces the
/// caller's primary result. `cause` carries the safe removal failure while
/// `trigger` names the publish site that gave up the temp so each path
/// stays distinguishable.
#[cfg(target_os = "linux")]
fn cleanup_cancel_staging_at(
    dir_fd: &File,
    temporary: &Utf8Path,
    tmp_name: &str,
    trigger: &'static str,
) {
    if let Err(cleanup) = remove_cancel_temp_at(dir_fd, tmp_name)
        && cleanup.kind() != std::io::ErrorKind::NotFound
    {
        let cause = cancel_cleanup_cause(&cleanup);
        let failure_kind = cleanup.kind();
        let os_code = cleanup.raw_os_error();
        tracing::warn!(
            diagnostic_code = "cancel_control_staging_cleanup_failed",
            operation = "cancel_publish_staging_cleanup",
            object = %policy::sanitize_diagnostic_value(temporary.as_str()),
            cause = %cause,
            trigger = trigger,
            failure_kind = ?failure_kind,
            os_code = ?os_code,
            "failed to clean cancel staging temp"
        );
    }
}

/// Portable counterpart of `cleanup_cancel_staging_at` for the non-Linux
/// `publish_cancel_control`: removes the staging path directly. Same silent
/// `ENOENT` rule, same typed diagnostic, same never-replaces-primary-result
/// contract; only the removal primitive differs.
#[cfg(not(target_os = "linux"))]
fn cleanup_cancel_staging(temporary: &Utf8Path, trigger: &'static str) {
    if let Err(cleanup) = std::fs::remove_file(temporary)
        && cleanup.kind() != std::io::ErrorKind::NotFound
    {
        let cause = cancel_cleanup_cause(&cleanup);
        let failure_kind = cleanup.kind();
        let os_code = cleanup.raw_os_error();
        tracing::warn!(
            diagnostic_code = "cancel_control_staging_cleanup_failed",
            operation = "cancel_publish_staging_cleanup",
            object = %policy::sanitize_diagnostic_value(temporary.as_str()),
            cause = %cause,
            trigger = trigger,
            failure_kind = ?failure_kind,
            os_code = ?os_code,
            "failed to clean cancel staging temp"
        );
    }
}

// Acceptance appends and mailbox publication share a lock, not an object.
#[derive(Debug, thiserror::Error)]
pub(crate) enum CancelFailure {
    #[error(transparent)]
    Control(#[from] ServiceError),
    #[error(transparent)]
    Journal(#[from] JournalError),
}

#[cfg(test)]
pub(crate) fn request_remote_cancel(
    run_dir: &Utf8Path,
    run_id: &str,
    requester: &str,
    limits: JournalLimits,
) -> Result<String, CancelFailure> {
    let operation_id = uuid::Uuid::now_v7().to_string();
    request_remote_cancel_with_id(
        run_dir,
        run_id,
        requester,
        &operation_id,
        engine::RunReadBounds::from(limits),
        None,
        false,
    )?;
    Ok(operation_id)
}

/// Returns true only for the first publication; retries preserve original attribution.
pub(crate) fn request_remote_cancel_with_id(
    run_dir: &Utf8Path,
    run_id: &str,
    requester: &str,
    operation_id: &str,
    bounds: impl Into<engine::RunReadBounds>,
    event_sender: Option<tokio::sync::broadcast::Sender<api::RunEvent>>,
    journal_acceptance: bool,
) -> Result<bool, CancelFailure> {
    if !uuid::Uuid::parse_str(operation_id).is_ok_and(|id| id.to_string() == operation_id) {
        return Err(ServiceError::Invalid("invalid cancel operation identity".into()).into());
    }
    let bounds = bounds.into();
    let dir = control_dir(run_dir);
    ensure_run_directory(run_dir)?;
    create_directory_if_missing(&run_meta_dir(run_dir))?;
    // Unix pins staging, publication, and retry reads to one directory inode.
    #[cfg(unix)]
    let control_fd = open_control_dir_pinned(&dir)?;
    #[cfg(not(unix))]
    {
        create_directory_if_missing(&dir)?;
        // Creation accepts an existing directory: refuse a symlinked mailbox.
        refuse_symlink(&dir, false, || {
            format!("cancel control directory `{dir}` is a symlink; refusing publish")
        })?;
        // Non-Unix pathname races require trusted concurrent writers.
    }
    let mut attempts = 0;
    let (temporary, path, mut file) = loop {
        if attempts >= 3 {
            return Err(ServiceError::Invalid(
                "cancel staging collided repeatedly; refusing to overwrite".into(),
            )
            .into());
        }
        attempts += 1;
        let temporary = dir.join(format!(".cancel-{}.tmp", uuid::Uuid::now_v7()));
        let open_result = {
            #[cfg(unix)]
            {
                let tmp_name = temporary
                    .file_name()
                    .ok_or_else(|| ServiceError::Invalid("cancel staging has no file name".into()))?
                    .to_string();
                create_cancel_temp_at(&control_fd, &tmp_name)
            }
            #[cfg(not(unix))]
            {
                let file = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&temporary);
                // Recheck after open; non-Unix retains a pathname race.
                match file {
                    Ok(file) => match std::fs::symlink_metadata(&temporary) {
                        Ok(meta) if meta.file_type().is_symlink() => {
                            let _ = std::fs::remove_file(&temporary);
                            Err(ServiceError::Invalid(format!(
                                "cancel staging `{temporary}` is a symlink; refusing publish"
                            )))
                        }
                        Ok(_) => Ok(file),
                        Err(error) => {
                            let _ = std::fs::remove_file(&temporary);
                            Err(ServiceError::Io(error))
                        }
                    },
                    Err(error) => Err(ServiceError::Io(error)),
                }
            }
        };
        match open_result {
            Ok(file) => {
                let path = dir.join(format!("cancel-{operation_id}.json"));
                break (temporary, path, file);
            }
            Err(ServiceError::Io(error)) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                let failure_kind = error.kind();
                let os_code = error.raw_os_error();
                tracing::warn!(
                    diagnostic_code = "cancel_control_staging_collision",
                    operation = "cancel_stage_temp",
                    object = %policy::sanitize_diagnostic_value(temporary.as_str()),
                    cause = %error,
                    failure_kind = ?failure_kind,
                    os_code = ?os_code,
                    "cancel staging collision; retrying with a fresh id"
                );
                continue;
            }
            Err(error) => return Err(error.into()),
        }
    };
    let payload = serde_json::json!({
        "op": "cancel",
        "operation_id": operation_id,
        "run_id": run_id,
        "requester": requester,
        "ts": chrono::Utc::now().to_rfc3339(),
    });
    let bytes = serde_json::to_vec(&payload).map_err(ServiceError::from)?;
    // Hold the stage lock through sync and publication to exclude reaping.
    let cleanup_unpublished = |temporary: &Utf8Path| {
        #[cfg(unix)]
        {
            if let Some(name) = temporary.file_name()
                && let Err(cleanup) = remove_cancel_temp_at(&control_fd, name)
                && cleanup.kind() != std::io::ErrorKind::NotFound
            {
                let failure_kind = cleanup.kind();
                let os_code = cleanup.raw_os_error();
                tracing::warn!(
                    diagnostic_code = "cancel_control_temp_cleanup_failed",
                    operation = "cancel_cleanup_unpublished_temp",
                    object = %policy::sanitize_diagnostic_value(temporary.as_str()),
                    cause = %cleanup,
                    failure_kind = ?failure_kind,
                    os_code = ?os_code,
                    "failed to clean unpublished cancel temp"
                );
            }
        }
        #[cfg(not(unix))]
        {
            if let Err(cleanup) = std::fs::remove_file(temporary) {
                let failure_kind = cleanup.kind();
                let os_code = cleanup.raw_os_error();
                tracing::warn!(
                    diagnostic_code = "cancel_control_temp_cleanup_failed",
                    operation = "cancel_cleanup_unpublished_temp",
                    object = %policy::sanitize_diagnostic_value(temporary.as_str()),
                    cause = %cleanup,
                    failure_kind = ?failure_kind,
                    os_code = ?os_code,
                    "failed to clean unpublished cancel temp"
                );
            }
        }
    };
    if let Err(error) = file.lock() {
        cleanup_unpublished(&temporary);
        return Err(ServiceError::Io(error).into());
    }
    // Sync mtime under lock so incomplete staging is never fresh-looking.
    if let Err(error) = file
        .set_modified(std::time::SystemTime::now())
        .and_then(|()| file.sync_all())
    {
        cleanup_unpublished(&temporary);
        return Err(ServiceError::Io(error).into());
    }
    {
        if let Err(error) = file.write_all(&bytes).and_then(|()| file.sync_all()) {
            cleanup_unpublished(&temporary);
            return Err(ServiceError::Io(error).into());
        }
    }
    let mut published = None;
    let path_journal = run_meta_dir(run_dir).join("journal.jsonl");
    // Stage outside the journal lock; serialize publication and acceptance with denials.
    let checked = JournalWriter::append_events_with(
        &path_journal,
        run_id,
        bounds,
        event_sender,
        |state| {
            if state.confirmations.values().any(|approved| !approved) {
                return Err(JournalError::PreconditionFailed(
                    "accepted denial must be reconciled before cancellation".into(),
                ));
            }
            if journal_acceptance && state.terminal.is_some() {
                return Err(JournalError::PreconditionFailed(
                    "run is already terminal".into(),
                ));
            }
            #[cfg(target_os = "linux")]
            let publication = publish_cancel_control(&control_fd, &temporary, &path, &file);
            #[cfg(not(target_os = "linux"))]
            let publication = publish_cancel_control(&dir, &temporary, &path, &file);
            let mut event_requester = requester.to_owned();
            let valid = match publication {
                Ok(()) => {
                    published = Some(Ok(true));
                    true
                }
                Err(ServiceError::Io(error))
                    if error.kind() == std::io::ErrorKind::AlreadyExists =>
                {
                    match matching_cancel_control(
                        #[cfg(not(unix))]
                        &dir,
                        #[cfg(unix)]
                        &control_fd,
                        run_id,
                        operation_id,
                    ) {
                        Ok(Some(original_requester)) => {
                            if !original_requester.is_empty() {
                                event_requester = original_requester;
                            }
                            published = Some(Ok(false));
                            true
                        }
                        Ok(None) => {
                            published = Some(Err(ServiceError::Invalid(
                                "cancel control vanished during retry".into(),
                            )));
                            false
                        }
                        Err(error) => {
                            published = Some(Err(error));
                            false
                        }
                    }
                }
                Err(error) => {
                    published = Some(Err(error));
                    false
                }
            };
            Ok(
                if journal_acceptance && valid && !state.cancel_operations.contains(operation_id) {
                    vec![(
                        "user_cancel_requested",
                        json!({ "run_id": run_id, "operation_id": operation_id, "requester": event_requester }),
                    )]
                } else {
                    Vec::new()
                },
            )
        },
    );
    if let Err(error) = checked {
        cleanup_unpublished(&temporary);
        return Err(error.into());
    }
    let newly_published = published.expect("publication selected under journal lock")?;
    if !newly_published {
        return Ok(false);
    }
    // Directory-sync failure cannot revoke an already published control.
    if let Err(error) = sync_dir_entry(&dir) {
        let failure_kind = error.kind();
        let os_code = error.raw_os_error();
        tracing::warn!(
            diagnostic_code = "cancel_control_directory_sync_failed",
            operation = "cancel_publish_directory_sync",
            object = %policy::sanitize_diagnostic_value(dir.as_str()),
            cause = %error,
            failure_kind = ?failure_kind,
            os_code = ?os_code,
            "cancel control published but directory sync failed"
        );
    }
    Ok(true)
}

/// Bounded mailbox identity check; Unix pins the directory, unlike non-Unix.
fn matching_cancel_control(
    #[cfg(not(unix))] dir: &Utf8Path,
    #[cfg(unix)] control_fd: &File,
    run_id: &str,
    operation_id: &str,
) -> Result<Option<String>, ServiceError> {
    if operation_id.is_empty() || operation_id.contains(['/', '\\', '\0']) {
        return Err(ServiceError::Invalid(
            "invalid cancel operation identity".into(),
        ));
    }
    let name = format!("cancel-{operation_id}.json");
    #[cfg(unix)]
    let existing = {
        let name = std::ffi::CString::new(name).unwrap();
        // SAFETY: pinned directory and generated single-leaf name.
        let fd = unsafe {
            libc::openat(
                control_fd.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::NotFound {
                return Ok(None);
            }
            return Err(ServiceError::Io(error));
        }
        // SAFETY: fd is a newly opened owned descriptor.
        unsafe { File::from_raw_fd(fd) }
    };
    #[cfg(not(unix))]
    let existing = {
        let path = dir.join(name);
        let metadata = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(ServiceError::Io(error)),
        };
        if !metadata.is_file() || metadata.file_type().is_symlink() {
            return Err(ServiceError::Invalid("invalid cancel control file".into()));
        }
        let file = File::open(&path)?;
        if std::fs::symlink_metadata(&path)?.file_type().is_symlink() {
            return Err(ServiceError::Invalid("cancel control is a symlink".into()));
        }
        file
    };
    use std::io::Read as _;
    let metadata = existing.metadata()?;
    if !metadata.is_file() || metadata.len() > 64 * 1024 {
        return Err(ServiceError::Invalid(
            "invalid existing cancel control".into(),
        ));
    }
    let mut bytes = Vec::new();
    existing.take(64 * 1024 + 1).read_to_end(&mut bytes)?;
    let control: Value = serde_json::from_slice(&bytes)?;
    if bytes.len() > 64 * 1024
        || control["op"] != "cancel"
        || control["run_id"] != run_id
        || control["operation_id"] != operation_id
    {
        return Err(ServiceError::Invalid(
            "cancel control identity mismatch".into(),
        ));
    }
    Ok(Some(
        control["requester"].as_str().unwrap_or_default().to_owned(),
    ))
}

/// No-overwrite publication holds the stage lock across rename/link. Payload
/// sync precedes publication; directory sync follows. Failures remove the temp;
/// AlreadyExists requires identity validation, never overwrite.
#[cfg(target_os = "linux")]
pub(super) fn publish_cancel_control(
    dir_fd: &File,
    temporary: &Utf8Path,
    path: &Utf8Path,
    _stage_lock: &File,
) -> Result<(), ServiceError> {
    {
        // Only leaf names may be resolved relative to the pinned fd.
        let Some(tmp_name) = temporary.file_name() else {
            cleanup_cancel_staging_at(dir_fd, temporary, "", "no_temp_name");
            return Err(ServiceError::Invalid(
                "cancel staging has no file name".into(),
            ));
        };
        let tmp = std::ffi::CString::new(tmp_name.as_bytes())
            .map_err(|_| ServiceError::Invalid("cancel control path contains a NUL byte".into()))?;
        let Some(dst_name) = path.file_name() else {
            cleanup_cancel_staging_at(dir_fd, temporary, tmp_name, "no_dest_name");
            return Err(ServiceError::Invalid(
                "cancel control has no file name".into(),
            ));
        };
        let dst = std::ffi::CString::new(dst_name.as_bytes())
            .map_err(|_| ServiceError::Invalid("cancel control path contains a NUL byte".into()))?;
        // SAFETY: fds and CStrings are valid for the call.
        let rc = unsafe {
            libc::renameat2(
                dir_fd.as_raw_fd(),
                tmp.as_ptr(),
                dir_fd.as_raw_fd(),
                dst.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        if rc != 0 {
            let error = std::io::Error::last_os_error();
            let cause = if error.kind() == std::io::ErrorKind::AlreadyExists
                || error.raw_os_error() == Some(libc::EEXIST)
            {
                "overwrite_refused"
            } else {
                "rename_failed"
            };
            cleanup_cancel_staging_at(dir_fd, temporary, tmp_name, cause);
            if error.kind() == std::io::ErrorKind::AlreadyExists
                || error.raw_os_error() == Some(libc::EEXIST)
            {
                return Err(ServiceError::Io(std::io::ErrorKind::AlreadyExists.into()));
            }
            return Err(ServiceError::Io(error));
        }
        Ok(())
    }
}
#[cfg(not(target_os = "linux"))]
pub(super) fn publish_cancel_control(
    _dir: &Utf8Path,
    temporary: &Utf8Path,
    path: &Utf8Path,
    _stage_lock: &File,
) -> Result<(), ServiceError> {
    {
        // Portable no-overwrite publication: link then unlink the staging name.
        match std::fs::symlink_metadata(temporary) {
            Ok(meta) if meta.file_type().is_symlink() => {
                cleanup_cancel_staging(temporary, "symlink_refused");
                return Err(ServiceError::Invalid(format!(
                    "cancel staging `{temporary}` is a symlink; refusing publish"
                )));
            }
            Ok(_) => {}
            Err(error) => {
                cleanup_cancel_staging(temporary, "stage_probe_failed");
                return Err(ServiceError::Io(error));
            }
        }
        // Probe for diagnostics; the no-overwrite link remains authoritative.
        match std::fs::symlink_metadata(path) {
            Ok(_) => {
                if let Err(cleanup) = std::fs::remove_file(temporary) {
                    let cause = cancel_cleanup_cause(&cleanup);
                    let failure_kind = cleanup.kind();
                    let os_code = cleanup.raw_os_error();
                    tracing::warn!(
                        diagnostic_code = "cancel_control_staging_cleanup_failed",
                        operation = "cancel_publish_staging_cleanup",
                        object = %policy::sanitize_diagnostic_value(temporary.as_str()),
                        cause = %cause,
                        trigger = "overwrite_refused",
                        failure_kind = ?failure_kind,
                        os_code = ?os_code,
                        "failed to clean cancel staging after overwrite refusal"
                    );
                }
                return Err(ServiceError::Io(std::io::ErrorKind::AlreadyExists.into()));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                if let Err(cleanup) = std::fs::remove_file(temporary) {
                    let cause = cancel_cleanup_cause(&cleanup);
                    let failure_kind = cleanup.kind();
                    let os_code = cleanup.raw_os_error();
                    tracing::warn!(
                        diagnostic_code = "cancel_control_staging_cleanup_failed",
                        operation = "cancel_publish_staging_cleanup",
                        object = %policy::sanitize_diagnostic_value(temporary.as_str()),
                        cause = %cause,
                        trigger = "probe_failed",
                        failure_kind = ?failure_kind,
                        os_code = ?os_code,
                        "failed to clean cancel staging after probe failure"
                    );
                }
                return Err(ServiceError::Io(error));
            }
        }
        match std::fs::hard_link(temporary, path) {
            Ok(()) => {
                // Already published: failed staging cleanup must not refuse it.
                if let Err(cleanup) = std::fs::remove_file(temporary) {
                    let cause = cancel_cleanup_cause(&cleanup);
                    let failure_kind = cleanup.kind();
                    let os_code = cleanup.raw_os_error();
                    tracing::warn!(
                        diagnostic_code = "cancel_control_stage_unlink_failed",
                        operation = "cancel_publish_stage_unlink",
                        object = %policy::sanitize_diagnostic_value(temporary.as_str()),
                        cause = %cause,
                        trigger = "published",
                        failure_kind = ?failure_kind,
                        os_code = ?os_code,
                        "published cancel control but failed to unlink staging temp"
                    );
                }
                Ok(())
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                if let Err(cleanup) = std::fs::remove_file(temporary) {
                    let cause = cancel_cleanup_cause(&cleanup);
                    let failure_kind = cleanup.kind();
                    let os_code = cleanup.raw_os_error();
                    tracing::warn!(
                        diagnostic_code = "cancel_control_staging_cleanup_failed",
                        operation = "cancel_publish_staging_cleanup",
                        object = %policy::sanitize_diagnostic_value(temporary.as_str()),
                        cause = %cause,
                        trigger = "overwrite_refused",
                        failure_kind = ?failure_kind,
                        os_code = ?os_code,
                        "failed to clean cancel staging after overwrite refusal"
                    );
                }
                Err(ServiceError::Io(std::io::ErrorKind::AlreadyExists.into()))
            }
            Err(error) => {
                if let Err(cleanup) = std::fs::remove_file(temporary) {
                    let cause = cancel_cleanup_cause(&cleanup);
                    let failure_kind = cleanup.kind();
                    let os_code = cleanup.raw_os_error();
                    tracing::warn!(
                        diagnostic_code = "cancel_control_temp_cleanup_failed",
                        operation = "cancel_publish_temp_cleanup",
                        object = %policy::sanitize_diagnostic_value(temporary.as_str()),
                        cause = %cause,
                        trigger = "link_failed",
                        failure_kind = ?failure_kind,
                        os_code = ?os_code,
                        "failed to clean unpublished cancel temp after link failure"
                    );
                }
                Err(ServiceError::Io(error))
            }
        }
    }
}

/// Reap temps only when stale AND proven idle: the age check handles crashed
/// publishers and the lock probe protects live ones even under clock skew.
/// Symlink metadata avoids following links; the drain shares this predicate.
fn cancel_temp_is_stale(meta: &std::fs::Metadata, now: std::time::SystemTime) -> bool {
    match meta.modified() {
        Ok(modified) => now
            .duration_since(modified)
            .ok()
            .is_some_and(|age| age >= CANCEL_TMP_TTL),
        // An unknown mtime fails closed toward reclamation: it counts as
        // stale, but removal still requires a proven-unlocked probe below,
        // and a temp whose liveness cannot be determined is never deleted
        // (E01).
        Err(_) => true,
    }
}

/// Liveness of one cancel temp: live (lock-held by a publisher), proven
/// idle, or undeterminable. Only a proven-idle temp may be reaped; any lock
/// or open *error* (as opposed to clean contention or clean acquisition)
/// yields `Unknown` and the temp is skipped, never reaped and never
/// declared live (E01).
enum CancelTempLiveness {
    Live,
    Reapable,
    Unknown,
}

/// Lock probe shared by the standalone sweep and the drain-path inline
/// reap: a live publisher holds the exclusive lock for its whole stage,
/// including publication (E01).
fn probe_cancel_temp_liveness(path: &std::path::Path) -> CancelTempLiveness {
    #[cfg(unix)]
    {
        let file = match std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
        {
            Ok(file) => file,
            // A vanished temp races a concurrent drain; there is nothing to
            // prove, so skip instead of reaping or declaring (E01).
            // Any other open error (permissions, I/O) is undeterminable:
            // skip, never declare (E01).
            Err(_) => return CancelTempLiveness::Unknown,
        };
        match file.try_lock() {
            // Acquired: no publisher holds it. The guard drops here and
            // releases immediately; the temp is stale by the caller's age
            // gate, so no live publisher can be staging it.
            Ok(()) => CancelTempLiveness::Reapable,
            Err(std::fs::TryLockError::WouldBlock) => CancelTempLiveness::Live,
            // A lock *error* (as opposed to contention) is undeterminable:
            // skip so neither a live publisher is reaped nor a dead temp
            // is declared live (E01).
            Err(std::fs::TryLockError::Error(_)) => CancelTempLiveness::Unknown,
        }
    }
    // Non-Unix has no O_NOFOLLOW: re-probe symlink_metadata after the
    // open decision window and treat any link as foreign. A residual
    // pathname race remains; untrusted concurrent writers are
    // unsupported on non-Unix (E01).
    #[cfg(not(unix))]
    {
        if std::fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_symlink()) {
            return CancelTempLiveness::Unknown;
        }
        let file = match std::fs::File::open(path) {
            Ok(file) => file,
            Err(_) => return CancelTempLiveness::Unknown,
        };
        if std::fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_symlink()) {
            return CancelTempLiveness::Unknown;
        }
        match file.try_lock() {
            Ok(()) => CancelTempLiveness::Reapable,
            Err(std::fs::TryLockError::WouldBlock) => CancelTempLiveness::Live,
            Err(std::fs::TryLockError::Error(_)) => CancelTempLiveness::Unknown,
        }
    }
}

/// Byte-exact cancel-temp name match shared by the standalone sweep and the
/// drain-path inline reap (E01). On Unix the match runs on raw bytes so a
/// non-UTF8 temp name is classified exactly like a UTF8 one instead of
/// being skipped by a lossy conversion; on non-Unix only valid UTF-8 names
/// can match. Both paths converge through this one predicate.
fn is_cancel_temp_name(name: &std::ffi::OsStr) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt as _;
        let bytes = name.as_bytes();
        bytes.starts_with(b".cancel-") && bytes.ends_with(b".tmp")
    }
    #[cfg(not(unix))]
    {
        name.to_str()
            .is_some_and(|name| name.starts_with(".cancel-") && name.ends_with(".tmp"))
    }
}

/// The ONE shared temp-reap implementation used by both the test-only
/// standalone sweep and the drain-path inline reclamation (E01): identical
/// symlink handling (remove the link itself, never follow), identical
/// non-file handling (remove via `remove_dir`/`remove_file` after the
/// symlink check), and identical stale-plus-proven-idle gating. `meta` is
/// the single `symlink_metadata` probe the caller already took: no second
/// stat runs on the same path.
fn reap_cancel_temp_entry(path: &std::path::Path, meta: &std::fs::Metadata) {
    // Never follow a symlink: remove the link itself without opening its
    // target, so a lock probe can never reach foreign bytes (E01).
    let object = policy::sanitize_diagnostic_value(&path.to_string_lossy());
    if meta.file_type().is_symlink() {
        if let Err(error) = std::fs::remove_file(path) {
            let failure_kind = error.kind();
            let os_code = error.raw_os_error();
            tracing::warn!(
                diagnostic_code = "cancel_temp_reap_failed",
                operation = "cancel_temp_reap",
                object = %object,
                cause = "symlink",
                failure_kind = ?failure_kind,
                os_code = ?os_code,
                "failed to reap symlinked cancel temp"
            );
        }
        return;
    }
    if !meta.is_file() {
        // A directory (or other non-file) squatting on a temp name can
        // never become a control: remove it so it neither leaks nor blocks
        // a future temp, and report failures (E01).
        let cause = if meta.is_dir() {
            "directory"
        } else {
            "non_file"
        };
        tracing::warn!(
            diagnostic_code = "cancel_temp_non_file_entry",
            operation = "cancel_temp_reap",
            object = %object,
            cause = cause,
            "removing non-file cancel temp"
        );
        let removed = if meta.is_dir() {
            std::fs::remove_dir(path)
        } else {
            std::fs::remove_file(path)
        };
        if let Err(error) = removed {
            let failure_kind = error.kind();
            let os_code = error.raw_os_error();
            tracing::warn!(
                diagnostic_code = "cancel_temp_reap_failed",
                operation = "cancel_temp_reap",
                object = %object,
                cause = cause,
                failure_kind = ?failure_kind,
                os_code = ?os_code,
                "failed to reap non-file cancel temp"
            );
        }
        return;
    }
    if !cancel_temp_is_stale(meta, std::time::SystemTime::now()) {
        return;
    }
    match probe_cancel_temp_liveness(path) {
        CancelTempLiveness::Live | CancelTempLiveness::Unknown => {}
        CancelTempLiveness::Reapable => {
            if let Err(error) = std::fs::remove_file(path) {
                let failure_kind = error.kind();
                let os_code = error.raw_os_error();
                tracing::warn!(
                    diagnostic_code = "cancel_temp_reap_failed",
                    operation = "cancel_temp_reap",
                    object = %object,
                    cause = "stale",
                    failure_kind = ?failure_kind,
                    os_code = ?os_code,
                    "failed to reap stale cancel temp"
                );
            }
        }
    }
}

/// Shared symlink-safe removal for foreign (non-temp) controls: the same
/// no-follow rule as the temp core above, so every mailbox removal
/// converges through one no-follow discipline (E01). Symlinks are removed
/// as links, directories via `remove_dir`, files via `remove_file`; failures
/// warn with the same shape as the temp core.
fn reap_foreign_control_entry(
    path: &std::path::Path,
    meta: &std::fs::Metadata,
    reason: &'static str,
) {
    let object = policy::sanitize_diagnostic_value(&path.to_string_lossy());
    tracing::warn!(
        diagnostic_code = "foreign_cancel_control_reap",
        operation = "cancel_foreign_control_reap",
        object = %object,
        cause = reason,
        "removing foreign cancel control"
    );
    let removed = if meta.file_type().is_symlink() {
        std::fs::remove_file(path)
    } else if meta.is_dir() {
        std::fs::remove_dir(path)
    } else {
        std::fs::remove_file(path)
    };
    if let Err(error) = removed {
        let failure_kind = error.kind();
        let os_code = error.raw_os_error();
        tracing::warn!(
            diagnostic_code = "foreign_cancel_control_reap_failed",
            operation = "cancel_foreign_control_reap",
            object = %object,
            cause = reason,
            failure_kind = ?failure_kind,
            os_code = ?os_code,
            "failed to remove foreign cancel control"
        );
    }
}

/// Well-formed pending cancel controls as `(operation_id, descriptor)`.
/// Malformed or unparseable files are reaped with a warning instead of
/// leaking forever; they can never journal. Oversize removals only affect
/// foreign damage: legitimate controls are a few hundred bytes against a
/// 64 KiB bound, so no legitimate request is lost by the cap (E01).
/// Content/name mismatches are planted damage: a writer with control-dir
/// write permission can already unlink directly, so reaping grants no new
/// destructive capability (E01). Scan and read failures are
/// errors, never an empty mailbox: callers must not mistake a failed scan
/// for "no cancel requested" (A02).
pub(crate) fn list_pending_cancel_controls(
    run_dir: &Utf8Path,
) -> Result<Vec<(String, Value)>, ServiceError> {
    scan_pending_cancel_controls(run_dir, true)
}

/// Quiet mailbox scan for journal-locked denial settlement: the settlement
/// owner emits the single failure diagnostic with the typed scan target, so
/// this path never warns on failure itself. Reap warnings for foreign damage
/// are unchanged; only failure returns go quiet.
pub(crate) fn list_pending_cancel_controls_quiet(
    run_dir: &Utf8Path,
) -> Result<Vec<(String, Value)>, ServiceError> {
    scan_pending_cancel_controls(run_dir, false)
}

fn scan_pending_cancel_controls(
    run_dir: &Utf8Path,
    report_scan_failure: bool,
) -> Result<Vec<(String, Value)>, ServiceError> {
    let dir = control_dir(run_dir);
    // One scan reaps abandoned staging temps and lists controls. Refuse a
    // symlinked directory, matching no-follow publication/consumption.
    match std::fs::symlink_metadata(&dir) {
        Ok(meta) if meta.file_type().is_symlink() => {
            if report_scan_failure {
                tracing::warn!(
                    diagnostic_code = "cancel_control_directory_symlink",
                    operation = "cancel_scan_directory",
                    object = %policy::sanitize_diagnostic_value(dir.as_str()),
                    cause = "symlink",
                    "cancel control directory is a symlink; failing scan"
                );
            }
            return Err(ServiceError::Invalid(format!(
                "cancel control directory `{dir}` is a symlink; refusing scan"
            )));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            if report_scan_failure {
                let failure_kind = error.kind();
                let os_code = error.raw_os_error();
                tracing::warn!(
                    diagnostic_code = "cancel_control_scan_failed",
                    operation = "cancel_scan_directory",
                    object = %policy::sanitize_diagnostic_value(dir.as_str()),
                    cause = %error,
                    failure_kind = ?failure_kind,
                    os_code = ?os_code,
                    "cancel control scan failed"
                );
            }
            return Err(cancel_scan_io("cancel_scan_directory", &dir, error));
        }
    }
    let unreadable = |path: &std::path::Path, error: std::io::Error| {
        if report_scan_failure {
            let failure_kind = error.kind();
            let os_code = error.raw_os_error();
            tracing::warn!(
                diagnostic_code = "cancel_control_unreadable",
                operation = "cancel_scan_control",
                object = %policy::sanitize_diagnostic_value(&path.to_string_lossy()),
                cause = %error,
                failure_kind = ?failure_kind,
                os_code = ?os_code,
                "cancel control unreadable; failing scan"
            );
        }
        cancel_scan_io("cancel_scan_control", &cancel_scan_path(path, &dir), error)
    };
    let mut pending = Vec::new();
    // Bind controls to the containing run directory, never an empty fallback.
    let Some(expected_run_id) = run_dir.file_name() else {
        return Err(ServiceError::Invalid(format!(
            "run directory `{run_dir}` has no file name; refusing cancel scan"
        )));
    };
    let expected_run_id = expected_run_id.to_string();
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(pending),
        Err(error) => {
            if report_scan_failure {
                let failure_kind = error.kind();
                let os_code = error.raw_os_error();
                tracing::warn!(
                    diagnostic_code = "cancel_control_scan_failed",
                    operation = "cancel_scan_directory",
                    object = %policy::sanitize_diagnostic_value(dir.as_str()),
                    cause = %error,
                    failure_kind = ?failure_kind,
                    os_code = ?os_code,
                    "cancel control scan failed"
                );
            }
            return Err(cancel_scan_io("cancel_scan_directory", &dir, error));
        }
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                // A directory iteration error hides entries; fail the scan
                // so the caller retries instead of draining a partial view.
                if report_scan_failure {
                    let failure_kind = error.kind();
                    let os_code = error.raw_os_error();
                    tracing::warn!(
                        diagnostic_code = "cancel_control_scan_failed",
                        operation = "cancel_scan_entries",
                        object = %policy::sanitize_diagnostic_value(dir.as_str()),
                        cause = %error,
                        failure_kind = ?failure_kind,
                        os_code = ?os_code,
                        "cancel control scan failed"
                    );
                }
                return Err(cancel_scan_io("cancel_scan_entries", &dir, error));
            }
        };
        let path = entry.path();
        // Inspect without following links; disappearance is a racing drain,
        // while other inspection errors fail the entire scan closed.
        let meta = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(unreadable(&path, error)),
        };
        // Classify temps byte-exactly before UTF-8 conversion. All scan cleanup
        // uses the shared reapers and their symlink/age/lock discipline.
        if is_cancel_temp_name(entry.file_name().as_os_str()) {
            // Inline stale-temp reap through the ONE shared core also used
            // by the standalone sweep, without a second directory scan
            // (E01). Temps are never honored, however complete they look:
            // only a published rename is a request, so a torn write can
            // never be listed.
            reap_cancel_temp_entry(&path, &meta);
            continue;
        }
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            // Non-UTF8 non-temp names can never be a legitimate control
            // (our names are UUID hex): reap through the shared foreign
            // core so one planted file cannot wedge the mailbox, and never
            // honor it (E01).
            reap_foreign_control_entry(&path, &meta, "non_utf8_name");
            continue;
        };
        if meta.file_type().is_symlink() {
            reap_foreign_control_entry(&path, &meta, "symlink");
            continue;
        }
        if !meta.is_file() {
            // Non-file entries under a control name can never journal and
            // would otherwise linger unreported: remove and report (E01).
            reap_foreign_control_entry(&path, &meta, "non_file");
            continue;
        }
        if !name.starts_with("cancel-") || !name.ends_with(".json") {
            // Unknown names are left for forward compatibility: a future
            // control kind must not be reaped as damage. Proven-malicious
            // shapes (symlinks, non-UTF8, non-files, oversize, unparseable,
            // misnamed) are reaped above; unknown regular names stay.
            continue;
        }
        // Read errors fail the scan: the file is retained and the next
        // drain retries. Only proven-unparseable content is reaped, since
        // it can never journal. Reads are bounded: our own controls are a
        // few hundred bytes, so anything larger is foreign damage, not a
        // cancel request.
        const MAX_CONTROL_FILE_BYTES: u64 = 64 * 1024;
        let mut bytes = Vec::new();
        // Opened `O_NOFOLLOW` on Unix so a symlink swapped in after the
        // metadata probe above cannot redirect the read outside the
        // control directory. The name/content binding below remains the
        // real defense: only a control whose file name, `op`, `run_id`,
        // and `operation_id` all agree is honored (E01). Non-Unix has no
        // `O_NOFOLLOW`: re-probe `symlink_metadata` after open and fail
        // closed on any link; a residual pathname race remains and
        // untrusted concurrent writers are unsupported there (E01).
        #[cfg(unix)]
        let open_result = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path);
        #[cfg(not(unix))]
        let open_result = std::fs::File::open(&path);
        match open_result {
            Ok(file) => {
                #[cfg(not(unix))]
                {
                    match std::fs::symlink_metadata(&path) {
                        Ok(meta) if meta.file_type().is_symlink() => {
                            if report_scan_failure {
                                tracing::warn!(
                                    diagnostic_code = "cancel_control_open_symlink",
                                    operation = "cancel_open_control",
                                    object = %policy::sanitize_diagnostic_value(&path.to_string_lossy()),
                                    cause = "symlink",
                                    "cancel control became a symlink during open; failing scan"
                                );
                            }
                            return Err(ServiceError::Invalid(format!(
                                "cancel control `{}` changed to a symlink during scan",
                                path.display()
                            )));
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                            // Consumed by a racing drain between the probe
                            // and the open: skip, not a scan failure (E01).
                            continue;
                        }
                        Err(error) => {
                            if report_scan_failure {
                                let failure_kind = error.kind();
                                let os_code = error.raw_os_error();
                                tracing::warn!(
                                    diagnostic_code = "cancel_control_unreadable",
                                    operation = "cancel_open_control",
                                    object = %policy::sanitize_diagnostic_value(&path.to_string_lossy()),
                                    cause = %error,
                                    failure_kind = ?failure_kind,
                                    os_code = ?os_code,
                                    "cancel control unreadable; failing scan"
                                );
                            }
                            return Err(cancel_scan_io(
                                "cancel_open_control",
                                &cancel_scan_path(&path, &dir),
                                error,
                            ));
                        }
                        _ => {}
                    }
                }
                use std::io::Read as _;
                if let Err(error) = file
                    .take(MAX_CONTROL_FILE_BYTES.saturating_add(1))
                    .read_to_end(&mut bytes)
                {
                    // A control consumed by a racing drain reads as gone:
                    // skip instead of failing the whole mailbox (E01). Any
                    // other read failure still fails the scan so a
                    // partially observed mailbox is never mistaken for
                    // clean.
                    if error.kind() == std::io::ErrorKind::NotFound {
                        continue;
                    }
                    return Err(unreadable(&path, error));
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                // A control consumed by a racing drain between the metadata
                // probe and the open is gone: skip it instead of failing the
                // whole mailbox (E01).
                continue;
            }
            Err(error) => return Err(unreadable(&path, error)),
        }
        if bytes.len() as u64 > MAX_CONTROL_FILE_BYTES {
            reap_foreign_control_entry(&path, &meta, "oversize");
            continue;
        }
        let value: Value = match serde_json::from_slice(&bytes) {
            Ok(value) => value,
            Err(_) => {
                tracing::warn!(
                    diagnostic_code = "cancel_control_unparseable_reap",
                    operation = "cancel_parse_control",
                    object = %policy::sanitize_diagnostic_value(&path.to_string_lossy()),
                    cause = "unparseable",
                    "removing unparseable cancel control"
                );
                // Reap through the shared foreign core (no-follow): an
                // unparseable file can never journal, so it is foreign
                // damage by construction (E01). Re-stat without a stale
                // fallback: a racing drain that consumed the file reads as
                // gone and skips, faithful to the observation (E01). Any
                // other re-stat failure fails the scan like every other
                // unreadable control above.
                let reap_meta = match std::fs::symlink_metadata(&path) {
                    Ok(reap_meta) => reap_meta,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(unreadable(&path, error)),
                };
                reap_foreign_control_entry(&path, &reap_meta, "unparseable");
                continue;
            }
        };
        // A control is only honored for the run directory that holds
        // it: a foreign `op` or `run_id` is planted damage, never a
        // cancellation (E01).
        let valid = matches!(value.get("op").and_then(Value::as_str), Some("cancel"))
            && value.get("run_id").and_then(Value::as_str) == Some(expected_run_id.as_str());
        match value.get("operation_id").and_then(Value::as_str) {
            Some(operation_id) if !operation_id.is_empty() && valid => {
                // The file name must name the operation it carries: a
                // `cancel-evil.json` holding `operation_id=legit` is
                // planted damage that must neither consume `legit` nor
                // journal a cancel (E01).
                let expected_name = format!("cancel-{operation_id}.json");
                if name != expected_name {
                    reap_foreign_control_entry(&path, &meta, "name_mismatch");
                    continue;
                }
                pending.push((operation_id.to_string(), value));
            }
            _ => {
                reap_foreign_control_entry(&path, &meta, "identity_mismatch");
            }
        }
    }
    // Operation ids are UUIDv7, so lexicographic order approximates
    // publication order but is not exact within the same millisecond, when
    // only the random tail differs. Draining oldest-first keeps the journal
    // causally ordered well enough without trusting file mtimes.
    pending.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(pending)
}

/// Removes only matching evidence; malformed or unrelated controls stay put.
/// Unix reads and unlinks use one no-follow directory pin. Service publishers
/// never overwrite controls, so racing drains/retries are idempotent. Success
/// covers process crashes, not power-loss durability after sync failure.
pub(crate) fn consume_cancel_control(run_dir: &Utf8Path, operation_id: &str) -> bool {
    let dir = control_dir(run_dir);
    let result = (|| -> Result<(), ServiceError> {
        #[cfg(unix)]
        let control_fd = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(&dir)?;
        #[cfg(not(unix))]
        if std::fs::symlink_metadata(&dir)?.file_type().is_symlink() {
            return Err(ServiceError::Invalid(
                "cancel control directory is a symlink".into(),
            ));
        }
        let run_id = run_dir
            .file_name()
            .ok_or_else(|| ServiceError::Invalid("run directory must have a run id".into()))?;
        if matching_cancel_control(
            #[cfg(not(unix))]
            &dir,
            #[cfg(unix)]
            &control_fd,
            run_id,
            operation_id,
        )?
        .is_none()
        {
            return Ok(());
        }
        #[cfg(unix)]
        remove_cancel_temp_at(&control_fd, &format!("cancel-{operation_id}.json"))?;
        #[cfg(not(unix))]
        std::fs::remove_file(dir.join(format!("cancel-{operation_id}.json")))?;
        #[cfg(unix)]
        let sync = control_fd.sync_all();
        #[cfg(not(unix))]
        let sync = sync_dir_entry(&dir);
        if let Err(error) = sync {
            let failure_kind = error.kind();
            let os_code = error.raw_os_error();
            tracing::warn!(
                diagnostic_code = "cancel_control_consume_sync_failed",
                operation = "cancel_consume_directory_sync",
                object = %policy::sanitize_diagnostic_value(dir.as_str()),
                cause = %error,
                failure_kind = ?failure_kind,
                os_code = ?os_code,
                "consumed cancel control but directory sync failed"
            );
        }
        Ok(())
    })();
    match result {
        Ok(()) => true,
        Err(ServiceError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(error) => {
            match &error {
                ServiceError::Io(io) => {
                    let failure_kind = io.kind();
                    let os_code = engine::JournalIo::os_code(io);
                    tracing::warn!(
                        diagnostic_code = "cancel_control_consumption_failed",
                        operation = "cancel_consume_control",
                        object = %policy::sanitize_diagnostic_value(dir.as_str()),
                        operation_id = %policy::sanitize_diagnostic_value(operation_id),
                        cause = %io,
                        failure_kind = ?failure_kind,
                        os_code = ?os_code,
                        "cancel control retained: consumption failed"
                    );
                }
                _ => {
                    tracing::warn!(
                        diagnostic_code = "cancel_control_consumption_failed",
                        operation = "cancel_consume_control",
                        object = %policy::sanitize_diagnostic_value(dir.as_str()),
                        operation_id = %policy::sanitize_diagnostic_value(operation_id),
                        cause = "invalid",
                        "cancel control retained: consumption failed"
                    );
                }
            }
            false
        }
    }
}

pub(crate) fn has_pending_cancel_control(run_dir: &Utf8Path) -> bool {
    match list_pending_cancel_controls(run_dir) {
        Ok(pending) => !pending.is_empty(),
        // Fail closed: an unscannable mailbox may hold a cancel request.
        Err(error) => {
            match &error {
                ServiceError::Io(io) => {
                    let failure_kind = io.kind();
                    let os_code = io.raw_os_error();
                    tracing::warn!(
                        diagnostic_code = "cancel_control_scan_failed_assuming_pending",
                        operation = "cancel_scan_pending_check",
                        object = %policy::sanitize_diagnostic_value(control_dir(run_dir).as_str()),
                        cause = %io,
                        failure_kind = ?failure_kind,
                        os_code = ?os_code,
                        "cancel control scan failed; assuming pending"
                    );
                }
                _ => {
                    tracing::warn!(
                        diagnostic_code = "cancel_control_scan_failed_assuming_pending",
                        operation = "cancel_scan_pending_check",
                        object = %policy::sanitize_diagnostic_value(control_dir(run_dir).as_str()),
                        cause = "invalid",
                        "cancel control scan failed; assuming pending"
                    );
                }
            }
            true
        }
    }
}
