//! Cross-process Pending/Ready: gated ownership, conservative reads and locked atomic publication.
use super::{config::IdempotencyTiming, idempotency_conflict};
use crate::server::error::{ApiHttpError, io_cause};
use camino::{Utf8Path, Utf8PathBuf};
use serde::{Deserialize, Serialize};
use service::sync_dir_entry as sync_dir;
fn ready_sync(runs_dir: &Utf8PathBuf) -> Result<(), StoreError> {
    sync_ready_directory(runs_dir).at("sync_directory", &idempotency_dir(runs_dir))
}
fn sync_ready_directory(runs_dir: &Utf8PathBuf) -> io::Result<()> {
    #[cfg(test)]
    if FAIL_READY_SYNC.with(|fail| fail.get())
        || FAIL_READY_SYNC_AFTER.with(|remaining| {
            let count = remaining.get();
            remaining.set(count.saturating_sub(1));
            count == 1
        })
    {
        return Err(io::Error::other("injected sync failure"));
    }
    sync_dir(&idempotency_dir(runs_dir))
}
#[cfg(test)]
thread_local! {
    static FAIL_STAGE_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_READY_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_READY_SYNC_AFTER: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
use service::ForkPlanBinding;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{self, Write as _};
use std::time::{SystemTime, UNIX_EPOCH};
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DurableIdempotencyRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) binding: Option<ForkPlanBinding>,
    pub(crate) key: String,
    pub(crate) digest: String,
    pub(crate) run_id: String,
    pub(crate) created_at_unix: u64,
    /// Required committing generation; missing is corrupt, never defaulted.
    pub(crate) generation: u64,
    /// Fresh identity per publication, including when generations restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) publication_id: Option<String>,
}
impl DurableIdempotencyRecord {
    pub(crate) fn expired_at(&self, now: u64, ttl: std::time::Duration) -> bool {
        now.saturating_sub(self.created_at_unix) >= ttl.as_secs().max(1)
    }
}
fn idempotency_dir(runs_dir: &Utf8PathBuf) -> Utf8PathBuf {
    runs_dir.join("idempotency")
}
fn idempotency_path(runs_dir: &Utf8PathBuf, key: &str) -> Utf8PathBuf {
    idempotency_dir(runs_dir).join(format!("{}.json", hex::encode(Sha256::digest(key))))
}
pub(super) fn pending_file(key: &str) -> String {
    format!("{}.pending.json", hex::encode(Sha256::digest(key)))
}
fn pending_path(runs_dir: &Utf8PathBuf, key: &str) -> Utf8PathBuf {
    idempotency_dir(runs_dir).join(pending_file(key))
}
mod execution;
pub(crate) use execution::ExecutionGate;
#[cfg(test)]
pub(crate) use execution::key_lock_is_held;
// Test callers exercise individual metadata operations, not request lifetimes.
#[cfg(test)]
fn test_gate(runs_dir: &Utf8PathBuf, key: &str) -> Result<ExecutionGate, StoreError> {
    let deadline = std::time::Instant::now() + IdempotencyTiming::DEFAULT.peer_wait;
    loop {
        if let Some(gate) = ExecutionGate::try_acquire(runs_dir, key)? {
            return Ok(gate);
        }
        if std::time::Instant::now() >= deadline {
            return Err(StoreError::invalid(
                "acquire_test_gate",
                runs_dir,
                "gate_busy",
            ));
        }
        std::thread::sleep(IdempotencyTiming::DEFAULT.peer_poll);
    }
}
/// Unlock before close: a concurrent fork inherits the open description, so
/// close alone can leave peers blocked until that child execs or exits. The
/// critical section ends when this guard drops, in the owning process only.
struct IdempotencyLock(File);
impl Drop for IdempotencyLock {
    fn drop(&mut self) {
        if let Err(error) = self.0.unlock() {
            tracing::warn!(
                diagnostic_code = "idempotency_unlock_failed",
                operation = "unlock", path = "idempotency/.idempotency.lock",
                cause = %io_cause(&error),
                "idempotency lock unlock failed"
            );
        }
    }
}
/// Metadata lock makes owner/generation checks and conditional mutations indivisible.
fn acquire_idempotency_lock(runs_dir: &Utf8PathBuf) -> Result<IdempotencyLock, StoreError> {
    let dir = idempotency_dir(runs_dir);
    std::fs::create_dir_all(&dir).at("create_directory", &dir)?;
    let lock_path = dir.join(".idempotency.lock");
    let lock_file =
        open_no_follow(&lock_path, true, true, true, false).at("open_lock", &lock_path)?;
    lock_file.lock().at("lock", &lock_path)?;
    Ok(IdempotencyLock(lock_file))
}
/// No-follow leaf opens relative to pinned immediate parents on Unix/Windows.
/// Ancestors of that parent, including the configured store, must stay trusted.
/// Create via O_EXCL then open existing: avoids macOS racing-create ENOENT.
/// Bounded retry on deletion churn; links and persistent churn fail closed.
fn open_no_follow(
    path: &camino::Utf8Path,
    read: bool,
    write: bool,
    create: bool,
    create_new: bool,
) -> io::Result<File> {
    if create && !create_new {
        return open_no_follow_or_create(path, read, write);
    }
    open_no_follow_once(path, read, write, create, create_new)
}
fn open_no_follow_or_create(path: &camino::Utf8Path, read: bool, write: bool) -> io::Result<File> {
    let mut last_error = io::Error::from(io::ErrorKind::NotFound);
    for _ in 0..8 {
        let opened = match open_no_follow_once(path, read, write, true, true) {
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                open_no_follow_once(path, read, write, false, false)
            }
            result => result,
        };
        match opened {
            // Deleted during either creation or the existing-file open: retry.
            Err(error) if error.kind() == io::ErrorKind::NotFound => last_error = error,
            result => return result,
        }
    }
    Err(last_error)
}
fn file_parts(path: &camino::Utf8Path) -> io::Result<(&camino::Utf8Path, &str)> {
    match (path.parent(), path.file_name()) {
        (Some(dir), Some(name))
            if !["", ".", ".."].contains(&name) && !name.contains(['\0', '/', '\\', ':']) =>
        {
            Ok((dir, name))
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unsafe idempotency path",
        )),
    }
}
#[cfg(unix)]
fn pin_parent(dir: &camino::Utf8Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt as _;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(dir)
}
fn open_no_follow_once(
    path: &camino::Utf8Path,
    read: bool,
    write: bool,
    create: bool,
    create_new: bool,
) -> io::Result<File> {
    open_anchored(path, read, write, create, create_new).map(|opened| opened.file)
}

#[derive(Debug)]
struct AnchoredFile {
    file: File,
    #[cfg(any(unix, windows))]
    parent: File,
}
fn create_stage(tmp: &Utf8Path) -> io::Result<AnchoredFile> {
    open_anchored(tmp, false, true, false, true)
}
fn open_anchored(
    path: &camino::Utf8Path,
    read: bool,
    write: bool,
    create: bool,
    create_new: bool,
) -> io::Result<AnchoredFile> {
    if !read && !write {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "open requires read or write",
        ));
    }
    let (dir, name) = file_parts(path)?;
    #[cfg(unix)]
    let parent = pin_parent(dir)?;
    #[cfg(unix)]
    let file = {
        use std::os::fd::{AsRawFd as _, FromRawFd as _};
        let name = std::ffi::CString::new(name)?;
        let mut flags = libc::O_CLOEXEC | libc::O_NOFOLLOW;
        flags |= match (read, write) {
            (true, true) => libc::O_RDWR,
            (true, false) => libc::O_RDONLY | libc::O_NONBLOCK,
            _ => libc::O_WRONLY,
        };
        if create || create_new {
            flags |= libc::O_CREAT;
        }
        if create_new {
            flags |= libc::O_EXCL;
        }
        let fd = unsafe {
            libc::openat(
                parent.as_raw_fd(),
                name.as_ptr(),
                flags,
                0o644 as libc::c_uint,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // Own the descriptor before any fallible handle inspection.
        unsafe { File::from_raw_fd(fd) }
    };
    #[cfg(windows)]
    let parent = windows_io::pin_parent(dir)?;
    #[cfg(windows)]
    let file = {
        use windows_sys::Wdk::Storage::FileSystem::{FILE_CREATE, FILE_OPEN, FILE_OPEN_IF};
        use windows_sys::Win32::Storage::FileSystem::{FILE_GENERIC_READ, FILE_GENERIC_WRITE};
        let access =
            if read { FILE_GENERIC_READ } else { 0 } | if write { FILE_GENERIC_WRITE } else { 0 };
        let disposition = match (create_new, create) {
            (true, _) => FILE_CREATE,
            (_, true) => FILE_OPEN_IF,
            _ => FILE_OPEN,
        };
        windows_io::open_at(&parent, name, access, disposition)?
    };
    #[cfg(not(any(unix, windows)))]
    let file = {
        // Unsupported platforms retain the best-effort path check, not a race-safe guarantee.
        let _ = (dir, name);
        let file = std::fs::OpenOptions::new()
            .read(read)
            .write(write)
            .create(create)
            .create_new(create_new)
            .truncate(false)
            .open(path)?;
        if !std::fs::symlink_metadata(path)?.is_file() {
            return Err(io::Error::other(InvalidFile(
                "idempotency path is not a regular file",
            )));
        }
        file
    };
    if !file.metadata()?.is_file() {
        return Err(io::Error::other(InvalidFile(
            "idempotency handle is not a regular file",
        )));
    }
    Ok(AnchoredFile {
        file,
        #[cfg(any(unix, windows))]
        parent,
    })
}
#[cfg(windows)]
mod windows_io {
    use super::{File, InvalidFile, io};
    use std::os::windows::{
        fs::{MetadataExt as _, OpenOptionsExt as _},
        io::{AsRawHandle as _, FromRawHandle as _},
    };
    use std::{mem, ptr};
    use windows_sys::{
        Wdk::{Foundation::OBJECT_ATTRIBUTES, Storage::FileSystem::*},
        Win32::{
            Foundation::{OBJ_CASE_INSENSITIVE, RtlNtStatusToDosError, UNICODE_STRING},
            Storage::FileSystem::*,
            System::IO::IO_STATUS_BLOCK,
        },
    };
    pub(super) fn status(status: i32) -> io::Result<()> {
        if status < 0 {
            Err(io::Error::from_raw_os_error(
                unsafe { RtlNtStatusToDosError(status) } as i32,
            ))
        } else {
            Ok(())
        }
    }
    pub(super) fn pin_parent(dir: &camino::Utf8Path) -> io::Result<File> {
        let file = std::fs::OpenOptions::new()
            .access_mode(FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE) // Synchronous parent anchor, not target access.
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(dir)?;
        let meta = file.metadata()?;
        if !meta.is_dir() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::other(InvalidFile(
                "parent is not a plain directory",
            )));
        }
        Ok(file)
    }
    pub(super) fn open_at(dir: &File, name: &str, access: u32, creation: u32) -> io::Result<File> {
        let mut name: Vec<u16> = name.encode_utf16().collect();
        let bytes = u16::try_from(name.len() * 2)
            .map_err(|_| io::Error::other(InvalidFile("NT name too long")))?;
        let mut name = UNICODE_STRING {
            Length: bytes,
            MaximumLength: bytes,
            Buffer: name.as_mut_ptr(),
        };
        let attributes = OBJECT_ATTRIBUTES {
            Length: mem::size_of::<OBJECT_ATTRIBUTES>() as u32,
            RootDirectory: dir.as_raw_handle(),
            ObjectName: &mut name,
            Attributes: OBJ_CASE_INSENSITIVE,
            ..Default::default()
        };
        let mut handle = ptr::null_mut();
        // A single validated component relative to the verified directory; never follow a leaf reparse point.
        status(unsafe {
            NtCreateFile(
                &mut handle,
                access | SYNCHRONIZE | FILE_READ_ATTRIBUTES,
                &attributes,
                &mut IO_STATUS_BLOCK::default(),
                ptr::null(),
                FILE_ATTRIBUTE_NORMAL,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                creation,
                FILE_OPEN_REPARSE_POINT | FILE_NON_DIRECTORY_FILE | FILE_SYNCHRONOUS_IO_NONALERT,
                ptr::null(),
                0,
            )
        })?;
        // SAFETY: successful synchronous NtCreateFile transferred one owned, non-inheritable handle.
        let file = unsafe { File::from_raw_handle(handle) };
        let meta = file.metadata()?;
        if !meta.is_file() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::other(InvalidFile(
                "idempotency leaf is not a plain file",
            )));
        }
        Ok(file)
    }
    pub(super) fn identity(file: &File) -> io::Result<(u64, [u8; 16])> {
        let mut info = FILE_ID_INFO::default();
        if unsafe {
            GetFileInformationByHandleEx(
                file.as_raw_handle(),
                FileIdInfo,
                ptr::from_mut(&mut info).cast(),
                mem::size_of_val(&info) as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok((info.VolumeSerialNumber, info.FileId.Identifier))
    }
    pub(super) fn remove(file: &File) -> io::Result<()> {
        let info = FILE_DISPOSITION_INFO { DeleteFile: true };
        if unsafe {
            SetFileInformationByHandle(
                file.as_raw_handle(),
                FileDispositionInfo,
                ptr::from_ref(&info).cast(),
                mem::size_of_val(&info) as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    pub(super) fn rename_at(file: &File, dir: &File, name: &str) -> io::Result<()> {
        // NtSetInformationFile/FileRenameInformation documents RootDirectory for relative names:
        // https://learn.microsoft.com/windows-hardware/drivers/ddi/ntifs/ns-ntifs-_file_rename_information
        let name: Vec<u16> = name.encode_utf16().collect();
        let offset = mem::offset_of!(FILE_RENAME_INFORMATION, FileName);
        let len = (offset + name.len() * 2).max(mem::size_of::<FILE_RENAME_INFORMATION>());
        // Pointer-aligned storage for the native variable-length structure, including its trailing UTF-16 name.
        let mut storage = vec![0usize; len.div_ceil(mem::size_of::<usize>())];
        let info = storage.as_mut_ptr().cast::<FILE_RENAME_INFORMATION>();
        unsafe {
            (*info).Anonymous.ReplaceIfExists = true;
            (*info).RootDirectory = dir.as_raw_handle();
            (*info).FileNameLength = (name.len() * 2) as u32;
            ptr::copy_nonoverlapping(
                name.as_ptr(),
                ptr::addr_of_mut!((*info).FileName).cast::<u16>(),
                name.len(),
            );
            status(NtSetInformationFile(
                file.as_raw_handle(),
                &mut IO_STATUS_BLOCK::default(),
                info.cast(),
                len as u32,
                FileRenameInformation,
            ))
        }
    }
}
struct KeyFilesSnapshot {
    ready: Option<Vec<u8>>,
    pending: Option<Vec<u8>>,
}
fn read_key_files_snapshot(
    runs_dir: &Utf8PathBuf,
    key: &str,
) -> Result<KeyFilesSnapshot, StoreError> {
    let snapshot_of = |path: camino::Utf8PathBuf| match read_bounded_idempotency_file(&path) {
        BoundedRead::Present(bytes) => Ok(Some(bytes)),
        BoundedRead::Absent => Ok(None),
        BoundedRead::Unreadable(error) => Err(error),
    };
    Ok(KeyFilesSnapshot {
        ready: snapshot_of(idempotency_path(runs_dir, key))?,
        pending: snapshot_of(pending_path(runs_dir, key))?,
    })
}
/// Test helper for the production Ready-expiry path.
#[cfg(test)]
fn reap_expired_ready_locked(
    runs_dir: &Utf8PathBuf,
    key: &str,
    ttl: std::time::Duration,
) -> Result<(), StoreError> {
    let _lock = acquire_idempotency_lock(runs_dir)?;
    let mut snapshot = read_key_files_snapshot(runs_dir, key)?;
    reap_expired_ready_snapshot(runs_dir, key, &mut snapshot, ttl).map(|_| ())
}
/// Return the generation floor and update the snapshot when expiry removes files.
fn reap_expired_ready_snapshot(
    runs_dir: &Utf8PathBuf,
    key: &str,
    snapshot: &mut KeyFilesSnapshot,
    ttl: std::time::Duration,
) -> Result<(Option<DurableIdempotencyRecord>, u64), StoreError> {
    let Some(bytes) = snapshot.ready.as_deref() else {
        return Ok((None, 0));
    };
    let path = idempotency_path(runs_dir, key);
    let record = parse_ready(&path, key, bytes)?;
    validate_bound_pair(runs_dir, &record, snapshot.pending.as_deref())?;
    let generation = record.generation;
    if record.binding.is_some() {
        ready_sync(runs_dir)?;
    }
    if record.expired_at(store_time(&path)?, ttl) {
        // I/O or sync errors abort expiry; ambiguous Pending stays unresolved.
        if retire_ready_pending(runs_dir, &record, None)? {
            snapshot.pending = None;
        }
        std::fs::remove_file(&path).at("remove_file", &path)?;
        snapshot.ready = None;
        return Ok((None, generation));
    }
    Ok((Some(record), generation))
}
/// Parsed generation floor: absent counts as zero; corrupt records never get here.
fn pending_generation_from_parsed(pending_generation: u64, ready_generation: u64) -> u64 {
    pending_generation.max(ready_generation).saturating_add(1)
}
/// Rename relative to verified immediate parents, not to mutable leaf paths.
/// As with open_no_follow, ancestors above those parents are a trusted boundary.
fn rename_verified(src: &Utf8Path, dst: &Utf8Path) -> io::Result<()> {
    rename_from(src, dst, None)
}

// Keep both original handles live through publication/cleanup to prevent ID reuse.
// The metadata lock serializes leaf changes; never resolve the parent again after checking it.
#[cfg(unix)]
fn verified_source(
    src: &Utf8Path,
    stage: Option<&AnchoredFile>,
) -> io::Result<(File, std::ffi::CString)> {
    use std::os::{fd::AsRawFd as _, unix::fs::MetadataExt as _};
    let (dir, name) = file_parts(src)?;
    let parent = pin_parent(dir)?;
    let name = std::ffi::CString::new(name)?;
    if let Some(stage) = stage {
        let id = |m: std::fs::Metadata| (m.dev(), m.ino());
        let mut stat = std::mem::MaybeUninit::uninit();
        if unsafe {
            libc::fstatat(
                parent.as_raw_fd(),
                name.as_ptr(),
                stat.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: fstatat initialized stat on success.
        let stat = unsafe { stat.assume_init() };
        #[allow(clippy::unnecessary_cast)] // dev_t and ino_t widths vary by Unix target.
        if id(parent.metadata()?) != id(stage.parent.metadata()?)
            || id(stage.file.metadata()?) != (stat.st_dev as u64, stat.st_ino as u64)
        {
            return Err(io::Error::other(InvalidFile("staging identity changed")));
        }
    }
    Ok((parent, name))
}
#[cfg(unix)]
fn rename_from(src: &Utf8Path, dst: &Utf8Path, stage: Option<&AnchoredFile>) -> io::Result<()> {
    use std::os::fd::AsRawFd as _;
    let (sdir, sname) = verified_source(src, stage)?;
    let (ddir, dname) = file_parts(dst)?;
    let dname = std::ffi::CString::new(dname)?;
    let ddir = pin_parent(ddir)?;
    if unsafe {
        libc::renameat(
            sdir.as_raw_fd(),
            sname.as_ptr(),
            ddir.as_raw_fd(),
            dname.as_ptr(),
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
#[cfg(windows)]
fn verified_source(src: &Utf8Path, stage: Option<&AnchoredFile>) -> io::Result<File> {
    use windows_io::identity;
    use windows_sys::{Wdk::Storage::FileSystem::FILE_OPEN, Win32::Storage::FileSystem::DELETE};
    let (dir, name) = file_parts(src)?;
    let parent = windows_io::pin_parent(dir)?;
    let source = windows_io::open_at(&parent, name, DELETE, FILE_OPEN)?;
    if let Some(stage) = stage
        && (identity(&parent)? != identity(&stage.parent)?
            || identity(&source)? != identity(&stage.file)?)
    {
        return Err(io::Error::other(InvalidFile("staging identity changed")));
    }
    Ok(source)
}
#[cfg(windows)]
fn rename_from(src: &Utf8Path, dst: &Utf8Path, stage: Option<&AnchoredFile>) -> io::Result<()> {
    let (ddir, dname) = file_parts(dst)?;
    let source = verified_source(src, stage)?;
    windows_io::rename_at(&source, &windows_io::pin_parent(ddir)?, dname)
}
#[cfg(not(any(unix, windows)))]
fn rename_from(src: &Utf8Path, dst: &Utf8Path, _stage: Option<&AnchoredFile>) -> io::Result<()> {
    // Best effort only on unsupported platforms: pathname rename is not swap-safe.
    std::fs::rename(src.as_std_path(), dst.as_std_path())
}
fn acquire_maintenance_lock(
    runs_dir: &Utf8PathBuf,
    stop: &tokio_util::sync::CancellationToken,
) -> Result<IdempotencyLock, StoreError> {
    let dir = idempotency_dir(runs_dir);
    std::fs::create_dir_all(&dir).at("create_dir_all", &dir)?;
    let lock_path = dir.join(".idempotency.lock");
    let lock_file =
        open_no_follow(&lock_path, true, true, true, false).at("open_lock", &lock_path)?;
    loop {
        match lock_file.try_lock() {
            Ok(()) => return Ok(IdempotencyLock(lock_file)),
            Err(std::fs::TryLockError::WouldBlock) if !stop.is_cancelled() => {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(StoreError::invalid("try_lock", &lock_path, "shutdown"));
            }
            Err(std::fs::TryLockError::Error(error)) => {
                return Err(StoreError::io("try_lock", &lock_path, error));
            }
        }
    }
}
// Staging-file cleanup grace is independent of Pending adoption.
const TEMP_GRACE_SECS: u64 = 60;
#[derive(Debug, Clone, Serialize, Deserialize)]
struct DurablePendingRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) binding: Option<ForkPlanBinding>,
    key: String,
    digest: String,
    /// Adoption retains the reserved run across the execution/Ready crash gap.
    run_id: Option<String>,
    /// Required operation identity; missing is corrupt, never defaulted.
    operation_id: String,
    owner: String,
    created_at_unix: u64,
    /// Required generation; a superseded committer cannot replace a successor.
    generation: u64,
}
/// Expired equal digests adopt the reserved run; foreign digests always conflict.
#[cfg(test)]
pub(crate) fn claim_durable_pending(
    runs_dir: &Utf8PathBuf,
    key: &str,
    digest: &str,
    reserved_run_id: Option<String>,
    ttl: std::time::Duration,
    _sweep: &IdempotencySweep,
) -> Result<ClaimOutcome, ApiHttpError> {
    let gate = test_gate(runs_dir, key)
        .map_err(|_| ApiHttpError::internal("acquire_test_gate", "gate_unavailable"))?;
    claim_durable_pending_gated(&gate, key, digest, reserved_run_id, ttl, _sweep)
}
#[cfg(test)]
pub(crate) fn claim_durable_pending_gated(
    gate: &ExecutionGate,
    key: &str,
    digest: &str,
    reserved_run_id: Option<String>,
    ttl: std::time::Duration,
    _sweep: &IdempotencySweep,
) -> Result<ClaimOutcome, ApiHttpError> {
    claim_durable_pending_for_target_gated(
        gate,
        key,
        digest,
        reserved_run_id,
        ttl,
        IdempotencyTiming::DEFAULT,
        false,
    )
}
#[cfg(test)]
pub(crate) fn claim_durable_pending_for_target_gated(
    gate: &ExecutionGate,
    key: &str,
    digest: &str,
    reserved_run_id: Option<String>,
    ttl: std::time::Duration,
    timing: IdempotencyTiming,
    require_target: bool,
) -> Result<ClaimOutcome, ApiHttpError> {
    claim_pending_bound(
        gate,
        key,
        digest,
        reserved_run_id,
        ttl,
        timing,
        require_target,
        None,
    )
}
#[allow(clippy::too_many_arguments)] // Exact protocol identity plus boot-frozen timing policy.
pub(crate) fn claim_pending_bound(
    gate: &ExecutionGate,
    key: &str,
    digest: &str,
    reserved_run_id: Option<String>,
    ttl: std::time::Duration,
    timing: IdempotencyTiming,
    require_target: bool,
    binding: Option<&ForkPlanBinding>,
) -> Result<ClaimOutcome, ApiHttpError> {
    let runs_dir = &gate.runs_dir;
    gate.validate(key).map_err(StoreError::internal_http)?;
    // Do not wait for maintenance while holding the key gate. GC snapshots
    // associations under this lease, then releases metadata before run locks.
    let _maintenance = service::try_lock_store_maintenance(runs_dir)
        .map_err(|e| StoreError::service("lock_store_maintenance", runs_dir, e).internal_http())?
        .ok_or_else(|| {
            ApiHttpError::service_unavailable(
                "run store maintenance is busy; retry with the same key",
            )
        })?;
    let _lock_held = acquire_idempotency_lock(runs_dir).map_err(StoreError::record_http)?;
    let mut snapshot = read_key_files_snapshot(runs_dir, key).map_err(StoreError::record_http)?;
    let (committed_opt, ready_generation) =
        reap_expired_ready_snapshot(runs_dir, key, &mut snapshot, ttl)
            .map_err(StoreError::record_http)?;
    if let Some(committed) = committed_opt {
        if committed.digest != digest || committed.binding.as_ref() != binding {
            return Ok(ClaimOutcome::Conflict);
        }
        return Ok(ClaimOutcome::Ready(committed));
    }
    // Expired Pending adopts only for its original digest and run; a foreign
    // digest conflicts rather than replacing unresolved evidence.
    let path = pending_path(runs_dir, key);
    let invalid = |reason| StoreError::invalid("validate_pending", &path, reason).internal_http();
    let mut adopted_binding = None;
    let mut adopted: Option<String> = None;
    let mut operation_id = uuid::Uuid::now_v7().to_string();
    let pending_generation: u64 = match match snapshot.pending.as_deref() {
        Some(bytes) => parse_pending_bytes(runs_dir, key, bytes, timing.pending_lease_secs),
        None => PendingRead::Absent,
    } {
        PendingRead::Valid(record) => {
            if record.digest != digest
                || (record.binding.is_some() && record.binding.as_ref() != binding)
            {
                return Ok(ClaimOutcome::Conflict);
            }
            return Ok(ClaimOutcome::Peer);
        }
        PendingRead::Expired(record) => {
            if record.digest != digest
                || (record.binding.is_some() && record.binding.as_ref() != binding)
            {
                return Ok(ClaimOutcome::Conflict);
            }
            if !uuid::Uuid::parse_str(&record.operation_id)
                .is_ok_and(|id| id.to_string() == record.operation_id)
            {
                return Err(invalid("invalid idempotency operation identity"));
            }
            let generation = record.generation;
            operation_id = record.operation_id.clone();
            adopted = record.run_id.clone();
            adopted_binding = record.binding.clone();
            generation
        }
        PendingRead::Absent => 0,
        PendingRead::Unusable(detail) => {
            return Err(detail.record_http());
        }
    };
    let run_id = adopted.or(reserved_run_id);
    if require_target {
        let id = run_id
            .as_deref()
            .filter(|id| policy::is_safe_path_component(id))
            .ok_or_else(|| invalid("mutation claim lacks target"))?;
        let run_dir = runs_dir.join(id);
        service::require_run_directory(&run_dir).map_err(|e| match e {
            api::ApiError::Internal { .. } => {
                StoreError::invalid("validate_target", &run_dir, "api_internal").internal_http()
            }
            other => ApiHttpError::from_api("claim_pending", other),
        })?;
        let journal = run_dir.join("meta/journal.jsonl");
        // Revalidate under maintenance: a target deleted after route preflight
        // must not acquire a dangling Pending association. No run lock needed.
        open_no_follow(&journal, true, false, false, false).map_err(|e| {
            if e.kind() == io::ErrorKind::NotFound {
                ApiHttpError::from_api(
                    "open_target_journal",
                    api::ApiError::not_found(format!("run `{id}` was not found")),
                )
            } else {
                StoreError::io("open_target_journal", &journal, e).internal_http()
            }
        })?;
    }
    let owner = uuid::Uuid::now_v7().to_string();
    let generation = pending_generation_from_parsed(pending_generation, ready_generation);
    let record = DurablePendingRecord {
        binding: adopted_binding,
        key: key.to_string(),
        digest: digest.to_string(),
        run_id: run_id.clone(),
        operation_id: operation_id.clone(),
        owner: owner.clone(),
        created_at_unix: store_time(&path).map_err(StoreError::internal_http)?,
        generation,
    };
    let bytes = serde_json::to_vec(&record)
        .map_err(|e| StoreError::json("serialize_pending", &path, e).internal_http())?;
    replace_pending(runs_dir, &path, &bytes).map_err(StoreError::internal_http)?;
    // The locked predecessor is expired/absent; live claims returned Peer.
    Ok(ClaimOutcome::Owner {
        operation_id,
        run_id,
        owner,
        generation,
    })
}
fn sync_store_dir(dir: &camino::Utf8Path) -> Result<(), StoreError> {
    sync_dir(dir).at("sync_directory", dir)
}
mod diagnostic;
pub(super) use diagnostic::StoreError;
use diagnostic::{InvalidFile, StoreIo};
mod expiry;
pub(crate) use expiry::IdempotencySweep;
pub(super) use expiry::ensure_current;
pub use expiry::migrate_idempotency_index;
fn canonical_key_hash(name: &str) -> bool {
    name.len() == 64
        && name
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}
fn generated_temp(name: &str) -> bool {
    let Some((stem, suffix)) = name.split_once(".tmp-") else {
        return false;
    };
    canonical_key_hash(stem.strip_suffix(".pending").unwrap_or(stem))
        && uuid::Uuid::parse_str(suffix).is_ok_and(|id| {
            id.get_version_num() == 7
                && id.get_variant() == uuid::Variant::RFC4122
                && id.to_string() == suffix
        })
}
fn clean_temp(path: &camino::Utf8Path, now: u64) -> Result<(), StoreError> {
    if !path.file_name().is_some_and(generated_temp) {
        return Ok(());
    }
    let meta = std::fs::symlink_metadata(path).at("symlink_metadata", path)?;
    // Preserve the existing rule: unlink exact staging symlinks, never
    // follow them. Regular staging files require verified stale mtime.
    if !meta.file_type().is_symlink() {
        if !meta.is_file() {
            return Ok(());
        }
        let modified = meta
            .modified()
            .at("modified", path)?
            .duration_since(UNIX_EPOCH)
            .map_err(|_| StoreError::invalid("modified", path, "before_unix_epoch"))?
            .as_secs();
        if now.saturating_sub(modified) < TEMP_GRACE_SECS {
            return Ok(());
        }
    }
    std::fs::remove_file(path).at("remove_file", path)?;
    sync_store_dir(path.parent().unwrap())
}
#[derive(Debug)]
pub(crate) enum ClaimOutcome {
    Owner {
        operation_id: String,
        run_id: Option<String>,
        owner: String,
        generation: u64,
    },
    Peer,
    /// Locked Ready convergence catches commits racing the last waiter read.
    Ready(DurableIdempotencyRecord),
    /// The key is committed for a different request digest.
    Conflict,
}
/// Release only an exact owner+generation under the shared lock. Lock/read
/// failures retain evidence; a stale reader must never delete its successor.
#[cfg(test)]
pub(crate) fn release_durable_pending(
    runs_dir: &Utf8PathBuf,
    key: &str,
    owner: &str,
    generation: u64,
) -> Result<(), StoreError> {
    let gate = test_gate(runs_dir, key)?;
    release_durable_pending_gated(&gate, key, owner, generation)
}
pub(crate) fn release_durable_pending_gated(
    gate: &ExecutionGate,
    key: &str,
    owner: &str,
    generation: u64,
) -> Result<(), StoreError> {
    let runs_dir = &gate.runs_dir;
    gate.validate(key)?;
    let _lock_held = acquire_idempotency_lock(runs_dir)?;
    let path = pending_path(runs_dir, key);
    // Absence is released/adopted; unreadable evidence must not be hidden.
    let bytes = match read_bounded_idempotency_file(&path) {
        BoundedRead::Present(bytes) => bytes,
        BoundedRead::Absent => return Ok(()),
        BoundedRead::Unreadable(error) => return Err(error),
    };
    let current: DurablePendingRecord = serde_json::from_slice(&bytes)
        .map_err(|error| pending_parse_error(&path, &bytes, error))?;
    // A foreign-key file must survive for operator reconciliation.
    if current.key != key {
        return Err(StoreError::invalid(
            "release_pending",
            &path,
            "key_hash_mismatch",
        ));
    }
    if current.binding.is_some() {
        return Err(StoreError::invalid("release_pending", &path, "bound_claim"));
    }
    if current.owner == owner && current.generation == generation {
        std::fs::remove_file(&path).at("remove_file", &path)?;
    }
    Ok(())
}
#[derive(Debug)]
pub(crate) enum BindPendingError {
    Conflict,
    Storage(StoreError),
}
impl From<StoreError> for BindPendingError {
    fn from(value: StoreError) -> Self {
        Self::Storage(value)
    }
}

/// Bind once under metadata only: caller already holds target/source leases.
/// Never acquire store maintenance here (it must precede a run lease).
pub(crate) fn bind_pending_gated(
    gate: &ExecutionGate,
    key: &str,
    digest: &str,
    owner: &str,
    generation: u64,
    run_id: &str,
    binding: &ForkPlanBinding,
) -> Result<(), BindPendingError> {
    gate.validate(key)?;
    let runs = &gate.runs_dir;
    let _metadata = acquire_idempotency_lock(runs)?;
    let mut current = match read_durable_pending(runs, key, u64::MAX) {
        PendingRead::Valid(record) | PendingRead::Expired(record) => record,
        PendingRead::Unusable(error) => return Err(error.into()),
        PendingRead::Absent => {
            return Err(StoreError::invalid(
                "bind_pending",
                &pending_path(runs, key),
                "missing_claim",
            )
            .into());
        }
    };
    if current.key != key
        || current.digest != digest
        || current.owner != owner
        || current.generation != generation
        || current.run_id.as_deref() != Some(run_id)
        || current
            .binding
            .as_ref()
            .is_some_and(|stored| stored != binding)
    {
        return Err(BindPendingError::Conflict);
    }
    if current.binding.is_none() {
        current.binding = Some(binding.clone());
        let path = pending_path(runs, key);
        let bytes = serde_json::to_vec(&current)
            .map_err(|e| StoreError::json("serialize_pending", &path, e))?;
        return replace_pending(runs, &path, &bytes).map_err(Into::into);
    }
    // Exact replay retries the same directory sync if the original was unresolved.
    sync_store_dir(&idempotency_dir(runs)).map_err(Into::into)
}

/// Caller owns the metadata lock; failed staging never replaces the predecessor.
fn replace_pending(runs: &Utf8PathBuf, path: &Utf8Path, bytes: &[u8]) -> Result<(), StoreError> {
    let dir = expiry::temp_dir(runs)?;
    let mut retries = 2;
    let (tmp, stage) = loop {
        let name = path.with_extension(format!("tmp-{}", uuid::Uuid::now_v7()));
        let tmp = dir.join(name.file_name().unwrap());
        if let Some(stage) = stage_pending(&tmp, bytes, retries > 0)? {
            break (tmp, stage);
        }
        retries -= 1;
    };
    publish_stage(stage, &tmp, path, "rename_pending")?;
    ready_sync(runs)
}

/// None means retry an exclusive-create collision. Only successful creation
/// transfers cleanup responsibility; the predecessor survives until rename.
fn stage_pending(
    tmp: &Utf8Path,
    bytes: &[u8],
    retry_collision: bool,
) -> Result<Option<AnchoredFile>, StoreError> {
    let file = match create_stage(tmp) {
        Ok(file) => file,
        Err(e) => {
            let retry = retry_collision && e.kind() == io::ErrorKind::AlreadyExists;
            let error = StoreError::io("open_pending_stage", tmp, e);
            if !retry {
                return Err(error);
            }
            tracing::warn!(diagnostic_code = "idempotency_claim_staging_collision",
                operation = error.operation, path = %error.path, cause = %error,
                "claim staging collision; retrying with a fresh id");
            return Ok(None);
        }
    };
    write_stage(file, tmp, bytes).map(Some)
}

fn write_stage(
    mut stage: AnchoredFile,
    tmp: &Utf8Path,
    bytes: &[u8],
) -> Result<AnchoredFile, StoreError> {
    let file = &mut stage.file;
    let result = file.write_all(bytes).at("write_file", tmp).and_then(|()| {
        #[cfg(test)]
        if FAIL_STAGE_SYNC.with(|fail| fail.replace(false)) {
            return Err(io::Error::other("injected sync failure")).at("sync_file", tmp);
        }
        file.sync_all().at("sync_file", tmp)
    });
    result.inspect_err(|_| remove_stage(tmp, &stage))?;
    Ok(stage)
}

fn publish_stage(
    stage: AnchoredFile,
    tmp: &Utf8Path,
    path: &Utf8Path,
    operation: &'static str,
) -> Result<(), StoreError> {
    rename_from(tmp, path, Some(&stage))
        .at(operation, path)
        .inspect_err(|_| remove_stage(tmp, &stage))
}

fn unlink_stage(tmp: &Utf8Path, stage: &AnchoredFile) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd as _;
        let (dir, name) = verified_source(tmp, Some(stage))?;
        if unsafe { libc::unlinkat(dir.as_raw_fd(), name.as_ptr(), 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(windows)]
    {
        windows_io::remove(&verified_source(tmp, Some(stage))?)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (tmp, stage);
        Err(io::ErrorKind::Unsupported.into())
    }
}
fn remove_stage(tmp: &Utf8Path, stage: &AnchoredFile) {
    if let Err(error) = unlink_stage(tmp, stage).at("remove_stage", tmp) {
        tracing::warn!(diagnostic_code = "idempotency_stage_cleanup_failed",
            operation = error.operation, path = %error.path, cause = %error,
            "idempotency staging cleanup failed");
    }
}

/// What a pre-execution ownership recheck found (E02).
pub(crate) enum OwnerCheck {
    /// Our claim still owns the key: safe to execute.
    Current,
    /// Successor ownership: re-enter claim rather than execute an orphan.
    Superseded,
    /// Absent claim: re-enter claim as for a superseded owner.
    Absent,
}
/// Recheck exact key/owner/generation/digest under metadata lock; damage fails closed.
/// The gate keeps an expired holder authoritative until release, not just until its lease.
#[cfg(test)]
pub(crate) fn check_pending_owner(
    runs_dir: &Utf8PathBuf,
    key: &str,
    owner: &str,
    generation: u64,
    expected_digest: &str,
) -> Result<OwnerCheck, StoreError> {
    let gate = test_gate(runs_dir, key)?;
    check_pending_owner_gated(&gate, key, owner, generation, expected_digest)
}
pub(crate) fn check_pending_owner_gated(
    gate: &ExecutionGate,
    key: &str,
    owner: &str,
    generation: u64,
    expected_digest: &str,
) -> Result<OwnerCheck, StoreError> {
    let runs_dir = &gate.runs_dir;
    gate.validate(key)?;
    let _lock_held = acquire_idempotency_lock(runs_dir)?;
    match read_durable_pending(runs_dir, key, u64::MAX) {
        PendingRead::Valid(current) | PendingRead::Expired(current) => {
            if current.owner == owner
                && current.generation == generation
                && current.digest == expected_digest
            {
                Ok(OwnerCheck::Current)
            } else {
                Ok(OwnerCheck::Superseded)
            }
        }
        PendingRead::Absent => Ok(OwnerCheck::Absent),
        PendingRead::Unusable(detail) => Err(detail),
    }
}
enum PendingRead {
    Valid(DurablePendingRecord),
    /// Expired claim whose run id a same-digest retry may adopt.
    Expired(DurablePendingRecord),
    Absent,
    /// Unusable evidence: never overwrite or wait over potentially live ownership.
    Unusable(StoreError),
}
use service::MAX_IDEMPOTENCY_FILE_BYTES;
/// Bounded reads distinguish absence (including concurrent release) from damage.
enum BoundedRead {
    Present(Vec<u8>),
    Absent,
    Unreadable(StoreError),
}
fn read_bounded_idempotency_file(path: &camino::Utf8Path) -> BoundedRead {
    use io::Read as _;
    // No pre-open probe: planted links, non-regular files and FIFOs fail
    // closed through the shared no-follow, nonblocking open.
    let file = match open_no_follow(path, true, false, false, false) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return BoundedRead::Absent;
        }
        Err(error) => return BoundedRead::Unreadable(StoreError::io("open_file", path, error)),
    };
    let mut bytes = Vec::new();
    if let Err(error) = file
        .take(MAX_IDEMPOTENCY_FILE_BYTES.saturating_add(1))
        .read_to_end(&mut bytes)
    {
        return BoundedRead::Unreadable(StoreError::io("read_file", path, error));
    }
    if bytes.len() as u64 > MAX_IDEMPOTENCY_FILE_BYTES {
        return BoundedRead::Unreadable(StoreError::too_large(path));
    }
    BoundedRead::Present(bytes)
}
fn read_durable_pending(runs_dir: &Utf8PathBuf, key: &str, lease_secs: u64) -> PendingRead {
    let path = pending_path(runs_dir, key);
    let bytes = match read_bounded_idempotency_file(&path) {
        BoundedRead::Present(bytes) => bytes,
        BoundedRead::Absent => return PendingRead::Absent,
        BoundedRead::Unreadable(error) => return PendingRead::Unusable(error),
    };
    parse_pending_bytes(runs_dir, key, &bytes, lease_secs)
}
/// Retire only a Pending resolved by the complete Ready identity; caller holds
/// the metadata lock, and publication also checks the claim owner.
/// Expiry has no owner to compare, so it matches key, digest, run and generation.
/// Return true only after exact unlink and directory sync; ambiguous evidence
/// remains untouched regardless of age.
fn retire_ready_pending(
    runs_dir: &Utf8PathBuf,
    ready: &DurableIdempotencyRecord,
    owner: Option<&str>,
) -> Result<bool, StoreError> {
    if ready.binding.is_some() {
        ready_sync(runs_dir)?;
    }
    let path = pending_path(runs_dir, &ready.key);
    let bytes = match read_bounded_idempotency_file(&path) {
        // Retry sync when Pending was already unlinked but its sync failed.
        BoundedRead::Absent => {
            ready_sync(runs_dir)?;
            return Ok(false);
        }
        BoundedRead::Present(bytes) => bytes,
        BoundedRead::Unreadable(cause) => {
            tracing::warn!(
                diagnostic_code = "idempotency_ready_pending_unreadable",
                operation = cause.operation,
                file = cause.file(),
                cause = %cause,
                "unreadable pending retained after Ready resolution"
            );
            return Ok(false);
        }
    };
    let pending: DurablePendingRecord = match serde_json::from_slice(&bytes) {
        Ok(pending) => pending,
        Err(error) => {
            tracing::warn!(
                diagnostic_code = "idempotency_ready_pending_corrupt",
                operation = "parse_pending", file = path.file_name(), cause = ?error.classify(),
                line = error.line(), column = error.column(),
                "corrupt pending retained after Ready resolution"
            );
            return Ok(false);
        }
    };
    if pending.key != ready.key
        || pending.digest != ready.digest
        || pending.binding != ready.binding
        || pending.run_id.as_deref() != Some(ready.run_id.as_str())
        || pending.generation != ready.generation
        || owner.is_some_and(|owner| pending.owner != owner)
    {
        tracing::warn!(
            diagnostic_code = "idempotency_ready_pending_mismatch",
            operation = "retire_pending",
            file = path.file_name(),
            generation = ready.generation,
            cause = "identity_mismatch",
            "mismatched pending retained after Ready resolution"
        );
        return Ok(false);
    }
    std::fs::remove_file(&path).at("remove_file", &path)?;
    if let Err(error) = ready_sync(runs_dir) {
        if ready.binding.is_some() {
            // Restore exact Pending evidence if its retirement sync is unresolved.
            replace_pending(runs_dir, &path, &bytes)?;
        }
        return Err(error);
    }
    Ok(true)
}
/// Read live digest before package preflight so exact pending retries can join.
pub(crate) fn load_durable_pending_digest_result(
    runs_dir: &Utf8PathBuf,
    key: &str,
    lease_secs: u64,
) -> Result<Option<String>, StoreError> {
    match read_durable_pending(runs_dir, key, lease_secs) {
        PendingRead::Valid(record) => Ok(Some(record.digest)),
        PendingRead::Expired(_) | PendingRead::Absent => Ok(None),
        PendingRead::Unusable(detail) => Err(detail),
    }
}
/// Missing (or null) operation identity is the pre-operation-id form, not a
/// generic JSON failure: name it so reconciliation never adopts it silently.
fn pending_parse_error(
    path: &camino::Utf8Path,
    bytes: &[u8],
    error: serde_json::Error,
) -> StoreError {
    let pre_operation_id = serde_json::from_slice::<serde_json::Value>(bytes)
        .ok()
        .is_some_and(|value| {
            value
                .get("operation_id")
                .is_none_or(|identity| identity.is_null())
        });
    if pre_operation_id {
        return StoreError::invalid(
            "parse_pending",
            path,
            "pre-operation-id pending record lacks operation identity",
        );
    }
    StoreError::json("parse_pending", path, error)
}
/// Shared pending classifier for claim snapshots and waiter observations.
fn parse_pending_bytes(
    runs_dir: &Utf8PathBuf,
    key: &str,
    bytes: &[u8],
    lease_secs: u64,
) -> PendingRead {
    let invalid = |operation, cause| {
        PendingRead::Unusable(StoreError::invalid(
            operation,
            &pending_path(runs_dir, key),
            cause,
        ))
    };
    let record = match serde_json::from_slice::<DurablePendingRecord>(bytes) {
        Ok(record) => record,
        Err(error) => {
            return PendingRead::Unusable(pending_parse_error(
                &pending_path(runs_dir, key),
                bytes,
                error,
            ));
        }
    };
    if record.key != key {
        return invalid("validate_pending", "key_hash_mismatch");
    }
    let Ok(now) = now_unix() else {
        return invalid("read_clock", "before_unix_epoch");
    };
    if now.saturating_sub(record.created_at_unix) >= lease_secs {
        return PendingRead::Expired(record);
    }
    PendingRead::Valid(record)
}
/// A pre-epoch clock fails closed; guessed time could adopt a live claim.
pub(crate) fn now_unix() -> Result<u64, std::time::SystemTimeError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
}
fn store_time(path: &camino::Utf8Path) -> Result<u64, StoreError> {
    now_unix().map_err(|_| StoreError::invalid("read_clock", path, "before_unix_epoch"))
}
/// Read-only: absent/expired is None, but corruption and I/O failures are
/// errors, never permission to execute twice. Mutation requires the lock.
pub(crate) fn load_durable_ready_result(
    runs_dir: &Utf8PathBuf,
    key: &str,
    ttl: std::time::Duration,
) -> Result<Option<DurableIdempotencyRecord>, StoreError> {
    load_durable_ready_at(runs_dir, key, ttl, now_unix)
}
fn load_durable_ready_at(
    runs_dir: &Utf8PathBuf,
    key: &str,
    ttl: std::time::Duration,
    now: impl FnOnce() -> Result<u64, std::time::SystemTimeError>,
) -> Result<Option<DurableIdempotencyRecord>, StoreError> {
    let Some(record) = read_ready(runs_dir, key)? else {
        return Ok(None);
    };
    Ok((!record.expired_at(
        now().map_err(|_| {
            StoreError::invalid(
                "read_clock",
                &idempotency_path(runs_dir, key),
                "before_unix_epoch",
            )
        })?,
        ttl,
    ))
    .then_some(record))
}
pub(super) fn read_ready(
    runs_dir: &Utf8PathBuf,
    key: &str,
) -> Result<Option<DurableIdempotencyRecord>, StoreError> {
    let path = idempotency_path(runs_dir, key);
    let bytes = match read_bounded_idempotency_file(&path) {
        BoundedRead::Present(bytes) => bytes,
        BoundedRead::Absent => return Ok(None),
        BoundedRead::Unreadable(error) => return Err(error),
    };
    let record = parse_ready(&path, key, &bytes)?;
    let pending = match read_bounded_idempotency_file(&pending_path(runs_dir, key)) {
        BoundedRead::Present(bytes) => Some(bytes),
        BoundedRead::Absent => None,
        BoundedRead::Unreadable(error) if record.binding.is_some() => return Err(error),
        BoundedRead::Unreadable(_) => None,
    };
    validate_bound_pair(runs_dir, &record, pending.as_deref())?;
    if record.binding.is_some() {
        ready_sync(runs_dir)?;
    }
    Ok(Some(record))
}
fn validate_bound_pair(
    runs_dir: &Utf8PathBuf,
    ready: &DurableIdempotencyRecord,
    pending: Option<&[u8]>,
) -> Result<(), StoreError> {
    let Some(bytes) = pending else {
        return Ok(());
    };
    let invalid = |e| StoreError::json("parse_pending", &pending_path(runs_dir, &ready.key), e);
    let pending: DurablePendingRecord = match serde_json::from_slice(bytes) {
        Ok(record) => record,
        Err(error) if ready.binding.is_some() => return Err(invalid(error)),
        Err(error) => {
            if serde_json::from_slice::<serde_json::Value>(bytes)
                .ok()
                .is_some_and(|value| {
                    value
                        .get("binding")
                        .is_some_and(|binding| !binding.is_null())
                })
            {
                return Err(invalid(error));
            }
            return Ok(());
        }
    };
    if (ready.binding.is_some() || pending.binding.is_some())
        && (pending.key != ready.key
            || pending.digest != ready.digest
            || pending.binding != ready.binding
            || pending.generation != ready.generation
            || pending.run_id.as_deref() != Some(&ready.run_id))
    {
        return Err(StoreError::invalid(
            "validate_bound_pair",
            &pending_path(runs_dir, &ready.key),
            "binding_identity_mismatch",
        ));
    }
    Ok(())
}
fn parse_ready(
    path: &camino::Utf8Path,
    key: &str,
    bytes: &[u8],
) -> Result<DurableIdempotencyRecord, StoreError> {
    if bytes.is_empty() {
        // An empty published record is unusable, never assumed absent.
        return Err(StoreError::invalid("parse_ready", path, "empty_record"));
    }
    let record: DurableIdempotencyRecord = serde_json::from_slice(bytes)
        .map_err(|error| StoreError::json("parse_ready", path, error))?;
    if record.key != key {
        return Err(StoreError::invalid(
            "validate_ready",
            path,
            "key_hash_mismatch",
        ));
    }
    Ok(record)
}

#[derive(Debug)]
pub(crate) enum WaitOutcome {
    Ready(DurableIdempotencyRecord),
    /// Retry claim with the orphan run id, even if the claim later vanishes.
    RetryClaim {
        adopted_run_id: Option<String>,
    },
}
/// Wait for equal-digest Ready; conflict on other digests. Retry vanished/
/// expired pending, but report 503 for live claims held past the deadline.
#[cfg(test)]
pub(crate) async fn wait_for_peer_ready(
    runs_dir: &Utf8PathBuf,
    key: &str,
    digest: &str,
    ttl: std::time::Duration,
    timing: IdempotencyTiming,
) -> Result<WaitOutcome, ApiHttpError> {
    wait_for_peer_bound(runs_dir, key, digest, ttl, timing, None).await
}
pub(crate) async fn wait_for_peer_bound(
    runs_dir: &Utf8PathBuf,
    key: &str,
    digest: &str,
    ttl: std::time::Duration,
    timing: IdempotencyTiming,
    binding: Option<&ForkPlanBinding>,
) -> Result<WaitOutcome, ApiHttpError> {
    let started = tokio::time::Instant::now();
    loop {
        // Keep blocking I/O off Tokio. These reads are sequential, not atomic:
        // re-read Ready before any pending-derived return to catch a racing commit.
        let (ready, pending) = {
            let runs_dir = runs_dir.clone();
            let key = key.to_string();
            super::storage("observe_peer_claim", move || {
                Ok((
                    load_durable_ready_result(&runs_dir, &key, ttl)?,
                    read_durable_pending(&runs_dir, &key, timing.pending_lease_secs),
                ))
            })
            .await
            .map_err(StoreError::record_http)?
        };
        if let Some(record) = ready {
            if record.digest != digest || record.binding.as_ref() != binding {
                return Err(idempotency_conflict());
            }
            return Ok(WaitOutcome::Ready(record));
        }
        let retry = match pending {
            PendingRead::Valid(pending) => {
                if pending.digest != digest
                    || (pending.binding.is_some() && pending.binding.as_ref() != binding)
                {
                    return Err(idempotency_conflict());
                }
                None
            }
            PendingRead::Expired(pending) => {
                if pending.digest != digest
                    || (pending.binding.is_some() && pending.binding.as_ref() != binding)
                {
                    return Err(idempotency_conflict());
                }
                Some(WaitOutcome::RetryClaim {
                    adopted_run_id: pending.run_id,
                })
            }
            PendingRead::Absent => Some(WaitOutcome::RetryClaim {
                adopted_run_id: None,
            }),
            PendingRead::Unusable(detail) => {
                return Err(detail.record_http());
            }
        };
        if retry.is_some() || started.elapsed() >= timing.peer_wait {
            // Catch a racing commit before retrying or reporting a live-claim 503.
            if let Some(record) =
                super::load_durable_ready_async(runs_dir.clone(), key.into(), ttl).await?
            {
                if record.digest != digest || record.binding.as_ref() != binding {
                    return Err(idempotency_conflict());
                }
                return Ok(WaitOutcome::Ready(record));
            }
            return retry.ok_or_else(|| {
                ApiHttpError::service_unavailable(
                    "idempotent request is still in progress elsewhere; retry with the same key",
                )
            });
        }
        tokio::time::sleep(timing.poll_delay(started.elapsed())).await;
    }
}
/// Typed refusal: digest conflict is 409; storage errors never advertise Ready.
#[derive(Debug)]
pub(crate) enum StoreReadyError {
    /// The key already committed a different request digest.
    DigestConflict,
    /// I/O, corruption or supersession: 500 detail, never another terminal outcome.
    Storage(StoreError),
}
impl std::fmt::Display for StoreReadyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DigestConflict => {
                f.write_str("Idempotency-Key was already used with a different request")
            }
            Self::Storage(error) => error.fmt(f),
        }
    }
}
impl From<StoreError> for StoreReadyError {
    fn from(error: StoreError) -> Self {
        Self::Storage(error)
    }
}

/// Publish under the gate for an exact owner/generation/digest/reserved-run claim,
/// even past its lease. Equal-digest Ready converges without renewing TTL only
/// with a matching or absent claim; damaged/foreign evidence fails closed.
#[cfg(test)]
pub(crate) fn store_durable_ready(
    runs_dir: &Utf8PathBuf,
    key: &str,
    digest: &str,
    run_id: &str,
    owner: &str,
    generation: u64,
    ttl: std::time::Duration,
) -> Result<DurableIdempotencyRecord, StoreReadyError> {
    let gate = test_gate(runs_dir, key)?;
    store_durable_ready_gated(&gate, key, digest, run_id, owner, generation, ttl)
}
#[cfg(test)]
pub(crate) fn store_durable_ready_gated(
    gate: &ExecutionGate,
    key: &str,
    digest: &str,
    run_id: &str,
    owner: &str,
    generation: u64,
    ttl: std::time::Duration,
) -> Result<DurableIdempotencyRecord, StoreReadyError> {
    store_ready_bound(gate, key, digest, run_id, owner, generation, ttl, None)
}
#[allow(clippy::too_many_arguments)] // Exact protocol identity plus boot-frozen timing policy.
pub(crate) fn store_ready_bound(
    gate: &ExecutionGate,
    key: &str,
    digest: &str,
    run_id: &str,
    owner: &str,
    generation: u64,
    ttl: std::time::Duration,
    binding: Option<&ForkPlanBinding>,
) -> Result<DurableIdempotencyRecord, StoreReadyError> {
    let runs_dir = &gate.runs_dir;
    gate.validate(key)?;
    let path = idempotency_path(runs_dir, key);
    let _lock_held = acquire_idempotency_lock(runs_dir)?;
    let mut snapshot = read_key_files_snapshot(runs_dir, key)?;
    let refused =
        |reason| StoreError::invalid("commit_ready", &pending_path(runs_dir, key), reason);
    let (existing, _) = reap_expired_ready_snapshot(runs_dir, key, &mut snapshot, ttl)?;
    let pending_read = snapshot
        .pending
        .as_deref()
        .map(|bytes| parse_pending_bytes(runs_dir, key, bytes, u64::MAX))
        .unwrap_or(PendingRead::Absent);
    if let Some(existing) = &existing {
        if existing.binding.is_some() {
            ready_sync(runs_dir)?;
        }
        if existing.digest != digest || existing.binding.as_ref() != binding {
            return Err(StoreReadyError::DigestConflict);
        }
    }
    // Only replay permits an absent claim. Damaged evidence always fails closed.
    match pending_read {
        PendingRead::Valid(pending) | PendingRead::Expired(pending) => {
            if pending.owner != owner {
                return Err(refused("owner_mismatch").into());
            }
            if pending.generation != generation {
                return Err(refused("generation_superseded").into());
            }
            if pending.digest != digest || pending.binding.as_ref() != binding {
                return Err(refused("content_mismatch").into());
            }
            if pending.run_id.as_deref() != Some(run_id) {
                return Err(refused("no matching reserved run").into());
            }
        }
        PendingRead::Unusable(error) => return Err(error.into()),
        PendingRead::Absent => return existing.ok_or_else(|| refused("claim_absent").into()),
    }
    let retire = |ready: &DurableIdempotencyRecord| -> Result<(), StoreError> {
        if let Err(error) = retire_ready_pending(runs_dir, ready, Some(owner)) {
            if binding.is_some() {
                return Err(error);
            }
            tracing::warn!(
                diagnostic_code = "idempotency_ready_pending_retirement_incomplete",
                operation = error.operation, file = pending_file(key), generation, cause = %error,
                "Ready committed; pending retirement incomplete"
            );
        }
        Ok(())
    };
    if let Some(existing) = existing {
        if existing.run_id == run_id && existing.generation == generation {
            retire(&existing)?;
        }
        return Ok(existing);
    }
    let record = DurableIdempotencyRecord {
        binding: binding.cloned(),
        publication_id: Some(uuid::Uuid::now_v7().to_string()),
        key: key.to_string(),
        digest: digest.to_string(),
        run_id: run_id.to_string(),
        created_at_unix: store_time(&path)?,
        generation,
    };
    let bytes = serde_json::to_vec(&record)
        .map_err(|error| StoreError::json("serialize_ready", &path, error))?;
    expiry::register(runs_dir, &bytes)?;
    // Retry unique staging collisions boundedly; never overwrite a temp.
    let mut attempts = 0;
    let (tmp, stage) = loop {
        attempts += 1;
        let tmp = expiry::temp_dir(runs_dir)?.join(
            path.with_extension(format!("tmp-{}", uuid::Uuid::now_v7()))
                .file_name()
                .unwrap(),
        );
        match create_stage(&tmp) {
            Ok(file) => {
                let stage = write_stage(file, &tmp, &bytes)?;
                break (tmp, stage);
            }
            Err(error) if attempts < 3 && error.kind() == io::ErrorKind::AlreadyExists => {
                tracing::warn!(
                    diagnostic_code = "idempotency_ready_staging_collision",
                    operation = "stage_ready", file = tmp.file_name(),
                    cause = %io_cause(&error),
                    "ready staging collision; retrying with a fresh id"
                );
            }
            Err(error) => return Err(StoreError::io("stage_ready", &tmp, error).into()),
        }
    };
    publish_stage(stage, &tmp, &path, "rename")?;
    // Q2 remains warn-only for ordinary claims; a bound claim stays unresolved
    // until directory sync succeeds, so Pending must remain on this failure.
    if let Err(error) = ready_sync(runs_dir) {
        if binding.is_some() {
            return Err(error.into());
        }
        tracing::warn!(
            diagnostic_code = "idempotency_ready_directory_sync_failed",
            operation = "sync_directory", path = "idempotency", file = path.file_name(),
            cause = %error,
            "idempotency ready directory sync failed; file sync already durable"
        );
    }
    // Ready is committed: retirement failure must not turn success into a
    // retryable mutation. Exact Ready expiry can retry leftover retirement.
    retire(&record)?;
    Ok(record)
}
/// Best-effort reverse association beside the journal, used only without
/// Ready. Unreadable sidecars fail closed rather than risk duplicate execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct OrphanIdempotencyRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) binding: Option<ForkPlanBinding>,
    pub(crate) key: String,
    pub(crate) digest: String,
    pub(crate) run_id: String,
    /// Required TTL origin; a stale sidecar must not pin a conflicting digest.
    pub(crate) created_at_unix: u64,
}
fn orphan_path_for_run(runs_dir: &Utf8PathBuf, run_id: &str) -> Utf8PathBuf {
    runs_dir.join(run_id).join("meta").join("idempotency.json")
}
/// Best-effort sidecar written after successful execution, before Ready.
pub(crate) fn write_orphan_bound(
    runs_dir: &Utf8PathBuf,
    key: &str,
    digest: &str,
    run_id: &str,
    binding: Option<&ForkPlanBinding>,
) -> Result<(), StoreError> {
    if run_id.is_empty()
        || run_id.contains('/')
        || run_id.contains('\\')
        || run_id.contains('\0')
        || run_id == "."
        || run_id == ".."
        || run_id == "idempotency"
    {
        return Err(StoreError::invalid(
            "write_orphan",
            runs_dir,
            "unsafe_run_id",
        ));
    }
    let path = orphan_path_for_run(runs_dir, run_id);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).at("create_dir", parent)?;
    }
    match read_bounded_idempotency_file(&path) {
        BoundedRead::Present(bytes) => {
            let existing: OrphanIdempotencyRecord = serde_json::from_slice(&bytes)
                .map_err(|e| StoreError::json("parse_orphan", &path, e))?;
            if (existing.binding.is_some() || binding.is_some())
                && (existing.key != key
                    || existing.digest != digest
                    || existing.run_id != run_id
                    || existing.binding.as_ref() != binding)
            {
                return Err(StoreError::invalid(
                    "validate_orphan",
                    &path,
                    "binding_conflict",
                ));
            }
            if binding.is_some() {
                return Ok(());
            }
        }
        BoundedRead::Unreadable(error) => return Err(error),
        BoundedRead::Absent => {}
    }
    let record = OrphanIdempotencyRecord {
        binding: binding.cloned(),
        key: key.to_string(),
        digest: digest.to_string(),
        run_id: run_id.to_string(),
        // Do not lose the recovery pointer by guessing time zero on clock failure.
        created_at_unix: store_time(&path)?,
    };
    let bytes =
        serde_json::to_vec(&record).map_err(|e| StoreError::json("serialize_orphan", &path, e))?;
    if bytes.len() as u64 > MAX_IDEMPOTENCY_FILE_BYTES {
        return Err(StoreError::invalid(
            "serialize_orphan",
            &path,
            "size_exceeded",
        ));
    }
    let tmp = path.with_extension(format!("tmp-{}", uuid::Uuid::now_v7()));
    let file = create_stage(&tmp).at("open_file", &tmp)?;
    let stage = write_stage(file, &tmp, &bytes)?;
    publish_stage(stage, &tmp, &path, "rename")?;
    if let Some(parent) = path.parent() {
        sync_store_dir(parent)?;
    }
    Ok(())
}
/// Best-effort, unlocked recovery scan after Ready loss. Return an unexpired
/// matching (run_id, digest); skip unknown corrupt sidecars with a warning,
/// but refuse mismatched run identities or duplicate associations. Concurrent
/// sidecar publication may be missed; commit ownership settles surplus runs.
/// Expired sidecars are skipped and best-effort removed.
#[cfg(test)]
pub(crate) fn find_orphan_run(
    runs_dir: &Utf8PathBuf,
    key: &str,
    ttl: std::time::Duration,
) -> Result<Option<(String, String)>, StoreError> {
    find_orphan_bound(runs_dir, key, ttl, None)?
        .map(|record| {
            if record.binding.is_some() {
                return Err(StoreError::invalid(
                    "validate_orphan",
                    runs_dir,
                    "binding_mismatch",
                ));
            }
            Ok((record.run_id, record.digest))
        })
        .transpose()
}
pub(crate) fn find_orphan_bound(
    runs_dir: &Utf8PathBuf,
    key: &str,
    ttl: std::time::Duration,
    binding: Option<&ForkPlanBinding>,
) -> Result<Option<OrphanIdempotencyRecord>, StoreError> {
    let entries = std::fs::read_dir(runs_dir).at("read_dir", runs_dir)?;
    let mut found: Option<OrphanIdempotencyRecord> = None;
    for entry in entries {
        let entry = entry.at("read_entry", runs_dir)?;
        let Some(file_name) = entry.file_name().to_str().map(str::to_owned) else {
            // Non-UTF8 run dirs never match a key via lossy conversion (E02).
            continue;
        };
        if file_name == "idempotency" || file_name.starts_with('.') {
            continue;
        }
        let file_type = entry
            .file_type()
            .map_err(|e| StoreError::io("file_type", &runs_dir.join(&file_name), e))?;
        if !file_type.is_dir() {
            continue;
        }
        let orphan_path = orphan_path_for_run(runs_dir, &file_name);
        let bytes = match read_bounded_idempotency_file(&orphan_path) {
            BoundedRead::Present(bytes) => bytes,
            BoundedRead::Absent => continue,
            BoundedRead::Unreadable(cause) => {
                tracing::warn!(
                    diagnostic_code = "idempotency_orphan_sidecar_unreadable",
                    operation = cause.operation, file = cause.file(),
                    run_id = %policy::sanitize_diagnostic_value(&file_name),
                    path = "meta/idempotency.json", cause = %cause,
                    "skipping unreadable orphan sidecar"
                );
                continue;
            }
        };
        let record: OrphanIdempotencyRecord = match serde_json::from_slice(&bytes) {
            Ok(record) => record,
            Err(error) => {
                if binding.is_some()
                    || serde_json::from_slice::<serde_json::Value>(&bytes)
                        .ok()
                        .is_some_and(|v| v.get("binding").is_some() || v["key"] == key)
                {
                    return Err(StoreError::json("parse_orphan", &orphan_path, error));
                }
                tracing::warn!(
                    diagnostic_code = "idempotency_orphan_sidecar_corrupt",
                    operation = "parse_orphan",
                    run_id = %policy::sanitize_diagnostic_value(&file_name),
                    path = "meta/idempotency.json", cause = ?error.classify(),
                    line = error.line(), column = error.column(),
                    "skipping corrupt orphan sidecar"
                );
                continue;
            }
        };
        if record.key != key {
            continue;
        }
        // TTL expiry: a stale sidecar never pins the key (E02).
        // Removal failures are warned, never silent (E02).
        {
            let now = store_time(&orphan_path)?;
            if now.saturating_sub(record.created_at_unix) >= ttl.as_secs().max(1) {
                if let Err(error) = std::fs::remove_file(orphan_path.as_std_path()) {
                    tracing::warn!(
                        diagnostic_code = "idempotency_orphan_sidecar_reap_failed",
                        operation = "remove_orphan",
                        run_id = %policy::sanitize_diagnostic_value(&file_name),
                        path = "meta/idempotency.json", cause = %io_cause(&error),
                        "failed to reap expired orphan sidecar"
                    );
                }
                continue;
            }
        }
        // The sidecar must name its own directory: a mismatched run id is
        // damage, never an adoption pointer.
        if record.run_id != file_name {
            return Err(StoreError::invalid(
                "validate_orphan",
                &orphan_path,
                "run_identity_mismatch",
            ));
        }
        // A key names at most one run with one digest: duplicate sidecars
        // for the same key with different runs or different digests are
        // damage, never readdir-order dependent (E02).
        if let Some(existing) = &found {
            let (existing_run, existing_digest) = (&existing.run_id, &existing.digest);
            if existing_run != &record.run_id
                || existing_digest != &record.digest
                || existing.binding != record.binding
            {
                return Err(StoreError::invalid(
                    "validate_orphan",
                    &orphan_path,
                    "duplicate_association",
                ));
            }
            continue;
        }
        found = Some(record);
    }
    Ok(found)
}
#[cfg(test)]
mod tests {
    use super::*;
    pub(super) use crate::server::error::capture_logs;

    fn temp_runs_dir(name: &str) -> Utf8PathBuf {
        let dir = Utf8PathBuf::from_path_buf(
            std::env::temp_dir().join(format!("idempotency-test-{name}-{}", uuid::Uuid::now_v7())),
        )
        .expect("temp dir should be UTF-8");
        std::fs::create_dir_all(dir.as_std_path()).expect("temp dir should be created");
        dir
    }

    /// Removes the temp root on drop so a failed assertion cannot leak test
    /// directories (E04).
    struct TempGuard(Utf8PathBuf);
    impl Drop for TempGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(self.0.as_std_path());
        }
    }

    #[cfg(unix)]
    #[test]
    fn idempotency_lock_unlocks_with_inherited_descriptor() {
        let runs = temp_runs_dir("metadata-lock-inherited");
        let _temp = TempGuard(runs.clone());
        let lock = acquire_idempotency_lock(&runs).unwrap();
        // try_clone shares the open file description, just as a pre-exec fork
        // does, without forking a multithreaded test process.
        let inherited = lock.0.try_clone().unwrap();
        drop(lock);
        let path = idempotency_dir(&runs).join(".idempotency.lock");
        let probe = open_no_follow(&path, true, true, false, false).unwrap();
        probe
            .try_lock()
            .expect("metadata lock must be released while an inherited descriptor stays open");
        drop(probe);
        drop(inherited);
    }

    #[tokio::test]
    async fn configured_lease_controls_adoption_and_wait_without_retiring_evidence() {
        use std::time::Duration;
        let runs = temp_runs_dir("configured-lease");
        let _temp = TempGuard(runs.clone());
        let key = "configured-key";
        let gate = ExecutionGate::try_acquire(&runs, key).unwrap().unwrap();
        let ttl = policy::IDEMPOTENCY_TTL;
        let long = IdempotencyTiming {
            pending_lease_secs: 120,
            peer_wait: Duration::from_millis(30),
            // Longer than wait: contention must stop at wait, not at poll.
            peer_poll: Duration::from_secs(10),
        };
        let claim = |digest, timing| {
            claim_durable_pending_for_target_gated(
                &gate,
                key,
                digest,
                Some("reserved".into()),
                ttl,
                timing,
                false,
            )
        };
        let ClaimOutcome::Owner {
            owner,
            generation,
            operation_id,
            ..
        } = claim("digest", long).unwrap()
        else {
            panic!("first claim must own");
        };
        let path = pending_path(&runs, key);
        let mut pending: DurablePendingRecord =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        pending.created_at_unix = now_unix().unwrap() - 10;
        std::fs::write(&path, serde_json::to_vec(&pending).unwrap()).unwrap();
        let evidence = std::fs::read(&path).unwrap();
        assert!(matches!(claim("digest", long).unwrap(), ClaimOutcome::Peer));
        assert_eq!(
            load_durable_pending_digest_result(&runs, key, long.pending_lease_secs)
                .unwrap()
                .as_deref(),
            Some("digest")
        );
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            wait_for_peer_ready(&runs, key, "digest", ttl, long),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.problem.status, 503);
        assert_eq!(std::fs::read(&path).unwrap(), evidence);
        let short = IdempotencyTiming {
            pending_lease_secs: 1,
            ..long
        };
        assert!(
            load_durable_pending_digest_result(&runs, key, short.pending_lease_secs)
                .unwrap()
                .is_none()
        );
        assert!(
            matches!(wait_for_peer_ready(&runs, key, "digest", ttl, short).await.unwrap(), WaitOutcome::RetryClaim { adopted_run_id: Some(id) } if id == "reserved")
        );
        assert!(matches!(
            claim("different", short).unwrap(),
            ClaimOutcome::Conflict
        ));
        assert_eq!(std::fs::read(&path).unwrap(), evidence);
        // Expiry is only an observation; the exact gate still excludes a peer.
        assert!(ExecutionGate::try_acquire(&runs, key).unwrap().is_none());
        let ClaimOutcome::Owner {
            owner: adopted_owner,
            generation: adopted_generation,
            run_id,
            operation_id: adopted_operation,
        } = claim("digest", short).unwrap()
        else {
            panic!("short lease must permit same-digest adoption under the gate");
        };
        assert_ne!(owner, adopted_owner);
        assert_eq!(adopted_generation, generation + 1);
        assert_eq!(adopted_operation, operation_id);
        assert_eq!(run_id.as_deref(), Some("reserved"));
        assert!(
            path.is_file(),
            "adoption replaces rather than deletes Pending evidence"
        );
    }

    #[cfg(unix)]
    #[test]
    fn fifo_records_fail_closed_without_blocking() {
        const CHILD_ROOT: &str = "QCG_IDEMPOTENCY_FIFO_TEST_ROOT";
        if let Some(root) = std::env::var_os(CHILD_ROOT) {
            let runs_dir = Utf8PathBuf::from_path_buf(root.into()).expect("UTF-8 test root");
            std::fs::create_dir_all(idempotency_dir(&runs_dir)).unwrap();
            for (key, path) in [
                ("ready-fifo", idempotency_path(&runs_dir, "ready-fifo")),
                ("pending-fifo", pending_path(&runs_dir, "pending-fifo")),
            ] {
                let name = std::ffi::CString::new(path.as_str()).unwrap();
                // No writer is ever opened: a blocking read-open cannot finish.
                assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
                match read_bounded_idempotency_file(&path) {
                    BoundedRead::Unreadable(error) => {
                        assert!(error.to_string().contains("not a regular file"), "{error}");
                    }
                    _ => panic!("FIFO must be unreadable, not absent or a record"),
                }
                let error = claim_pending(&runs_dir, key, "digest", "run-A")
                    .expect_err("claim must fail closed on a FIFO record");
                assert_eq!(error.problem.status, 500);
                assert_eq!(error.problem.detail, "An internal error occurred.");
                assert!(
                    !error.problem.detail.contains(path.as_str()),
                    "FIFO path leaked through the public error"
                );
                // The failed snapshot must release the shared admission lock.
                assert!(matches!(
                    claim_pending(&runs_dir, &format!("unrelated-{key}"), "digest", "run-B"),
                    Ok(ClaimOutcome::Owner { .. })
                ));
            }
            std::fs::write(runs_dir.join("checked"), b"ok").unwrap();
            return;
        }

        // A regression may block inside openat while holding the claim lock.
        // Only the child performs those calls; the parent owns cleanup and
        // kills/reaps it on a short deadline, never stranding the test suite.
        let runs_dir = temp_runs_dir("fifo-records");
        let _guard = TempGuard(runs_dir.clone());
        // libtest names omit the crate-name prefix from module_path!().
        let name = concat!(
            module_path!(),
            "::fifo_records_fail_closed_without_blocking"
        )
        .split_once("::")
        .unwrap()
        .1;
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--nocapture"])
            .env(CHILD_ROOT, runs_dir.as_str())
            .spawn()
            .expect("spawn isolated FIFO reader");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    assert!(status.success(), "FIFO child failed: {status}");
                    assert!(
                        runs_dir.join("checked").is_file(),
                        "child must run the test"
                    );
                    break;
                }
                Ok(None) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                    continue;
                }
                result => {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("FIFO child timed out or could not be polled: {result:?}");
                }
            }
        }
    }

    /// Claims `key` for `digest` under the live default idempotency TTL. The
    /// runs directory, key, frozen TTL, and always-present reserved run id
    /// are the shared shape every claim test needs; only the digest and the
    /// reserved run id differ. The raw `Result` is returned so a caller can
    /// `match` on the outcome instead of unwrapping.
    fn claim_pending(
        runs_dir: &Utf8PathBuf,
        key: &str,
        digest: &str,
        reserved_run_id: &str,
    ) -> Result<ClaimOutcome, ApiHttpError> {
        claim_durable_pending(
            runs_dir,
            key,
            digest,
            Some(reserved_run_id.to_string()),
            policy::IDEMPOTENCY_TTL,
            &IdempotencySweep::default(),
        )
    }

    /// Publishes the Ready record for an owned claim under the live default
    /// idempotency TTL. The runs directory, key, and frozen TTL are the shared
    /// shape; only the digest, run id, owner, and generation differ. The raw
    /// `Result` is returned so a caller can `match`, `expect`, or `expect_err`
    /// on it without a silent unwrap.
    fn store_ready(
        runs_dir: &Utf8PathBuf,
        key: &str,
        digest: &str,
        run_id: &str,
        owner: &str,
        generation: u64,
    ) -> Result<String, StoreReadyError> {
        store_durable_ready(
            runs_dir,
            key,
            digest,
            run_id,
            owner,
            generation,
            policy::IDEMPOTENCY_TTL,
        )
        .map(|record| record.run_id)
    }

    /// Exercise the real cache constructor and pruning with a controlled wall
    /// clock, without advancing monotonic time or sleeping near a deadline.
    fn assert_cache_keeps_deadline(record: DurableIdempotencyRecord, created: u64) {
        use super::super::config::{IdempotencyEntry, prune_idempotency};
        use std::{collections::BTreeMap, time::Instant};

        assert_eq!(record.created_at_unix, created);
        let key = record.key.clone();
        let mut cache = BTreeMap::from([(key.clone(), IdempotencyEntry::ready(record))]);
        let ttl = policy::IDEMPOTENCY_TTL;
        let deadline = created + ttl.as_secs();
        let now = Instant::now();
        prune_idempotency(&mut cache, now, deadline - 1, ttl, 2);
        assert!(cache.contains_key(&key), "last retained second must replay");
        prune_idempotency(&mut cache, now, deadline, ttl, 2);
        assert!(cache.is_empty(), "cache insertion must not restart the TTL");
    }

    #[test]
    fn fresh_cache_expires_at_the_persisted_ready_boundary() {
        let runs_dir = temp_runs_dir("ready-cache-deadline");
        let _guard = TempGuard(runs_dir.clone());
        let created = 1_000_000;
        let record = DurableIdempotencyRecord {
            binding: None,
            publication_id: Some(uuid::Uuid::now_v7().to_string()),
            key: "near-expired".into(),
            digest: "digest".into(),
            run_id: "run-A".into(),
            created_at_unix: created,
            generation: 7,
        };
        std::fs::create_dir_all(idempotency_dir(&runs_dir)).expect("idempotency directory");
        let path = idempotency_path(&runs_dir, &record.key);
        let bytes = serde_json::to_vec(&record).expect("serialize Ready");
        std::fs::write(&path, &bytes).expect("persist near-expired Ready");
        let ttl = policy::IDEMPOTENCY_TTL;
        let deadline = created + ttl.as_secs();
        let loaded = load_durable_ready_at(&runs_dir, &record.key, ttl, || Ok(deadline - 1))
            .expect("fresh reader")
            .expect("still retained");
        assert_cache_keeps_deadline(loaded, created);
        for now in [deadline, deadline + 1] {
            assert!(
                load_durable_ready_at(&runs_dir, &record.key, ttl, || Ok(now))
                    .expect("expired reader")
                    .is_none()
            );
        }
        assert_eq!(
            std::fs::read(path).expect("observation never deletes"),
            bytes
        );
    }

    #[tokio::test]
    async fn waiter_claim_and_commit_winner_keep_the_ready_timestamp() {
        let runs_dir = temp_runs_dir("ready-protocol-deadline");
        let _guard = TempGuard(runs_dir.clone());
        let key = "key-ready-deadline";
        let (owner, generation) = claim_owner(&runs_dir, key, "digest", "run-A");
        let ttl = policy::IDEMPOTENCY_TTL;
        let before = now_unix().expect("clock");
        let mut record =
            store_durable_ready(&runs_dir, key, "digest", "run-A", &owner, generation, ttl)
                .expect("new local commit");
        let after = now_unix().expect("clock");
        assert!((before..=after).contains(&record.created_at_unix));
        let persisted = load_durable_ready_result(&runs_dir, key, ttl)
            .expect("read")
            .expect("Ready");
        assert_eq!(record.created_at_unix, persisted.created_at_unix);
        assert_cache_keeps_deadline(record.clone(), record.created_at_unix);

        // A 23-hour-old record leaves an hour of real time for the protocol
        // calls; its final second and exact expiry are checked by virtual
        // timestamps above. No scheduling race or arbitrary sleep is needed.
        let created = before - ttl.as_secs() + 3600;
        record.created_at_unix = created;
        let path = idempotency_path(&runs_dir, key);
        let bytes = serde_json::to_vec(&record).expect("serialize old Ready");
        std::fs::write(&path, &bytes).expect("age Ready");

        let WaitOutcome::Ready(waited) =
            wait_for_peer_ready(&runs_dir, key, "digest", ttl, IdempotencyTiming::DEFAULT)
                .await
                .expect("same-digest waiter")
        else {
            panic!("Ready must win")
        };
        assert_cache_keeps_deadline(waited, created);
        let ClaimOutcome::Ready(claimed) =
            claim_pending(&runs_dir, key, "digest", "run-B").expect("claim observes Ready")
        else {
            panic!("Ready must win")
        };
        assert_cache_keeps_deadline(claimed, created);
        // Both commit convergence arms must return the original record:
        // a matching live reservation, then an absent (released) reservation.
        let winner =
            store_durable_ready(&runs_dir, key, "digest", "run-A", &owner, generation, ttl)
                .expect("commit with live reservation");
        assert_eq!(winner.run_id, "run-A");
        assert_cache_keeps_deadline(winner, created);
        release_durable_pending(&runs_dir, key, &owner, generation).expect("release reservation");
        let winner = store_durable_ready(
            &runs_dir,
            key,
            "digest",
            "run-surplus",
            &owner,
            generation,
            ttl,
        )
        .expect("commit adopts existing winner");
        assert_eq!(winner.run_id, "run-A");
        assert_cache_keeps_deadline(winner, created);
        assert_eq!(std::fs::read(path).expect("winner unchanged"), bytes);
    }

    /// Rewrites the live pending claim for `key` with `created_at_unix: 0`, so
    /// a test reaches the adoption path without sleeping out the real TTL. The
    /// read-modify-write, JSON encoding, and write step are the shared shape;
    /// the caller only names the key whose claim must look expired.
    fn expire_pending_claim(runs_dir: &Utf8PathBuf, key: &str) {
        let path = pending_path(runs_dir, key);
        let mut record: DurablePendingRecord =
            serde_json::from_slice(&std::fs::read(path.as_std_path()).expect("claim readable"))
                .expect("claim parses");
        record.created_at_unix = 0;
        std::fs::write(
            path.as_std_path(),
            serde_json::to_vec(&record).expect("record serializes"),
        )
        .expect("aged claim should write");
    }

    #[tokio::test]
    async fn corrupt_ready_fails_fast_instead_of_waiting_out_the_deadline() {
        // E02: publishes are temp + rename, so a corrupt Ready record is
        // real damage, never a torn write. The waiter must fail fast
        // instead of hanging 30 s for the same 500.
        let runs_dir = temp_runs_dir("corrupt-wait");
        let _temp_guard = TempGuard(runs_dir.clone());
        let key = "key-1";
        std::fs::create_dir_all(idempotency_dir(&runs_dir).as_std_path())
            .expect("idempotency dir should be created");
        std::fs::write(
            idempotency_path(&runs_dir, key).as_std_path(),
            b"{not valid json",
        )
        .expect("corrupt record should be written");
        let started = tokio::time::Instant::now();
        let Err(error) = wait_for_peer_ready(
            &runs_dir,
            key,
            "d",
            policy::IDEMPOTENCY_TTL,
            IdempotencyTiming::DEFAULT,
        )
        .await
        else {
            panic!("a corrupt Ready record must fail the wait");
        };
        assert_eq!(error.problem.status, 500);
        assert_eq!(error.problem.code, "internal_error");
        assert_eq!(error.problem.detail, "An internal error occurred.");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(25),
            "the waiter must fail fast, not wait out the deadline: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn pending_owner_recheck_distinguishes_current_superseded_and_gone() {
        // E02: the pre-execution recheck must tell an intact claim from a
        // replaced or vanished one so a descheduled owner never executes a
        // stale reservation.
        let runs_dir = temp_runs_dir("owner-recheck");
        let _temp_guard = TempGuard(runs_dir.clone());
        let key = "key-1";
        std::fs::create_dir_all(idempotency_dir(&runs_dir).as_std_path())
            .expect("idempotency dir should be created");
        // No claim file at all: absent, never current.
        assert!(matches!(
            check_pending_owner(&runs_dir, key, "nobody", 1, "d"),
            Ok(OwnerCheck::Absent)
        ));
        let claim = |owner: &str, generation: u64| DurablePendingRecord {
            binding: None,
            operation_id: uuid::Uuid::now_v7().to_string(),
            key: key.into(),
            digest: "d".into(),
            run_id: None,
            owner: owner.into(),
            created_at_unix: now_unix().expect("test clock should be after the Unix epoch"),
            generation,
        };
        std::fs::write(
            pending_path(&runs_dir, key).as_std_path(),
            serde_json::to_vec(&claim("A", 1)).expect("claim should serialize"),
        )
        .expect("claim A should be written");
        assert!(matches!(
            check_pending_owner(&runs_dir, key, "A", 1, "d"),
            Ok(OwnerCheck::Current)
        ));
        // Same owner, superseded generation: another owner adopted since.
        assert!(matches!(
            check_pending_owner(&runs_dir, key, "A", 0, "d"),
            Ok(OwnerCheck::Superseded)
        ));
        // Same identity but different content: the commit would refuse,
        // so the pre-execution check already reports superseded.
        assert!(matches!(
            check_pending_owner(&runs_dir, key, "A", 1, "other"),
            Ok(OwnerCheck::Superseded)
        ));
        // Successor's claim: foreign to A.
        std::fs::write(
            pending_path(&runs_dir, key).as_std_path(),
            serde_json::to_vec(&claim("B", 2)).expect("claim should serialize"),
        )
        .expect("claim B should be written");
        assert!(matches!(
            check_pending_owner(&runs_dir, key, "A", 1, "d"),
            Ok(OwnerCheck::Superseded)
        ));
        assert!(matches!(
            check_pending_owner(&runs_dir, key, "B", 2, "d"),
            Ok(OwnerCheck::Current)
        ));
        // Corrupt content fails closed instead of reading as gone.
        std::fs::write(
            pending_path(&runs_dir, key).as_std_path(),
            b"{not valid json",
        )
        .expect("corrupt claim should be written");
        assert!(
            check_pending_owner(&runs_dir, key, "B", 2, "d").is_err(),
            "a corrupt claim must fail the recheck, not read as gone"
        );
    }

    #[test]
    fn pending_owner_recheck_verifies_key_and_expiry_fail_closed() {
        // The gate-aware recheck verifies key equality through the shared
        // classifier, not just owner+generation+digest. A foreign-key file
        // fails closed (never Current/Superseded). An expired claim whose
        // key/digest/owner/generation still match remains Current while its
        // gate is held, because no gate-aware successor could have replaced
        // it; mismatched expired identities are still superseded.
        let runs_dir = temp_runs_dir("owner-key-expiry");
        let _temp_guard = TempGuard(runs_dir.clone());
        let key = "key-1";
        std::fs::create_dir_all(idempotency_dir(&runs_dir).as_std_path())
            .expect("idempotency dir should be created");
        // Foreign-key file: key field differs from the lookup key.
        let foreign = DurablePendingRecord {
            binding: None,
            operation_id: uuid::Uuid::now_v7().to_string(),
            key: "other".into(),
            digest: "d".into(),
            run_id: None,
            owner: "A".into(),
            created_at_unix: now_unix().expect("test clock should be after the Unix epoch"),
            generation: 1,
        };
        std::fs::write(
            pending_path(&runs_dir, key).as_std_path(),
            serde_json::to_vec(&foreign).expect("claim should serialize"),
        )
        .expect("foreign claim should be written");
        assert!(
            check_pending_owner(&runs_dir, key, "A", 1, "d").is_err(),
            "a foreign-key file must fail the recheck, never read as owned"
        );
        assert!(
            pending_path(&runs_dir, key).as_std_path().exists(),
            "a foreign-key file must survive the failed recheck for the operator"
        );
        // Expired claim with matching identity: still Current while its
        // gate is held; mismatched identities are still superseded. Each
        // `check_pending_owner` call acquires the same key's gate, so the
        // exact holder cannot have been replaced between aging and recheck.
        let expired = DurablePendingRecord {
            binding: None,
            operation_id: uuid::Uuid::now_v7().to_string(),
            key: key.into(),
            digest: "d".into(),
            run_id: Some("run-A".into()),
            owner: "A".into(),
            created_at_unix: 0,
            generation: 1,
        };
        std::fs::write(
            pending_path(&runs_dir, key).as_std_path(),
            serde_json::to_vec(&expired).expect("claim should serialize"),
        )
        .expect("expired claim should be written");
        assert!(
            matches!(
                check_pending_owner(&runs_dir, key, "A", 1, "d"),
                Ok(OwnerCheck::Current)
            ),
            "an expired exact claim must remain current while its gate is held"
        );
        assert!(
            matches!(
                check_pending_owner(&runs_dir, key, "B", 1, "d"),
                Ok(OwnerCheck::Superseded)
            ),
            "an expired claim with a foreign owner must read as superseded"
        );
        assert!(
            matches!(
                check_pending_owner(&runs_dir, key, "A", 2, "d"),
                Ok(OwnerCheck::Superseded)
            ),
            "an expired claim with a superseded generation must read as superseded"
        );
        assert!(
            matches!(
                check_pending_owner(&runs_dir, key, "A", 1, "other"),
                Ok(OwnerCheck::Superseded)
            ),
            "an expired claim with a different digest must read as superseded"
        );
    }

    #[test]
    fn gate_held_expired_exact_claim_may_still_publish_ready() {
        // Gate-aware expiry: aging the exact claim while its gate is held
        // must not refuse the holder. The gate is acquired once and retained
        // across aging, recheck and commit, so no gate-aware successor could
        // have replaced the claim. Mismatched identities are still refused
        // and publish nothing.
        let runs_dir = temp_runs_dir("gate-held-expiry-commit");
        let _guard = TempGuard(runs_dir.clone());
        let ttl = policy::IDEMPOTENCY_TTL;
        let sweep = IdempotencySweep::default();
        // Exact holder: claim, age past the 60s timestamp while holding the
        // gate, then recheck Current and publish Ready.
        let key = "gate-expiry-exact";
        let gate = ExecutionGate::try_acquire(&runs_dir, key)
            .expect("gate should acquire")
            .expect("gate should be free");
        let (owner, generation) = match claim_durable_pending_gated(
            &gate,
            key,
            "digest",
            Some("run-A".into()),
            ttl,
            &sweep,
        )
        .expect("claim should succeed")
        {
            ClaimOutcome::Owner {
                owner, generation, ..
            } => (owner, generation),
            other => panic!("expected owner, got {other:?}"),
        };
        expire_pending_claim(&runs_dir, key);
        assert!(
            matches!(
                check_pending_owner_gated(&gate, key, &owner, generation, "digest"),
                Ok(OwnerCheck::Current)
            ),
            "aged exact claim must remain current while its gate is held"
        );
        let committed =
            store_durable_ready_gated(&gate, key, "digest", "run-A", &owner, generation, ttl)
                .expect("aged exact claim must publish Ready while its gate is held");
        assert_eq!(committed.run_id, "run-A");
        assert_eq!(committed.digest, "digest");
        drop(gate);
        // Mismatched holder: same aging, but a foreign owner, generation,
        // digest or run id must still be refused and publish nothing.
        let key = "gate-expiry-mismatch";
        let gate = ExecutionGate::try_acquire(&runs_dir, key)
            .expect("gate should acquire")
            .expect("gate should be free");
        let (owner, generation) = match claim_durable_pending_gated(
            &gate,
            key,
            "digest",
            Some("run-A".into()),
            ttl,
            &sweep,
        )
        .expect("claim should succeed")
        {
            ClaimOutcome::Owner {
                owner, generation, ..
            } => (owner, generation),
            other => panic!("expected owner, got {other:?}"),
        };
        expire_pending_claim(&runs_dir, key);
        assert!(
            matches!(
                check_pending_owner_gated(&gate, key, "foreign-owner", generation, "digest"),
                Ok(OwnerCheck::Superseded)
            ),
            "aged foreign owner must read as superseded"
        );
        for (mismatched_owner, mismatched_generation, mismatched_digest, mismatched_run) in [
            ("foreign-owner", generation, "digest", "run-A"),
            (owner.as_str(), generation + 1, "digest", "run-A"),
            (owner.as_str(), generation, "other-digest", "run-A"),
            (owner.as_str(), generation, "digest", "run-other"),
        ] {
            let error = store_durable_ready_gated(
                &gate,
                key,
                mismatched_digest,
                mismatched_run,
                mismatched_owner,
                mismatched_generation,
                ttl,
            )
            .expect_err("mismatched aged claim must be refused");
            assert!(
                matches!(error, StoreReadyError::Storage(_)),
                "mismatch refusal must be storage-typed, got: {error}"
            );
        }
        assert!(
            load_durable_ready_result(&runs_dir, key, ttl)
                .expect("load should not fail")
                .is_none(),
            "refused mismatched commits must publish no Ready"
        );
    }

    #[test]
    fn pending_digest_lookup_is_read_only_and_reports_live_claims() {
        let runs_dir = temp_runs_dir("pending-digest-read");
        let _temp_guard = TempGuard(runs_dir.clone());
        let key = "pending-read";
        let digest = "reviewed-package-digest";
        let outcome = claim_pending(&runs_dir, key, digest, "run-pending-read")
            .expect("durable pending claim should be created");
        assert!(matches!(outcome, ClaimOutcome::Owner { .. }));
        let path = pending_path(&runs_dir, key);
        let before = std::fs::read(path.as_std_path()).expect("pending record bytes");

        assert_eq!(
            load_durable_pending_digest_result(
                &runs_dir,
                key,
                IdempotencyTiming::DEFAULT.pending_lease_secs
            )
            .expect("read-only pending lookup should succeed"),
            Some(digest.to_string())
        );
        assert_eq!(
            std::fs::read(path.as_std_path()).expect("pending record remains present"),
            before,
            "lookup must not mutate or reap the pending record"
        );
    }

    #[test]
    fn ready_and_orphan_parse_errors_keep_location_without_record_values() {
        let root = TempGuard(temp_runs_dir("record-log"));
        let key = "PRIVATE_KEY";
        let ready = idempotency_path(&root.0, key);
        let orphan = orphan_path_for_run(&root.0, "run");
        for path in [&ready, &orphan] {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(
                path,
                br#"{"key":"PRIVATE_KEY","created_at_unix":"PRIVATE_VALUE"}"#,
            )
            .unwrap();
        }
        let ttl = policy::IDEMPOTENCY_TTL;
        let (error, logs) =
            capture_logs(|| claim_pending(&root.0, key, "digest", "run").unwrap_err());
        assert_eq!(error.problem.detail, "An internal error occurred.");
        for field in [
            "idempotency_record_load_error",
            "parse_ready",
            ready.file_name().unwrap(),
            "json_Data at 1:",
        ] {
            assert!(logs.contains(field), "{logs}");
        }
        assert!(!logs.contains("PRIVATE_"));
        let failure = find_orphan_bound(&root.0, key, ttl, None).unwrap_err();
        assert_eq!(failure.operation, "parse_orphan");
        assert_eq!(failure.file(), orphan.file_name());
        assert!(failure.to_string().starts_with("json_Data at 1:"));
        assert!(!format!("{failure:?}").contains("PRIVATE_"));
    }

    #[test]
    fn pending_digest_failure_preserves_context_not_record_values() {
        let root = TempGuard(temp_runs_dir("pending-log"));
        let key = "PRIVATE_KEY";
        let path = pending_path(&root.0, key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            &path,
            br#"{"generation":"PRIVATE_VALUE","operation_id":"00000000-0000-0000-0000-000000000000"}"#,
        )
        .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (error, logs) = capture_logs(|| {
            runtime
                .block_on(super::super::load_pending_digest_async(
                    root.0.clone(),
                    key.into(),
                    60,
                ))
                .unwrap_err()
        });
        assert_eq!(error.problem.detail, "An internal error occurred.");
        for field in [
            "parse_pending",
            "json_Data at 1:",
            path.file_name().unwrap(),
        ] {
            assert!(logs.contains(field), "{logs}");
        }
        assert!(!logs.contains("PRIVATE_"));
    }

    #[test]
    fn ready_publication_and_exact_convergence_retire_pending() {
        let runs = temp_runs_dir("ready-retirement");
        let _guard = TempGuard(runs.clone());
        let (owner, generation) = claim_owner(&runs, "key", "digest", "run");
        let pending = pending_path(&runs, "key");
        let original = std::fs::read(&pending).unwrap();
        store_ready(&runs, "key", "digest", "run", &owner, generation).unwrap();
        assert!(!pending.exists());
        let ready = std::fs::read(idempotency_path(&runs, "key")).unwrap();
        // Simulate interruption after Ready publication but before retirement.
        std::fs::write(&pending, original).unwrap();
        store_ready(&runs, "key", "digest", "run", &owner, generation).unwrap();
        assert!(!pending.exists());
        assert_eq!(
            std::fs::read(idempotency_path(&runs, "key")).unwrap(),
            ready
        );
    }

    #[test]
    fn ready_convergence_preserves_nonmatching_pending_evidence() {
        let runs = temp_runs_dir("ready-retirement-mismatch");
        let _guard = TempGuard(runs.clone());
        let (owner, generation) = claim_owner(&runs, "key", "digest", "run");
        let path = pending_path(&runs, "key");
        let original: DurablePendingRecord =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        store_ready(&runs, "key", "digest", "run", &owner, generation).unwrap();
        let ready = std::fs::read(idempotency_path(&runs, "key")).unwrap();
        for field in ["key", "digest", "run_id", "owner", "generation", "corrupt"] {
            let mut pending = serde_json::to_value(&original).unwrap();
            pending[field] = if field == "generation" {
                serde_json::json!(generation + 1)
            } else {
                serde_json::json!("different")
            };
            let bytes = if field == "corrupt" {
                b"{torn".to_vec()
            } else {
                serde_json::to_vec(&pending).unwrap()
            };
            std::fs::write(&path, &bytes).unwrap();
            assert!(store_ready(&runs, "key", "digest", "run", &owner, generation).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), bytes, "{field}");
            assert_eq!(
                std::fs::read(idempotency_path(&runs, "key")).unwrap(),
                ready
            );
        }
        // A claim matching the caller but not the existing Ready may converge
        // under the existing protocol, but cannot retire unresolved evidence.
        for (run, next_generation) in [("other-run", generation), ("run", generation + 1)] {
            let mut pending = original.clone();
            pending.run_id = Some(run.into());
            pending.generation = next_generation;
            let bytes = serde_json::to_vec(&pending).unwrap();
            std::fs::write(&path, &bytes).unwrap();
            store_ready(&runs, "key", "digest", run, &owner, next_generation).unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
            assert_eq!(
                std::fs::read(idempotency_path(&runs, "key")).unwrap(),
                ready
            );
        }
    }

    #[test]
    fn ready_present_unusable_pending_is_refused_not_converged() {
        // E02: the Ready-present Absent-vs-Unusable asymmetry is intentional:
        // Absent (no information) converges onto the committed run, while
        // Unusable (positive evidence of damage) fails closed. This test
        // pins the rejection so a future refactor cannot silently converge
        // corrupt claims onto a mismatched run id.
        let runs_dir = temp_runs_dir("ready-unusable");
        let _temp_guard = TempGuard(runs_dir.clone());
        let key = "key-ready-unusable";
        let (owner, generation) = claim_owner(&runs_dir, key, "digest", "run-A");
        store_ready(&runs_dir, key, "digest", "run-A", &owner, generation)
            .expect("ready commit should succeed");
        // Release the live claim so the commit path observes a chosen
        // pending state; Absent must converge.
        release_durable_pending(&runs_dir, key, &owner, generation)
            .expect("release should succeed");
        let converged = store_ready(&runs_dir, key, "digest", "run-A", &owner, generation)
            .expect("absent reservation with committed Ready must converge");
        assert_eq!(converged, "run-A");
        // Corrupt the pending file: same Ready present, pending Unusable.
        std::fs::write(pending_path(&runs_dir, key).as_std_path(), b"{torn")
            .expect("torn claim should be written");
        let error = store_ready(&runs_dir, key, "digest", "run-A", &owner, generation)
            .expect_err("unusable pending with committed Ready must be refused, not converged");
        assert!(
            matches!(error, StoreReadyError::Storage(_)),
            "unusable refusal must be storage-typed: {error}"
        );
        assert!(
            error.to_string().contains("json_"),
            "unusable refusal must name the damage: {error}"
        );
    }

    #[test]
    fn release_never_deletes_a_foreign_key_file() {
        // E02: a foreign-key file (hash-path collision or planted damage)
        // must never be deleted by a mismatched release claim. The release
        // fails closed and the file survives for the operator.
        let runs_dir = temp_runs_dir("foreign-key-release");
        let _temp_guard = TempGuard(runs_dir.clone());
        let key = "key-1";
        std::fs::create_dir_all(idempotency_dir(&runs_dir).as_std_path())
            .expect("idempotency dir should be created");
        let foreign = DurablePendingRecord {
            binding: None,
            operation_id: uuid::Uuid::now_v7().to_string(),
            key: "other".into(),
            digest: "d".into(),
            run_id: None,
            owner: "o".into(),
            created_at_unix: now_unix().expect("test clock should be after the Unix epoch"),
            generation: 1,
        };
        std::fs::write(
            pending_path(&runs_dir, key).as_std_path(),
            serde_json::to_vec(&foreign).expect("record should serialize"),
        )
        .expect("foreign claim should be written");
        let error = release_durable_pending(&runs_dir, key, "o", 1)
            .expect_err("a foreign-key release must fail closed");
        assert!(
            error.to_string() == "key_hash_mismatch",
            "foreign-key refusal must name the mismatch: {error}"
        );
        assert!(
            pending_path(&runs_dir, key).as_std_path().exists(),
            "a foreign-key file must survive a mismatched release"
        );
    }

    #[test]
    fn stale_release_never_removes_a_successor_claim() {
        // C01: owner A reads its claim (owner=A, generation=1), stalls,
        // and owner B adopts and publishes (owner=B, generation=2). A's
        // late release must compare under the lock and leave B's claim.
        // The same holds for a superseded generation under the live
        // owner's own id.
        let runs_dir = temp_runs_dir("stale-release");
        let key = "key-1";
        std::fs::create_dir_all(idempotency_dir(&runs_dir).as_std_path())
            .expect("idempotency dir should be created");
        let claim = |owner: &str, generation: u64| DurablePendingRecord {
            binding: None,
            operation_id: uuid::Uuid::now_v7().to_string(),
            key: key.into(),
            digest: "d".into(),
            run_id: None,
            owner: owner.into(),
            created_at_unix: now_unix().expect("test clock should be after the Unix epoch"),
            generation,
        };
        std::fs::write(
            pending_path(&runs_dir, key).as_std_path(),
            serde_json::to_vec(&claim("A", 1)).expect("claim should serialize"),
        )
        .expect("claim A should be written");
        // Successor publishes after A's read.
        std::fs::write(
            pending_path(&runs_dir, key).as_std_path(),
            serde_json::to_vec(&claim("B", 2)).expect("claim should serialize"),
        )
        .expect("claim B should be written");
        release_durable_pending(&runs_dir, key, "A", 1).expect("release should not fail");
        release_durable_pending(&runs_dir, key, "B", 3)
            .expect("superseded generation should not fail");
        release_durable_pending(&runs_dir, key, "someone-else", 2)
            .expect("foreign owner should not fail");
        let survivor: DurablePendingRecord = serde_json::from_slice(
            &std::fs::read(pending_path(&runs_dir, key).as_std_path())
                .expect("claim file should survive"),
        )
        .expect("claim should parse");
        assert_eq!(
            survivor.owner, "B",
            "successor claim must survive a stale release"
        );
        assert_eq!(survivor.generation, 2);
        // The matching owner+generation still releases.
        release_durable_pending(&runs_dir, key, "B", 2).expect("release should not fail");
        assert!(
            !pending_path(&runs_dir, key).as_std_path().exists(),
            "matching release must remove the claim"
        );
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[test]
    fn execution_error_crosses_worker_with_safe_context_and_generic_response() {
        let root = TempGuard(temp_runs_dir("gate-log"));
        let runs = root.0.join("PASSWORD");
        let key = "PRIVATE_REQUEST_CONTENT";
        let registry = idempotency_dir(&runs).join(".execution-registry.lock");
        std::fs::create_dir_all(&registry).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (error, logs) = capture_logs(|| {
            runtime
                .block_on(super::super::acquire_execution_gate(
                    runs,
                    key.into(),
                    key.into(),
                    IdempotencyTiming::DEFAULT,
                ))
                .err()
                .unwrap()
        });
        assert_eq!(error.problem.status, 500);
        assert!(!format!("{error:?}").contains(".execution"));
        for field in [
            "idempotency_execution_gate_failed",
            "open_lock",
            ".execution-registry.lock",
            "[REDACTED]",
        ] {
            assert!(logs.contains(field), "{logs}");
        }
        #[cfg(unix)]
        assert!(
            logs.contains("IsADirectory") && logs.contains("os error"),
            "{logs}"
        );
        assert!(!logs.contains(key) && !logs.contains("PASSWORD"));
        let (_, logs) = capture_logs(|| {
            StoreError::io("open_lock", &registry, io::Error::other(key)).gate_http()
        });
        assert!(logs.contains("Other") && !logs.contains(key));
    }

    #[test]
    fn internal_logs_report_os_failure_without_custom_error_text() {
        let sentinel = "PRIVATE_CUSTOM_IO_DETAIL";
        let (_, logs) = capture_logs(|| {
            ApiHttpError::internal("open_artifact", io::Error::from_raw_os_error(2));
            ApiHttpError::internal(
                "list_mcp_servers",
                service::ServiceError::Io(io::Error::other(sentinel)),
            );
            ApiHttpError::from_api(
                "read_generator_asset",
                api::ApiError::internal(format!("invalid graph: {sentinel}")),
            );
            use crate::server::artifact_response::{ArtifactResponseBudget, serialize_json};
            let invalid = std::collections::BTreeMap::from([((1, 2), sentinel)]);
            let err = serialize_json(&invalid, 1024, &ArtifactResponseBudget::new(None).unwrap())
                .unwrap_err();
            assert_eq!(err.problem.detail, "An internal error occurred.");
        });
        assert!(logs.contains("open_artifact") && logs.contains("os error 2"));
        for field in [
            "Other",
            "api_internal",
            "measure_json_response",
            "artifact_response.rs:",
            "json_Syntax",
        ] {
            assert!(logs.contains(field), "{logs}");
        }
        assert!(
            !logs.contains("core/src")
                && !logs.contains(sentinel)
                && !logs.contains("generator_graph_validation_error")
        );
    }

    #[test]
    fn ready_retirement_logs_categories_not_corrupt_pending_values() {
        let runs_dir = temp_runs_dir("ready-retirement-log-private-value");
        let _guard = TempGuard(runs_dir.clone());
        std::fs::create_dir_all(idempotency_dir(&runs_dir).as_std_path())
            .expect("idempotency directory should be created");
        let key = "ready-retirement-log-key";
        let ready = DurableIdempotencyRecord {
            binding: None,
            key: key.into(),
            digest: "digest".into(),
            run_id: "run".into(),
            created_at_unix: 1,
            generation: 1,
            publication_id: None,
        };
        let marker = "private-pending-value-sentinel";
        let corrupt = serde_json::to_vec(&serde_json::json!({
            "key": key,
            "digest": "digest",
            "run_id": "run",
            "operation_id": "operation",
            "owner": "owner",
            "created_at_unix": 1,
            "generation": marker
        }))
        .expect("corrupt value should serialize");
        let path = pending_path(&runs_dir, key);
        std::fs::write(path.as_std_path(), &corrupt).expect("corrupt pending should be written");

        let (retired, logs) = capture_logs(|| retire_ready_pending(&runs_dir, &ready, None));
        assert!(
            !retired.expect("ambiguous pending should be retained"),
            "corrupt Pending must remain unresolved"
        );
        assert!(
            logs.contains("idempotency_ready_pending_corrupt"),
            "expected static corruption category in logs: {logs}"
        );
        assert!(
            !logs.contains(marker),
            "untrusted pending value leaked into logs: {logs}"
        );
        assert!(
            !logs.contains(runs_dir.as_str()),
            "private fixture path leaked into logs: {logs}"
        );
        assert_eq!(
            std::fs::read(path.as_std_path()).expect("ambiguous pending evidence remains"),
            corrupt
        );
    }

    #[test]
    fn ready_retirement_sync_failure_preserves_cause_and_restores_pending() {
        let runs_dir = temp_runs_dir("ready-retirement-sync-error");
        let _guard = TempGuard(runs_dir.clone());
        std::fs::create_dir_all(idempotency_dir(&runs_dir).as_std_path())
            .expect("idempotency directory should be created");
        let key = "ready-retirement-sync-key";
        let binding: ForkPlanBinding = serde_json::from_value(serde_json::json!({
            "binding_version": 1,
            "plan_digest": "a".repeat(64)
        }))
        .expect("test binding should be valid");
        let ready = DurableIdempotencyRecord {
            binding: Some(binding.clone()),
            key: key.into(),
            digest: "digest".into(),
            run_id: "run".into(),
            created_at_unix: 1,
            generation: 1,
            publication_id: None,
        };
        let pending = DurablePendingRecord {
            binding: Some(binding),
            operation_id: "operation".into(),
            key: key.into(),
            digest: "digest".into(),
            run_id: Some("run".into()),
            owner: "owner".into(),
            created_at_unix: 1,
            generation: 1,
        };
        let bytes = serde_json::to_vec(&pending).expect("pending should serialize");
        let path = pending_path(&runs_dir, key);
        std::fs::write(path.as_std_path(), &bytes).expect("pending should be written");

        FAIL_READY_SYNC_AFTER.with(|remaining| remaining.set(2));
        let error = retire_ready_pending(&runs_dir, &ready, None)
            .expect_err("failed retirement sync must remain unresolved");
        FAIL_READY_SYNC_AFTER.with(|remaining| remaining.set(0));
        assert_eq!(error.operation, "sync_directory");
        assert_eq!(error.to_string(), "Other");
        assert_eq!(
            std::fs::read(path.as_std_path()).expect("pending evidence should be restored"),
            bytes
        );
    }

    #[test]
    fn ready_sync_failure_logs_only_static_diagnostics() {
        let runs_dir = temp_runs_dir("ready-sync-log-private-path");
        let _guard = TempGuard(runs_dir.clone());
        let key = "ready-sync-log-key";
        let (owner, generation) = claim_owner(&runs_dir, key, "digest", "run");
        FAIL_READY_SYNC.with(|fail| fail.set(true));
        let (result, logs) =
            capture_logs(|| store_ready(&runs_dir, key, "digest", "run", &owner, generation));
        FAIL_READY_SYNC.with(|fail| fail.set(false));
        assert_eq!(
            result.expect("ordinary Ready sync failure is warn-only"),
            "run"
        );
        assert!(logs.contains("idempotency_ready_directory_sync_failed"));
        assert!(logs.contains("sync_directory") && logs.contains("Other"));
        assert!(
            logs.contains(pending_path(&runs_dir, key).file_name().unwrap()) && !logs.contains(key)
        );
        assert!(logs.contains("idempotency_ready_pending_retirement_incomplete"));
        assert!(
            !logs.contains(runs_dir.as_str()),
            "private fixture path leaked into logs: {logs}"
        );
    }

    #[test]
    fn orphan_sidecar_logs_exclude_private_paths_and_error_details() {
        let runs_dir = temp_runs_dir("orphan-log-private-path-sentinel");
        let _guard = TempGuard(runs_dir.clone());
        let unreadable = runs_dir
            .join("run-oversized")
            .join("meta")
            .join("idempotency.json");
        std::fs::create_dir_all(unreadable.parent().expect("parent exists").as_std_path())
            .expect("oversized sidecar directory should be created");
        let file = std::fs::File::create(unreadable.as_std_path())
            .expect("oversized sidecar should be created");
        file.set_len(MAX_IDEMPOTENCY_FILE_BYTES + 1)
            .expect("oversized sidecar should be sparse-extended");
        let BoundedRead::Unreadable(read_error) = read_bounded_idempotency_file(&unreadable) else {
            panic!("oversized sidecar should be unreadable");
        };
        assert!(read_error.to_string().contains("exceeds 65536 bytes"));
        assert!(
            !read_error.to_string().contains(runs_dir.as_str()),
            "bounded-read diagnostic leaked the private path: {read_error}"
        );

        let corrupt = runs_dir
            .join("run-corrupt")
            .join("meta")
            .join("idempotency.json");
        std::fs::create_dir_all(corrupt.parent().expect("parent exists").as_std_path())
            .expect("corrupt sidecar directory should be created");
        std::fs::write(
            corrupt.as_std_path(),
            b"raw-idempotency-source-sentinel: {not json",
        )
        .expect("corrupt sidecar should be written");

        let (found, logs) = capture_logs(|| {
            find_orphan_bound(
                &runs_dir,
                "unrelated-key",
                std::time::Duration::from_secs(3600),
                None,
            )
            .expect("unrelated malformed sidecars should be skipped")
        });
        assert!(found.is_none());
        assert!(logs.contains("idempotency_orphan_sidecar_unreadable"));
        assert!(
            logs.contains("read_file")
                && logs.contains("run-oversized")
                && logs.contains("exceeds 65536 bytes")
        );
        assert!(logs.contains("idempotency_orphan_sidecar_corrupt"));
        assert!(
            !logs.contains(runs_dir.as_str()),
            "private fixture path leaked: {logs}"
        );
        assert!(
            !logs.contains("raw-idempotency-source-sentinel"),
            "untrusted sidecar source leaked: {logs}"
        );
    }

    #[test]
    fn expired_orphan_sidecar_never_pins_the_key() {
        // E02: an orphan sidecar older than the TTL is skipped (and
        // reaped), so a key is never pinned to a permanently conflicting
        // digest. A corrupt sidecar is skipped as well: Ready is primary.
        let runs_dir = temp_runs_dir("orphan-ttl");
        let run_dir = runs_dir.join("run-old");
        std::fs::create_dir_all(run_dir.join("meta").as_std_path())
            .expect("meta dir should be created");
        let stale = OrphanIdempotencyRecord {
            binding: None,
            key: "key-ttl".to_string(),
            digest: "old-digest".to_string(),
            run_id: "run-old".to_string(),
            created_at_unix: 1,
        };
        std::fs::write(
            run_dir.join("meta").join("idempotency.json").as_std_path(),
            serde_json::to_vec(&stale).expect("record should serialize"),
        )
        .expect("sidecar should be written");
        // Corrupt sidecar in another run must not fail this key either.
        let bad_dir = runs_dir.join("run-bad");
        std::fs::create_dir_all(bad_dir.join("meta").as_std_path())
            .expect("meta dir should be created");
        std::fs::write(
            bad_dir.join("meta").join("idempotency.json").as_std_path(),
            b"{not json",
        )
        .expect("bad sidecar should be written");
        let found = find_orphan_run(&runs_dir, "key-ttl", std::time::Duration::from_secs(3600))
            .expect("expired and corrupt sidecars must be skipped, not fail the key");
        assert!(found.is_none(), "expired orphan must not pin the key");
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[test]
    fn records_without_generation_are_corrupt_not_defaulted() {
        // E02: no backward-compatibility shim. A record without a generation
        // must fail deserialization instead of defaulting to 0 and aliasing
        // a newer owner's claim.
        let pending_without_generation = serde_json::json!({
            "key": "k",
            "digest": "d",
            "run_id": "run-1",
            "operation_id": uuid::Uuid::now_v7().to_string(),
            "owner": "owner-1",
            "created_at_unix": 1,
        });
        assert!(
            serde_json::from_value::<DurablePendingRecord>(pending_without_generation).is_err(),
            "pending without generation must be corrupt"
        );
        let pending_without_operation_id = serde_json::json!({
            "key": "k",
            "digest": "d",
            "run_id": "run-1",
            "owner": "owner-1",
            "created_at_unix": 1,
            "generation": 1,
        });
        assert!(
            serde_json::from_value::<DurablePendingRecord>(pending_without_operation_id).is_err(),
            "pending without operation identity must be corrupt"
        );
        let ready_without_generation = serde_json::json!({
            "key": "k",
            "digest": "d",
            "run_id": "run-1",
            "created_at_unix": 1,
        });
        assert!(
            serde_json::from_value::<DurableIdempotencyRecord>(ready_without_generation).is_err(),
            "ready without generation must be corrupt"
        );
    }

    #[test]
    fn request_expiry_retires_crash_left_exact_pending_before_new_claim() {
        let runs_dir = temp_runs_dir("ready-reap-pending");
        let _guard = TempGuard(runs_dir.clone());
        let key = "key-expired-pending";
        let (owner, generation) = claim_owner(&runs_dir, key, "digest", "run-1");
        let pending = pending_path(&runs_dir, key);
        let pending_bytes = std::fs::read(&pending).expect("owned Pending should be readable");
        store_ready(&runs_dir, key, "digest", "run-1", &owner, generation)
            .expect("owned Ready should publish");

        // Simulate process death after Ready publication but before the
        // best-effort Pending retirement completes.
        std::fs::write(&pending, pending_bytes).expect("restore crash-left Pending");
        let ready_path = idempotency_path(&runs_dir, key);
        let mut ready: DurableIdempotencyRecord =
            serde_json::from_slice(&std::fs::read(&ready_path).expect("Ready should be readable"))
                .expect("Ready should parse");
        ready.created_at_unix = now_unix()
            .expect("test clock should be after the Unix epoch")
            .saturating_sub(policy::IDEMPOTENCY_TTL.as_secs().max(1));
        std::fs::write(
            &ready_path,
            serde_json::to_vec(&ready).expect("Ready should serialize"),
        )
        .expect("expired Ready should be written");

        let next = claim_pending(&runs_dir, key, "digest", "run-2")
            .expect("request-path expiry should allow a new claim after TTL");
        let (next_owner, next_generation) = match next {
            ClaimOutcome::Owner {
                owner, generation, ..
            } => (owner, generation),
            other => panic!("resolved expired Pending must not block a new claim: {other:?}"),
        };
        assert_ne!(next_owner, owner);
        assert_eq!(next_generation, generation + 1);
        assert!(!ready_path.exists(), "expired Ready should be removed");
        let next_pending: DurablePendingRecord = serde_json::from_slice(
            &std::fs::read(&pending).expect("new Pending should be present"),
        )
        .expect("new Pending should parse");
        assert_eq!(next_pending.run_id.as_deref(), Some("run-2"));
        assert_eq!(next_pending.generation, next_generation);
    }

    #[test]
    fn ready_reap_keeps_a_fresh_record() {
        // C01: expiry reaping runs under the lock and only removes expired
        // records. A fresh Ready published after an old observation (real
        // or simulated) must survive the reap.
        let runs_dir = temp_runs_dir("ready-reap");
        let key = "key-1";
        std::fs::create_dir_all(idempotency_dir(&runs_dir).as_std_path())
            .expect("idempotency dir should be created");
        let ready = |age_secs: u64| DurableIdempotencyRecord {
            binding: None,
            publication_id: None,
            key: key.into(),
            digest: "d".into(),
            run_id: "run-1".into(),
            created_at_unix: now_unix()
                .expect("test clock should be after the Unix epoch")
                .saturating_sub(age_secs),
            generation: 1,
        };
        let expired_age = policy::IDEMPOTENCY_TTL.as_secs().saturating_add(60);
        std::fs::write(
            idempotency_path(&runs_dir, key).as_std_path(),
            serde_json::to_vec(&ready(expired_age)).expect("record should serialize"),
        )
        .expect("expired record should be written");
        // A fresh record lands (as it would under an interleaved publish).
        std::fs::write(
            idempotency_path(&runs_dir, key).as_std_path(),
            serde_json::to_vec(&ready(0)).expect("record should serialize"),
        )
        .expect("fresh record should be written");
        reap_expired_ready_locked(&runs_dir, key, policy::IDEMPOTENCY_TTL)
            .expect("reap should not fail");
        assert!(
            idempotency_path(&runs_dir, key).as_std_path().exists(),
            "fresh Ready must survive expiry reaping"
        );
        // An actually-expired record is reaped.
        std::fs::write(
            idempotency_path(&runs_dir, key).as_std_path(),
            serde_json::to_vec(&ready(expired_age)).expect("record should serialize"),
        )
        .expect("expired record should be written");
        reap_expired_ready_locked(&runs_dir, key, policy::IDEMPOTENCY_TTL)
            .expect("reap should not fail");
        assert!(
            !idempotency_path(&runs_dir, key).as_std_path().exists(),
            "expired Ready must be reaped"
        );
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[test]
    fn live_claim_with_different_digest_conflicts_immediately() {
        // E02: a live claim for another digest conflicts at claim time
        // instead of delegating to a waiter round-trip. The waiter would
        // conflict after one iteration for the same decision.
        let runs_dir = temp_runs_dir("peer-digest");
        let key = "key-peer";
        claim_owner(&runs_dir, key, "digest-a", "run-A");
        match claim_pending(&runs_dir, key, "digest-b", "run-B").expect("claim should not error") {
            ClaimOutcome::Conflict => {}
            other => panic!(
                "live foreign digest must conflict immediately, got {}",
                outcome_name(&other)
            ),
        }
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[test]
    fn expired_claim_with_different_digest_conflicts_without_overwrite() {
        // Age does not resolve an accepted Pending operation: a different
        // request must not replace its run, digest, owner, or operation ID.
        let runs_dir = temp_runs_dir("expired-foreign-digest");
        let key = "key-expired-peer";
        claim_owner(&runs_dir, key, "digest-a", "run-A");
        let path = pending_path(&runs_dir, key);
        let mut pending: DurablePendingRecord =
            serde_json::from_slice(&std::fs::read(&path).expect("claim should read"))
                .expect("claim should parse");
        pending.created_at_unix = 0;
        std::fs::write(
            &path,
            serde_json::to_vec(&pending).expect("claim should serialize"),
        )
        .expect("claim should be aged");
        let aged = std::fs::read(&path).expect("aged claim should read");

        let outcome = claim_pending(&runs_dir, key, "digest-b", "run-B")
            .expect("expired evidence should remain a claim conflict");
        assert!(
            matches!(outcome, ClaimOutcome::Conflict),
            "different digest must not supersede unresolved Pending, got {outcome:?}"
        );
        assert_eq!(
            std::fs::read(&path).expect("original Pending should remain"),
            aged,
            "different-digest retry must preserve exact Pending evidence"
        );
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[test]
    fn concurrent_claims_converge_on_one_owner() {
        // E02: parallel claimants serialize on the claim lock: exactly one
        // becomes Owner and the rest observe Peer.
        let runs_dir = temp_runs_dir("parallel-claim");
        let key = "key-parallel";
        let outcomes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut handles = Vec::new();
        for index in 0..8 {
            let runs_dir = runs_dir.clone();
            let outcomes = std::sync::Arc::clone(&outcomes);
            handles.push(std::thread::spawn(move || {
                let outcome = claim_pending(&runs_dir, key, "digest", &format!("run-{index}"))
                    .expect("claim should not error");
                outcomes
                    .lock()
                    .expect("outcomes lock")
                    .push(outcome_name(&outcome));
            }));
        }
        for handle in handles {
            handle.join().expect("claim thread should finish");
        }
        let outcomes = outcomes.lock().expect("outcomes lock");
        assert_eq!(
            outcomes.iter().filter(|o| **o == "Owner").count(),
            1,
            "exactly one parallel claimant must own, got {outcomes:?}"
        );
        assert!(
            outcomes.iter().all(|o| *o == "Owner" || *o == "Peer"),
            "parallel claimants must be owner or peer, got {outcomes:?}"
        );
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[test]
    fn expired_own_claim_without_successor_may_commit_while_gate_held() {
        // Gate-aware expiry: an aged exact claim may still commit while its
        // gate is held, because no gate-aware successor could have replaced
        // it. Each `store_ready` call acquires the same key's gate, so the
        // holder cannot have been superseded between aging and commit.
        // Mismatched identities are still refused.
        let runs_dir = temp_runs_dir("expired-commit");
        let key = "key-expired";
        let (owner, generation) = claim_owner(&runs_dir, key, "digest", "run-A");
        // Age the claim past the pending TTL without replacing it.
        let path = pending_path(&runs_dir, key);
        let mut record: DurablePendingRecord =
            serde_json::from_slice(&std::fs::read(path.as_std_path()).expect("claim should exist"))
                .expect("claim should parse");
        record.created_at_unix = record.created_at_unix.saturating_sub(3600);
        std::fs::write(
            path.as_std_path(),
            serde_json::to_vec(&record).expect("record should serialize"),
        )
        .expect("aged claim should be written");
        let committed = store_ready(&runs_dir, key, "digest", "run-A", &owner, generation)
            .expect("aged exact claim must commit while its gate is held");
        assert_eq!(committed, "run-A");
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
        // Mismatched aged claims are still refused: a foreign owner cannot
        // commit even with no successor.
        let runs_dir = temp_runs_dir("expired-commit-mismatch");
        let key = "key-expired-mismatch";
        let (owner, generation) = claim_owner(&runs_dir, key, "digest", "run-A");
        expire_pending_claim(&runs_dir, key);
        let error = store_ready(
            &runs_dir,
            key,
            "digest",
            "run-A",
            "foreign-owner",
            generation,
        )
        .expect_err("foreign aged commit must be refused");
        assert!(
            matches!(error, StoreReadyError::Storage(_)),
            "mismatch refusal must be storage-typed, got: {error}"
        );
        assert!(
            store_ready(&runs_dir, key, "digest", "run-other", &owner, generation)
                .expect_err("mismatched run must be refused")
                .to_string()
                .contains("reserved run"),
            "reserved-run mismatch must be named"
        );
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[tokio::test]
    async fn live_claim_held_past_deadline_reports_unavailable() {
        // E02: a live same-digest claim held past the waiter deadline
        // reports 503 instead of executing a duplicate. The production
        // deadline is 30 s; the injected short deadline exercises the same
        // branch in milliseconds.
        let runs_dir = temp_runs_dir("waiter-deadline");
        let key = "key-wait";
        claim_owner(&runs_dir, key, "digest", "run-A");
        let error = wait_for_peer_ready(
            &runs_dir,
            key,
            "digest",
            policy::IDEMPOTENCY_TTL,
            IdempotencyTiming {
                peer_wait: std::time::Duration::from_millis(300),
                ..IdempotencyTiming::DEFAULT
            },
        )
        .await
        .expect_err("a held live claim must exhaust the deadline");
        assert!(
            error.to_string().contains("still in progress"),
            "deadline exhaustion must report 503, got: {error}"
        );
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[test]
    fn same_digest_converges_to_the_committed_run_id() {
        // E02: committing the same digest converges at claim time onto the
        // committed mapping without a new owner. A direct commit with a
        // mismatched reserved run id fails closed instead of converging:
        // convergence with a reservation present requires proving current
        // ownership with the matching reserved run.
        let runs_dir = temp_runs_dir("converge-value");
        let key = "key-converge";
        let owner = claim_owner(&runs_dir, key, "digest", "run-A");
        let reservation = std::fs::read(pending_path(&runs_dir, key)).unwrap();
        let first = store_ready(&runs_dir, key, "digest", "run-A", &owner.0, owner.1)
            .expect("first commit should succeed");
        assert_eq!(first, "run-A");
        // A retry for the same digest converges at claim time onto run-A
        // without a new owner.
        match claim_pending(&runs_dir, key, "digest", "run-B").expect("claim should not error") {
            ClaimOutcome::Ready(record) => assert_eq!(record.run_id, "run-A"),
            other => panic!(
                "same digest must converge at claim, got {}",
                outcome_name(&other)
            ),
        }
        // Restore a leftover reservation to exercise fail-closed convergence
        // after an interrupted retirement.
        std::fs::write(pending_path(&runs_dir, key), reservation).unwrap();
        // A stale owner committing a different run id for the same digest
        // is refused instead of converging: the reservation (run-A) does
        // not match the request (run-B), so ownership fails closed (E02).
        // Convergence with a reservation happens only through the claim
        // path above or a current-owner commit with the matching run.
        let error = store_ready(&runs_dir, key, "digest", "run-B", &owner.0, owner.1)
            .expect_err("mismatched reserved run must be refused, not converged");
        assert!(
            error.to_string().contains("reserved run"),
            "reserved-run mismatch must be named, got: {error}"
        );
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    /// Claims the key and returns `(owner, generation)` for the winning
    /// owner, adopting `run_id` as the reserved run.
    fn claim_owner(runs_dir: &Utf8PathBuf, key: &str, digest: &str, run_id: &str) -> (String, u64) {
        match claim_pending(runs_dir, key, digest, run_id).expect("claim should not error") {
            ClaimOutcome::Owner {
                owner, generation, ..
            } => (owner, generation),
            other => panic!("expected owner, got {}", outcome_name(&other)),
        }
    }

    #[test]
    fn foreign_release_is_an_idempotent_noop() {
        // E02: releasing a claim owned by someone else must succeed
        // without touching the file; only an owner+generation match
        // deletes.
        let runs_dir = temp_runs_dir("foreign-release");
        let key = "key-1";
        let (owner, generation) = claim_owner(&runs_dir, key, "digest", "run-1");
        release_durable_pending(&runs_dir, key, "someone-else", generation)
            .expect("foreign release should succeed");
        assert!(
            pending_path(&runs_dir, key).exists(),
            "a foreign release must not delete the live claim"
        );
        release_durable_pending(&runs_dir, key, &owner, generation)
            .expect("own release should succeed");
        assert!(
            !pending_path(&runs_dir, key).exists(),
            "a matching release must delete the claim"
        );
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    fn outcome_name(outcome: &ClaimOutcome) -> &'static str {
        match outcome {
            ClaimOutcome::Owner { .. } => "Owner",
            ClaimOutcome::Peer => "Peer",
            ClaimOutcome::Ready(_) => "Ready",
            ClaimOutcome::Conflict => "Conflict",
        }
    }

    #[test]
    fn expired_pre_operation_id_or_invalid_operation_identity_is_retained_not_adopted() {
        // E02: operation identity is required. A pre-operation-id record
        // (missing or null) fails closed at parse with a named diagnostic;
        // an invalid identity fails closed at validation. Neither is adopted
        // nor deleted, regardless of age.
        let runs_dir = temp_runs_dir("pre-operation-id");
        let key = "pre-operation-id";
        claim_pending(&runs_dir, key, "digest", "run-1").unwrap();
        expire_pending_claim(&runs_dir, key);
        let path = pending_path(&runs_dir, key);
        let mut record: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        for (invalid, expected) in [
            (None, "pre-operation-id"),
            (Some(serde_json::json!(null)), "pre-operation-id"),
            (
                Some(serde_json::json!("not-an-id")),
                "invalid idempotency operation identity",
            ),
            (Some(serde_json::json!(7)), "json_"),
        ] {
            record.as_object_mut().unwrap().remove("operation_id");
            if let Some(invalid) = invalid {
                record["operation_id"] = invalid;
            }
            let bytes = serde_json::to_vec(&record).unwrap();
            std::fs::write(&path, &bytes).unwrap();
            let (result, logs) = capture_logs(|| claim_pending(&runs_dir, key, "digest", "run-2"));
            assert!(
                result.is_err(),
                "missing/invalid operation identity must fail closed"
            );
            assert!(
                logs.contains(expected),
                "expected {expected} diagnostic in logs: {logs}"
            );
            assert_eq!(
                std::fs::read(&path).unwrap(),
                bytes,
                "ambiguous ownership must be retained, never adopted or deleted"
            );
        }
        std::fs::remove_dir_all(&runs_dir).unwrap();
    }

    #[test]
    fn generations_increase_across_expiry_chains() {
        // B02: adoption of an expired claim advances the generation, so a
        // superseded owner can never present a current one.
        let runs_dir = temp_runs_dir("generations");
        let key = "key-1";
        let first =
            claim_pending(&runs_dir, key, "digest", "run-1").expect("first claim should win");
        let gen1 = match first {
            ClaimOutcome::Owner { generation, .. } => generation,
            other => panic!("expected owner, got {}", outcome_name(&other)),
        };
        assert_eq!(gen1, 1, "fresh chain starts at generation 1");
        let original: DurablePendingRecord =
            serde_json::from_slice(&std::fs::read(pending_path(&runs_dir, key)).unwrap()).unwrap();
        let operation_id = original.operation_id.clone();
        assert!(uuid::Uuid::parse_str(&operation_id).is_ok());
        // Age the claim past its TTL without touching anything else.
        expire_pending_claim(&runs_dir, key);
        let second =
            claim_pending(&runs_dir, key, "digest", "run-9").expect("adoption claim should win");
        match second {
            ClaimOutcome::Owner {
                run_id,
                generation,
                operation_id: adopted_id,
                ..
            } => {
                assert_eq!(adopted_id, operation_id);
                let adopted: DurablePendingRecord =
                    serde_json::from_slice(&std::fs::read(pending_path(&runs_dir, key)).unwrap())
                        .unwrap();
                assert_eq!(adopted.operation_id, operation_id);
                assert_eq!(
                    run_id.as_deref(),
                    Some("run-1"),
                    "adoption reuses the run id"
                );
                assert_eq!(generation, 2, "adoption advances the generation");
            }
            other => panic!("expected adopting owner, got {}", outcome_name(&other)),
        }
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[test]
    fn orphan_sync_failure_leaves_no_private_stage() {
        let root = TempGuard(temp_runs_dir("orphan-stage"));
        FAIL_STAGE_SYNC.with(|fail| fail.set(true));
        let error = write_orphan_bound(&root.0, "PRIVATE_KEY", "digest", "run", None).unwrap_err();
        assert_eq!(error.operation, "sync_file");
        assert_eq!(
            std::fs::read_dir(root.0.join("run/meta")).unwrap().count(),
            0
        );
    }

    #[test]
    fn pending_stage_failure_reports_object_and_preserves_foreign_file() {
        let root = TempGuard(temp_runs_dir("stage"));
        let path = pending_path(&root.0, "PRIVATE_KEY");
        std::fs::create_dir_all(&path).unwrap();
        let tmp = expiry::temp_dir(&root.0).unwrap().join("occupied");
        std::fs::write(&tmp, b"PRIVATE_OTHER").unwrap();
        let (response, logs) = capture_logs(|| {
            assert!(stage_pending(&tmp, b"PRIVATE_NEW", true).unwrap().is_none());
            stage_pending(&tmp, b"PRIVATE_NEW", false)
                .unwrap_err()
                .internal_http()
        });
        assert_eq!(response.problem.detail, "An internal error occurred.");
        assert!(
            logs.contains("open_pending_stage") && logs.contains("occupied"),
            "{logs}"
        );
        assert!(!logs.contains("PRIVATE_"));
        let error = replace_pending(&root.0, &path, b"PRIVATE_NEW").unwrap_err();
        assert_eq!(error.operation, "rename_pending");
        assert_eq!(error.file(), path.file_name());
        assert_eq!(std::fs::read(&tmp).unwrap(), b"PRIVATE_OTHER");
        assert_eq!(std::fs::read_dir(tmp.parent().unwrap()).unwrap().count(), 1);
    }

    #[test]
    fn staged_adoption_leaves_the_predecessor_until_replacement() {
        // D04: staging the successor must not touch the predecessor; only
        // the atomic replacement changes the mapping. This simulates a
        // crash between stage and replace and works under root, where the
        // read-only-directory injection below cannot fire.
        let runs_dir = temp_runs_dir("adopt-stage");
        let key = "key-1";
        std::fs::create_dir_all(idempotency_dir(&runs_dir).as_std_path())
            .expect("idempotency dir should be created");
        let predecessor = DurablePendingRecord {
            binding: None,
            operation_id: uuid::Uuid::now_v7().to_string(),
            key: key.into(),
            digest: "digest".into(),
            run_id: Some("run-A".into()),
            owner: "dead-owner".into(),
            created_at_unix: 0,
            generation: 1,
        };
        let pending = pending_path(&runs_dir, key);
        std::fs::write(
            pending.as_std_path(),
            serde_json::to_vec(&predecessor).expect("record should serialize"),
        )
        .expect("predecessor claim should be written");
        let successor = DurablePendingRecord {
            binding: None,
            operation_id: uuid::Uuid::now_v7().to_string(),
            key: key.into(),
            digest: "digest".into(),
            run_id: Some("run-A".into()),
            owner: "adopting-owner".into(),
            created_at_unix: now_unix().expect("test clock should be after the Unix epoch"),
            generation: 2,
        };
        let tmp = pending.with_extension(format!("tmp-{}", uuid::Uuid::now_v7()));
        stage_pending(
            &tmp,
            &serde_json::to_vec(&successor).expect("record should serialize"),
            false,
        )
        .expect("staging the successor should succeed");
        // Crash before replacement: the predecessor mapping is intact.
        let survivor: DurablePendingRecord = serde_json::from_slice(
            &std::fs::read(pending.as_std_path()).expect("predecessor should still exist"),
        )
        .expect("predecessor should parse");
        assert_eq!(survivor.run_id.as_deref(), Some("run-A"));
        assert_eq!(survivor.generation, 1);
        // Replacement converges onto the same run with the next generation.
        rename_verified(&tmp, &pending).expect("replacement should succeed");
        let published: DurablePendingRecord = serde_json::from_slice(
            &std::fs::read(pending.as_std_path()).expect("successor should exist"),
        )
        .expect("successor should parse");
        assert_eq!(published.run_id.as_deref(), Some("run-A"));
        assert_eq!(published.generation, 2);
        assert!(
            !tmp.as_std_path().exists(),
            "the replacement must consume the staged file"
        );
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[test]
    fn superseded_commit_converges_or_fails_without_overwriting() {
        // B02/E02: a committer whose claim was superseded by an expiry
        // adoption must not replace the newer owner's outcome. Before any
        // Ready exists it fails; after the successor commits it converges
        // without Pending, but any leftover reservation still requires current
        // ownership (fail-closed).
        let runs_dir = temp_runs_dir("superseded-commit");
        let key = "key-1";
        let (stale_owner, gen1) = claim_owner(&runs_dir, key, "digest", "run-1");
        // Age the first claim past its TTL so the next claim adopts it.
        expire_pending_claim(&runs_dir, key);
        let second = claim_pending(&runs_dir, key, "digest", "run-2").expect("adoption should win");
        let (new_owner, gen2) = match second {
            ClaimOutcome::Owner {
                owner, generation, ..
            } => (owner, generation),
            other => panic!("expected adopting owner, got {}", outcome_name(&other)),
        };
        assert!(gen2 > gen1, "adoption advances the generation");
        // The stale owner commits nothing new: without a Ready record and
        // with a different claim id it fails instead of overwriting.
        let error = store_ready(&runs_dir, key, "digest", "run-1", &stale_owner, gen1)
            .expect_err("superseded commit must not overwrite");
        assert!(
            matches!(error, StoreReadyError::Storage(_)),
            "supersession must type as an explicit storage failure, got: {error}"
        );
        let reservation = std::fs::read(pending_path(&runs_dir, key)).unwrap();
        let committed = store_ready(&runs_dir, key, "digest", "run-1", &new_owner, gen2)
            .expect("current generation should commit");
        assert_eq!(committed, "run-1");
        let ready = std::fs::read(idempotency_path(&runs_dir, key)).unwrap();
        assert_eq!(
            store_ready(&runs_dir, key, "digest", "run-1", &stale_owner, gen1).unwrap(),
            "run-1"
        );
        assert_eq!(
            std::fs::read(idempotency_path(&runs_dir, key)).unwrap(),
            ready
        );
        std::fs::write(pending_path(&runs_dir, key), reservation).unwrap();
        let error = store_ready(&runs_dir, key, "digest", "run-1", &stale_owner, gen1)
            .expect_err("stale commit must be refused even after the successor committed");
        assert!(
            matches!(error, StoreReadyError::Storage(_)),
            "stale commit must type as storage failure, got: {error}"
        );
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[test]
    fn digest_conflict_is_typed_and_never_overwrites() {
        // E02: the same key committed for a different request digest is a
        // typed conflict, never an overwrite of the committed record.
        let runs_dir = temp_runs_dir("digest-conflict");
        let key = "key-1";
        let (owner, generation) = claim_owner(&runs_dir, key, "digest-a", "run-1");
        let committed = store_ready(&runs_dir, key, "digest-a", "run-1", &owner, generation)
            .expect("first commit should succeed");
        assert_eq!(committed, "run-1");
        let error = store_ready(&runs_dir, key, "digest-b", "run-9", &owner, generation)
            .expect_err("a different digest must conflict");
        assert!(
            matches!(error, StoreReadyError::DigestConflict),
            "digest mismatch must type as a conflict, got: {error}"
        );
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[test]
    fn commit_requires_a_live_matching_claim() {
        // E02: Absent/Unusable/Expired/None-reservation claims and a
        // mismatched reserved run id are refused instead of publishing a new
        // Ready record.
        let runs_dir = temp_runs_dir("commit-requires-claim");
        let key = "key-1";
        let (owner, generation) = claim_owner(&runs_dir, key, "digest", "run-A");
        // A different run id than the claim reserved is refused.
        let error = store_ready(&runs_dir, key, "digest", "run-B", &owner, generation)
            .expect_err("a mismatched reserved run must be refused");
        assert!(
            error.to_string().contains("reserved run"),
            "reserved-run mismatch must be named, got: {error}"
        );
        // An absent claim is refused.
        std::fs::remove_file(pending_path(&runs_dir, key).as_std_path())
            .expect("claim should be removable");
        let error = store_ready(&runs_dir, key, "digest", "run-A", &owner, generation)
            .expect_err("an absent claim must be refused");
        assert!(
            error.to_string().contains("absent"),
            "absence must be named, got: {error}"
        );
        assert!(
            !idempotency_path(&runs_dir, key).as_std_path().exists(),
            "no Ready may be published without a claim"
        );
        // An unusable claim is refused.
        let (owner, generation) = claim_owner(&runs_dir, key, "digest", "run-A");
        std::fs::write(pending_path(&runs_dir, key).as_std_path(), b"{torn")
            .expect("corrupt claim should write");
        let error = store_ready(&runs_dir, key, "digest", "run-A", &owner, generation)
            .expect_err("an unusable claim must be refused");
        assert!(
            error.to_string().contains("json_"),
            "unusable must be named, got: {error}"
        );
        // A claim without a reservation (None run id) is refused even when
        // the owner, generation, and digest all match: committing an
        // arbitrary run without a reservation must fail closed (E02).
        std::fs::create_dir_all(idempotency_dir(&runs_dir).as_std_path())
            .expect("idempotency dir should be created");
        let reservationless = DurablePendingRecord {
            binding: None,
            operation_id: uuid::Uuid::now_v7().to_string(),
            key: key.into(),
            digest: "digest".into(),
            run_id: None,
            owner: "owner-none".into(),
            created_at_unix: now_unix().expect("test clock should be after the Unix epoch"),
            generation: 1,
        };
        std::fs::write(
            pending_path(&runs_dir, key).as_std_path(),
            serde_json::to_vec(&reservationless).expect("record should serialize"),
        )
        .expect("reservationless claim should be written");
        let error = store_ready(&runs_dir, key, "digest", "run-A", "owner-none", 1)
            .expect_err("a None-reservation claim must be refused");
        assert!(
            error.to_string().contains("reserved run"),
            "None reservation must name the reserved run, got: {error}"
        );
        assert!(
            load_durable_ready_result(&runs_dir, key, policy::IDEMPOTENCY_TTL)
                .expect("load should not fail")
                .is_none(),
            "refused None-reservation commit must leave no Ready"
        );
        let _ = std::fs::remove_dir_all(runs_dir.as_std_path());
    }

    #[cfg(unix)]
    #[test]
    fn publication_and_cleanup_require_original_parent_and_leaf() {
        let runs_dir = temp_runs_dir("rename-race");
        let _guard = TempGuard(runs_dir.clone());
        drop(acquire_idempotency_lock(&runs_dir).unwrap());
        let staged_dir = expiry::temp_dir(&runs_dir).unwrap();
        let staged = staged_dir.join(format!("{}.tmp-{}", "a".repeat(64), uuid::Uuid::now_v7()));
        let stage = write_stage(create_stage(&staged).unwrap(), &staged, b"staged").unwrap();
        let dest = idempotency_path(&runs_dir, "race-key");
        let outside = runs_dir.join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        let backup = runs_dir.join("temps-backup");
        std::fs::rename(&staged_dir, &backup).unwrap();
        std::os::unix::fs::symlink(&outside, &staged_dir).unwrap();
        let replacement = outside.join(staged.file_name().unwrap());
        std::fs::write(&replacement, b"foreign").unwrap();
        let error = publish_stage(stage, &staged, &dest, "rename").unwrap_err();
        assert_eq!(error.operation, "rename");
        assert!(!dest.exists());
        assert_eq!(std::fs::read(replacement).unwrap(), b"foreign");
        assert!(backup.join(staged.file_name().unwrap()).exists());
        std::fs::remove_file(&staged_dir).unwrap();
        std::fs::rename(&backup, &staged_dir).unwrap();

        // Keep the leaf identity but replace its parent with a plain directory.
        let tmp = staged_dir.join("same-leaf");
        let stage = write_stage(create_stage(&tmp).unwrap(), &tmp, b"original").unwrap();
        std::fs::rename(&staged_dir, &backup).unwrap();
        std::fs::create_dir(&staged_dir).unwrap();
        std::fs::rename(backup.join("same-leaf"), &tmp).unwrap();
        std::fs::write(&dest, b"prior").unwrap();
        let error = publish_stage(stage, &tmp, &dest, "rename").unwrap_err();
        assert_eq!(error.to_string(), "staging identity changed");
        assert_eq!(std::fs::read(tmp).unwrap(), b"original");
        assert_eq!(std::fs::read(dest).unwrap(), b"prior");

        // Even with the original parent, cleanup must not unlink a new leaf.
        let tmp = staged_dir.join("sync-failure");
        let stage = create_stage(&tmp).unwrap();
        std::fs::remove_file(&tmp).unwrap();
        std::fs::write(&tmp, b"replacement").unwrap();
        FAIL_STAGE_SYNC.with(|fail| fail.set(true));
        let error = write_stage(stage, &tmp, b"original").unwrap_err();
        assert_eq!(error.operation, "sync_file");
        assert_eq!(std::fs::read(tmp).unwrap(), b"replacement");
    }
    #[cfg(any(unix, windows))]
    #[test]
    fn verified_rename_replaces_an_existing_destination() {
        let root = temp_runs_dir("rename-replace");
        let _guard = TempGuard(root.clone());
        let source_dir = root.join("staging");
        let dest_dir = root.join("destination");
        std::fs::create_dir(&source_dir).unwrap();
        std::fs::create_dir(&dest_dir).unwrap();
        let source = source_dir.join("ready-生成-🦀.tmp");
        let dest = dest_dir.join("ready-生成-🦀.json");
        std::fs::write(&source, b"new").unwrap();
        std::fs::write(&dest, b"old").unwrap();
        rename_verified(&source, &dest).unwrap();
        assert!(!source.exists());
        assert_eq!(std::fs::read(&dest).unwrap(), b"new");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn failed_destination_open_does_not_leak_source_parent() {
        let root = temp_runs_dir("rename-fd-error");
        let _guard = TempGuard(root.clone());
        let source = root.join("source");
        std::fs::write(&source, b"preserved").unwrap();
        for _ in 0..16 {
            assert!(rename_verified(&source, &root.join("missing/dest")).is_err());
        }
        let canonical = std::fs::canonicalize(&root).unwrap();
        // Count only this test's unique directory, not other tests' descriptors.
        for entry in std::fs::read_dir("/proc/self/fd").unwrap() {
            if let Ok(target) = std::fs::read_link(entry.unwrap().path()) {
                assert_ne!(target, canonical, "source directory descriptor leaked");
            }
        }
        assert_eq!(std::fs::read(&source).unwrap(), b"preserved");
    }

    #[cfg(windows)]
    mod windows {
        use super::*;
        use windows_sys::{
            Wdk::Storage::FileSystem::{FILE_CREATE, FILE_OPEN},
            Win32::Storage::FileSystem::{DELETE, FILE_GENERIC_READ, FILE_GENERIC_WRITE},
        };

        fn symlink_supported(result: io::Result<()>) -> bool {
            match result {
                Ok(()) => true,
                Err(error) if matches!(error.raw_os_error(), Some(1314 | 50)) => {
                    eprintln!("symlink regression unavailable on this Windows host: {error}");
                    false
                }
                Err(error) => panic!("could not create test symlink: {error}"),
            }
        }

        #[test]
        fn narrow_parent_anchor_supports_relative_leaf_access_and_replacement() {
            let root = temp_runs_dir("windows-parent-rights");
            let _guard = TempGuard(root.clone());
            // FILE_RENAME_INFORMATION RootDirectory guidance permits FILE_TRAVERSE | FILE_READ_ATTRIBUTES.
            // Its internal target open requests FILE_WRITE_DATA | SYNCHRONIZE; that is not a parent
            // HANDLE requirement. Filesystem ACL checks still apply. Retain SYNCHRONIZE for this
            // non-overlapped OpenOptions open (see the RootDirectory documentation linked in rename_at).
            let parent = windows_io::pin_parent(&root).unwrap();
            let mut source = windows_io::open_at(
                &parent,
                "source",
                FILE_GENERIC_READ | FILE_GENERIC_WRITE | DELETE,
                FILE_CREATE,
            )
            .unwrap();
            io::Write::write_all(&mut source, b"new").unwrap();
            std::fs::write(root.join("dest"), b"old").unwrap();
            windows_io::open_at(&parent, "created", FILE_GENERIC_WRITE, FILE_CREATE).unwrap();
            let mut reader =
                windows_io::open_at(&parent, "source", FILE_GENERIC_READ, FILE_OPEN).unwrap();
            let mut bytes = Vec::new();
            io::Read::read_to_end(&mut reader, &mut bytes).unwrap();
            assert_eq!(bytes, b"new");
            windows_io::rename_at(&source, &parent, "dest").unwrap();
            assert!(!root.join("source").exists());
            assert_eq!(std::fs::read(root.join("dest")).unwrap(), b"new");
        }

        #[test]
        fn reparse_leaf_and_destination_parent_are_refused_without_mutation() {
            let root = temp_runs_dir("windows-reparse");
            let _guard = TempGuard(root.clone());
            let outside = root.join("outside");
            std::fs::create_dir(&outside).unwrap();
            let target = outside.join("target");
            std::fs::write(&target, b"outside").unwrap();
            let link = root.join("leaf");
            if !symlink_supported(std::os::windows::fs::symlink_file(&target, &link)) {
                return;
            }
            assert!(open_no_follow(&link, true, false, false, false).is_err());
            assert!(open_no_follow(&link, false, true, false, false).is_err());
            assert!(rename_verified(&link, &root.join("dest")).is_err());
            assert_eq!(std::fs::read(&target).unwrap(), b"outside");
            let parent_link = root.join("parent");
            assert!(symlink_supported(std::os::windows::fs::symlink_dir(
                &outside,
                &parent_link
            )));
            let source = root.join("source");
            std::fs::write(&source, b"source").unwrap();
            assert!(
                open_no_follow(&parent_link.join("target"), true, false, false, false).is_err()
            );
            assert!(rename_verified(&source, &parent_link.join("target")).is_err());
            assert_eq!(std::fs::read(&source).unwrap(), b"source");
            assert_eq!(std::fs::read(&target).unwrap(), b"outside");
        }

        #[test]
        fn pinned_open_and_rename_ignore_parent_and_source_leaf_swaps() {
            let root = temp_runs_dir("windows-pinned-swap");
            let _guard = TempGuard(root.clone());
            let source_dir = root.join("source");
            let dest_dir = root.join("destination");
            let outside = root.join("outside");
            for dir in [&source_dir, &dest_dir, &outside] {
                std::fs::create_dir(dir).unwrap();
            }
            std::fs::write(source_dir.join("payload"), b"original").unwrap();
            std::fs::write(dest_dir.join("dest"), b"old").unwrap();
            std::fs::write(outside.join("payload"), b"outside source").unwrap();
            std::fs::write(outside.join("dest"), b"outside destination").unwrap();
            let source_parent = windows_io::pin_parent(&source_dir).unwrap();
            let dest_parent = windows_io::pin_parent(&dest_dir).unwrap();
            let source_backup = root.join("source-backup");
            let dest_backup = root.join("destination-backup");
            std::fs::rename(&source_dir, &source_backup).unwrap();
            std::fs::rename(&dest_dir, &dest_backup).unwrap();
            if !symlink_supported(std::os::windows::fs::symlink_dir(&outside, &source_dir)) {
                return;
            }
            assert!(symlink_supported(std::os::windows::fs::symlink_dir(
                &outside, &dest_dir
            )));
            // Both pathnames now resolve outside; pinned operations must still use the originals.
            assert!(windows_io::pin_parent(&source_dir).is_err());
            assert!(windows_io::pin_parent(&dest_dir).is_err());
            let mut source = windows_io::open_at(
                &source_parent,
                "payload",
                FILE_GENERIC_READ | DELETE,
                FILE_OPEN,
            )
            .unwrap();
            let mut bytes = Vec::new();
            io::Read::read_to_end(&mut source, &mut bytes).unwrap();
            assert_eq!(bytes, b"original");
            // The rename must also use the source HANDLE, not re-resolve its old leaf name.
            std::fs::rename(source_backup.join("payload"), source_backup.join("moved")).unwrap();
            std::fs::write(source_backup.join("payload"), b"replacement leaf").unwrap();
            windows_io::rename_at(&source, &dest_parent, "dest").unwrap();
            assert_eq!(
                std::fs::read(dest_backup.join("dest")).unwrap(),
                b"original"
            );
            assert!(!source_backup.join("moved").exists());
            assert_eq!(
                std::fs::read(source_backup.join("payload")).unwrap(),
                b"replacement leaf"
            );
            assert_eq!(
                std::fs::read(outside.join("payload")).unwrap(),
                b"outside source"
            );
            assert_eq!(
                std::fs::read(outside.join("dest")).unwrap(),
                b"outside destination"
            );
        }
    }
}

#[cfg(test)]
mod plan_binding_tests {
    use super::*;
    fn binding(byte: char) -> ForkPlanBinding {
        serde_json::from_value(
            serde_json::json!({"binding_version": 1, "plan_digest": byte.to_string().repeat(64)}),
        )
        .unwrap()
    }
    struct Fixture(Utf8PathBuf);
    impl Fixture {
        fn new() -> Self {
            Self(
                Utf8PathBuf::from_path_buf(std::env::temp_dir())
                    .unwrap()
                    .join(format!("qcg-binding-{}", uuid::Uuid::now_v7())),
            )
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    fn claim(gate: &ExecutionGate, binding: Option<&ForkPlanBinding>) -> (String, u64) {
        match claim_pending_bound(
            gate,
            "key",
            "request",
            Some("child".into()),
            policy::IDEMPOTENCY_TTL,
            IdempotencyTiming::DEFAULT,
            false,
            binding,
        )
        .unwrap()
        {
            ClaimOutcome::Owner {
                owner,
                generation,
                run_id,
                ..
            } => {
                assert_eq!(run_id.as_deref(), Some("child"));
                (owner, generation)
            }
            _ => panic!("expected owner"),
        }
    }
    #[test]
    fn failed_metadata_open_survives_binding_commit_owner_and_release() {
        use std::sync::Arc;
        let fixture = Fixture::new();
        let key = "PRIVATE_REQUEST_KEY";
        let gate = Arc::new(test_gate(&fixture.0, key).unwrap());
        let lock = idempotency_dir(&fixture.0).join(".idempotency.lock");
        std::fs::create_dir(&lock).unwrap();
        let Err(BindPendingError::Storage(bind)) =
            bind_pending_gated(&gate, key, "d", "owner", 1, "run", &binding('a'))
        else {
            panic!("binding must report storage failure")
        };
        let Err(StoreReadyError::Storage(commit)) =
            store_durable_ready_gated(&gate, key, "d", "run", "owner", 1, policy::IDEMPOTENCY_TTL)
        else {
            panic!("commit must report storage failure")
        };
        let owner = check_pending_owner_gated(&gate, key, "owner", 1, "d")
            .err()
            .unwrap();
        for failure in [bind, commit, owner] {
            assert_eq!(failure.operation, "open_lock");
            assert_eq!(failure.file(), lock.file_name());
            #[cfg(unix)]
            assert!(failure.to_string().contains("IsADirectory (os error"));
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (error, logs) = tests::capture_logs(|| {
            runtime
                .block_on(super::super::release_durable_pending_or_503(
                    gate,
                    key.into(),
                    "owner".into(),
                    1,
                ))
                .unwrap_err()
        });
        assert_eq!(error.problem.status, 503);
        for field in [
            "idempotency_release_failed",
            "open_lock",
            ".idempotency.lock",
        ] {
            assert!(logs.contains(field), "{logs}");
        }
        #[cfg(unix)]
        assert!(logs.contains("os error"), "{logs}");
        assert!(!logs.contains(key) && !logs.contains(fixture.0.as_str()));
    }

    #[test]
    fn bound_cas_reclaim_release_and_ready_identity() {
        let fixture = Fixture::new();
        let gate = test_gate(&fixture.0, "key").unwrap();
        let (owner, generation) = claim(&gate, Some(&binding('a')));
        let path = pending_path(&fixture.0, "key");
        let original = std::fs::read(&path).unwrap();
        let unbound: DurablePendingRecord = serde_json::from_slice(&original).unwrap();
        assert!(unbound.binding.is_none());
        for (key, digest, claimant, candidate_generation, child) in [
            ("key", "request", "stale", generation, "child"),
            ("key", "request", owner.as_str(), generation + 1, "child"),
            ("key", "other", owner.as_str(), generation, "child"),
            ("key", "request", owner.as_str(), generation, "other"),
            ("other", "request", owner.as_str(), generation, "child"),
        ] {
            assert!(
                bind_pending_gated(
                    &gate,
                    key,
                    digest,
                    claimant,
                    candidate_generation,
                    child,
                    &binding('a')
                )
                .is_err()
            );
            assert_eq!(std::fs::read(&path).unwrap(), original);
        }
        bind_pending_gated(
            &gate,
            "key",
            "request",
            &owner,
            generation,
            "child",
            &binding('a'),
        )
        .unwrap();
        let bound = std::fs::read(&path).unwrap();
        bind_pending_gated(
            &gate,
            "key",
            "request",
            &owner,
            generation,
            "child",
            &binding('a'),
        )
        .unwrap();
        assert!(
            bind_pending_gated(
                &gate,
                "key",
                "request",
                &owner,
                generation,
                "child",
                &binding('b')
            )
            .is_err()
        );
        assert!(release_durable_pending_gated(&gate, "key", &owner, generation).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), bound);
        let mut pending: DurablePendingRecord = serde_json::from_slice(&bound).unwrap();
        pending.created_at_unix = 0;
        std::fs::write(&path, serde_json::to_vec(&pending).unwrap()).unwrap();
        assert!(matches!(
            claim_pending_bound(
                &gate,
                "key",
                "request",
                None,
                policy::IDEMPOTENCY_TTL,
                IdempotencyTiming::DEFAULT,
                false,
                None
            )
            .unwrap(),
            ClaimOutcome::Conflict
        ));
        let (adopter, next) = claim(&gate, Some(&binding('a')));
        assert_ne!(adopter, owner);
        assert_eq!(next, generation + 1);
        let adopted: DurablePendingRecord =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(adopted.binding, Some(binding('a')));
        assert_eq!(adopted.operation_id, pending.operation_id);
        assert!(
            bind_pending_gated(
                &gate,
                "key",
                "request",
                &owner,
                generation,
                "child",
                &binding('a')
            )
            .is_err()
        );
        assert!(
            store_ready_bound(
                &gate,
                "key",
                "request",
                "child",
                &adopter,
                next,
                policy::IDEMPOTENCY_TTL,
                None
            )
            .is_err()
        );
        let ready = store_ready_bound(
            &gate,
            "key",
            "request",
            "child",
            &adopter,
            next,
            policy::IDEMPOTENCY_TTL,
            Some(&binding('a')),
        )
        .unwrap();
        assert_eq!(ready.binding, Some(binding('a')));
        assert!(!path.exists());
        assert_eq!(
            store_ready_bound(
                &gate,
                "key",
                "request",
                "child",
                &adopter,
                next,
                policy::IDEMPOTENCY_TTL,
                Some(&binding('a'))
            )
            .unwrap(),
            ready
        );
        assert!(matches!(
            store_ready_bound(
                &gate,
                "key",
                "request",
                "child",
                &adopter,
                next,
                policy::IDEMPOTENCY_TTL,
                Some(&binding('b'))
            ),
            Err(StoreReadyError::DigestConflict)
        ));
        write_orphan_bound(&fixture.0, "key", "request", "child", Some(&binding('a'))).unwrap();
        let orphan = std::fs::read(orphan_path_for_run(&fixture.0, "child")).unwrap();
        assert!(write_orphan_bound(&fixture.0, "key", "request", "child", None).is_err());
        assert_eq!(
            std::fs::read(orphan_path_for_run(&fixture.0, "child")).unwrap(),
            orphan
        );
        assert_eq!(
            find_orphan_bound(
                &fixture.0,
                "key",
                policy::IDEMPOTENCY_TTL,
                Some(&binding('a'))
            )
            .unwrap()
            .map(|r| (r.run_id, r.digest)),
            Some(("child".into(), "request".into()))
        );
        assert!(find_orphan_run(&fixture.0, "key", policy::IDEMPOTENCY_TTL).is_err());
    }
    #[test]
    fn bound_records_and_pairs_fail_closed_on_damage() {
        let fixture = Fixture::new();
        let gate = test_gate(&fixture.0, "key").unwrap();
        let (owner, generation) = claim(&gate, Some(&binding('a')));
        bind_pending_gated(
            &gate,
            "key",
            "request",
            &owner,
            generation,
            "child",
            &binding('a'),
        )
        .unwrap();
        let pending_path = pending_path(&fixture.0, "key");
        let pending = std::fs::read(&pending_path).unwrap();
        let ready = store_ready_bound(
            &gate,
            "key",
            "request",
            "child",
            &owner,
            generation,
            policy::IDEMPOTENCY_TTL,
            Some(&binding('a')),
        )
        .unwrap();
        std::fs::write(&pending_path, &pending).unwrap();
        let mut damaged: serde_json::Value = serde_json::from_slice(&pending).unwrap();
        damaged["binding"] = serde_json::to_value(binding('b')).unwrap();
        std::fs::write(&pending_path, serde_json::to_vec(&damaged).unwrap()).unwrap();
        assert!(read_ready(&fixture.0, "key").is_err());
        damaged["binding"]["binding_version"] = serde_json::json!(2);
        let damaged = serde_json::to_vec(&damaged).unwrap();
        std::fs::write(&pending_path, &damaged).unwrap();
        assert!(matches!(
            read_durable_pending(&fixture.0, "key", u64::MAX),
            PendingRead::Unusable(_)
        ));
        assert!(release_durable_pending_gated(&gate, "key", &owner, generation).is_err());
        assert!(read_ready(&fixture.0, "key").is_err());
        assert_eq!(std::fs::read(&pending_path).unwrap(), damaged);
        let mut ready = serde_json::to_value(ready).unwrap();
        ready["binding"]["unknown"] = serde_json::json!(true);
        std::fs::write(
            idempotency_path(&fixture.0, "key"),
            serde_json::to_vec(&ready).unwrap(),
        )
        .unwrap();
        assert!(read_ready(&fixture.0, "key").is_err());
    }

    #[test]
    fn bound_ready_sync_failure_retains_pending_until_exact_sync_retry() {
        let fixture = Fixture::new();
        let gate = test_gate(&fixture.0, "key").unwrap();
        let (owner, generation) = claim(&gate, Some(&binding('a')));
        bind_pending_gated(
            &gate,
            "key",
            "request",
            &owner,
            generation,
            "child",
            &binding('a'),
        )
        .unwrap();
        let path = pending_path(&fixture.0, "key");
        let pending = std::fs::read(&path).unwrap();
        FAIL_READY_SYNC.with(|flag| flag.set(true));
        let result = store_ready_bound(
            &gate,
            "key",
            "request",
            "child",
            &owner,
            generation,
            policy::IDEMPOTENCY_TTL,
            Some(&binding('a')),
        );
        let replay = load_durable_ready_result(&fixture.0, "key", policy::IDEMPOTENCY_TTL);
        FAIL_READY_SYNC.with(|flag| flag.set(false));
        let error = result.expect_err("bound Ready sync failure must be refused");
        let StoreReadyError::Storage(error) = error else {
            panic!("expected storage failure")
        };
        for failure in [error, replay.unwrap_err()] {
            assert_eq!(failure.operation, "sync_directory");
            assert_eq!(failure.file(), Some("idempotency"));
            assert_eq!(failure.to_string(), "Other");
        }
        assert_eq!(std::fs::read(&path).unwrap(), pending);
        let ready_bytes = std::fs::read(idempotency_path(&fixture.0, "key")).unwrap();
        // On an existing Ready retry: snapshot sync, replay sync, pre-retirement
        // sync, then the unlink sync. Its failure restores exact bound Pending.
        FAIL_READY_SYNC_AFTER.with(|remaining| remaining.set(4));
        let retirement = store_ready_bound(
            &gate,
            "key",
            "request",
            "child",
            &owner,
            generation,
            policy::IDEMPOTENCY_TTL,
            Some(&binding('a')),
        );
        FAIL_READY_SYNC_AFTER.with(|remaining| remaining.set(0));
        assert!(retirement.is_err());
        assert_eq!(std::fs::read(&path).unwrap(), pending);
        store_ready_bound(
            &gate,
            "key",
            "request",
            "child",
            &owner,
            generation,
            policy::IDEMPOTENCY_TTL,
            Some(&binding('a')),
        )
        .unwrap();
        assert!(!path.exists());
        assert_eq!(
            std::fs::read(idempotency_path(&fixture.0, "key")).unwrap(),
            ready_bytes
        );
        let ordinary = Fixture::new();
        let gate = test_gate(&ordinary.0, "key").unwrap();
        let (owner, generation) = claim(&gate, None);
        FAIL_READY_SYNC.with(|flag| flag.set(true));
        let result = store_ready_bound(
            &gate,
            "key",
            "request",
            "child",
            &owner,
            generation,
            policy::IDEMPOTENCY_TTL,
            None,
        );
        FAIL_READY_SYNC.with(|flag| flag.set(false));
        assert!(
            result.unwrap().binding.is_none(),
            "ordinary sync failure remains warn-only"
        );
    }
}
