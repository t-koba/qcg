use super::{create_directory_if_missing, ensure_run_directory, is_regular_file, run_meta_dir};
use crate::types::ServiceError;
use camino::{Utf8Path, Utf8PathBuf};
use sha2::{Digest, Sha256};
use std::fs::{File, OpenOptions};
use std::io::Write as _;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt as _;
use tokio_util::sync::CancellationToken;

fn unlock_advisory_file(file: &File, object: &Utf8Path) {
    if let Err(error) = file.unlock() {
        let failure_kind = error.kind();
        let os_code = error.raw_os_error();
        tracing::warn!(
            diagnostic_code = "advisory_file_unlock_failed",
            operation = "advisory_unlock",
            object = %policy::sanitize_diagnostic_value(object.as_str()),
            cause = %error,
            failure_kind = ?failure_kind,
            os_code = ?os_code,
            "failed to unlock advisory file lock"
        );
    }
}

/// Store-wide service ownership. Explicitly unlock on drop because a
/// concurrent fork may temporarily retain the descriptor until exec.
#[derive(Debug)]
pub(crate) struct RunStoreLock(pub(super) File, pub(super) Utf8PathBuf);

impl Drop for RunStoreLock {
    fn drop(&mut self) {
        unlock_advisory_file(&self.0, &self.1);
    }
}

pub(crate) fn lock_runs_directory(runs_dir: &Utf8Path) -> Result<RunStoreLock, ServiceError> {
    lock_store(runs_dir, false)
}

/// Shared peers coexist on the same stable service-lock inode.
pub(crate) fn lock_runs_directory_shared(
    runs_dir: &Utf8Path,
) -> Result<RunStoreLock, ServiceError> {
    lock_store(runs_dir, true)
}

fn lock_store(runs_dir: &Utf8Path, shared: bool) -> Result<RunStoreLock, ServiceError> {
    std::fs::create_dir_all(runs_dir)?;
    let lock_path = runs_dir.join(".service.lock");
    let file = open_lock_file(&lock_path)?;
    let result = if shared {
        file.try_lock_shared()
    } else {
        file.try_lock()
    };
    match result {
        Ok(()) => Ok(RunStoreLock(file, lock_path)),
        Err(std::fs::TryLockError::WouldBlock) => {
            let ownership = if shared { "exclusively" } else { "already" };
            Err(ServiceError::Invalid(format!(
                "runs directory `{runs_dir}` is {ownership} owned by another qcg service"
            )))
        }
        Err(std::fs::TryLockError::Error(error)) => Err(ServiceError::Io(error)),
    }
}

/// Snapshot admission failures identify the store-relative lock, never the store root.
#[derive(Debug)]
pub enum SnapshotLockError {
    InvalidId,
    Shutdown {
        target: String,
    },
    Lock {
        target: String,
        source: ServiceError,
    },
}

/// Cross-process prepare/adopt serialization. Fixed FNV shards outside deletable
/// run directories prevent stale-inode races and per-run lock accumulation.
/// Collisions wait cancellably; admission checks identity only after acquisition.
/// Legacy per-run lock files are ignored by scans and never created here.
pub struct RunAdmissionLock(pub(super) File, pub(super) Utf8PathBuf);

impl Drop for RunAdmissionLock {
    fn drop(&mut self) {
        unlock_advisory_file(&self.0, &self.1);
    }
}

/// Fixed shard count; power of two for the index bitmask.
pub(crate) const RUN_COORDINATION_SHARD_COUNT: usize = 64;

/// FNV-1a maps each run-id directory name to one of the fixed shards;
/// the directory name is hashed, never a path.
fn run_coordination_shard_index(run_id: &str) -> usize {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in run_id.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash as usize) & (RUN_COORDINATION_SHARD_COUNT - 1)
}

/// Coordination metadata (`.service.lock`, other hidden entries and
/// `idempotency`) is excluded from scans and scan budgets, including shutdown
/// orphan scanning. This keeps fixed shards and lifetime admissions bounded.
pub(crate) fn is_store_coordination_name(name: &str) -> bool {
    name.starts_with('.') || name == "idempotency"
}

/// Store-coordination entry probe (G03): coordination never consumes scan budgets.
pub(crate) fn is_coordination_entry(entry: &std::fs::DirEntry) -> bool {
    entry
        .file_name()
        .to_str()
        .is_some_and(is_store_coordination_name)
}

/// Shared lock-file open for coordination locks: create without truncating, readable
/// and writable for `flock` semantics. Error mapping matches direct `OpenOptions` use.
fn open_lock_file(path: &Utf8Path) -> Result<std::fs::File, ServiceError> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .map_err(ServiceError::Io)
}

/// Advances a store scan budget after coordination skipping; every call counts one entry (G03).
pub(crate) fn bump_scan_count(scanned: &mut usize, max: usize) -> Result<(), ServiceError> {
    *scanned = scanned.saturating_add(1);
    if *scanned > max {
        return Err(ServiceError::Invalid(format!(
            "runs directory contains more than {max} entries"
        )));
    }
    Ok(())
}

pub(crate) const ADMISSION_SHARDS: &str = ".admission-shards";

pub(crate) fn shard_name(run_id: &str) -> String {
    format!("shard-{:02x}.lock", run_coordination_shard_index(run_id))
}

pub(crate) fn try_lock_run_admission(
    run_dir: &Utf8Path,
) -> Result<Option<RunAdmissionLock>, ServiceError> {
    Ok(try_lock_run_shard(run_dir, ADMISSION_SHARDS)?
        .map(|(file, lock_path)| RunAdmissionLock(file, lock_path)))
}

/// Permanent, bounded handoff shards outside deletable run directories.
/// Separate from admission so long drains do not block it; order is handoff then
/// execution (GC probes admission first), without waiting under maintenance.
pub(crate) struct RunHandoffLock(pub(super) File, pub(super) Utf8PathBuf);

impl Drop for RunHandoffLock {
    fn drop(&mut self) {
        unlock_advisory_file(&self.0, &self.1);
    }
}

pub(crate) fn try_lock_run_handoff(
    run_dir: &Utf8Path,
) -> Result<Option<RunHandoffLock>, ServiceError> {
    Ok(try_lock_run_shard(run_dir, ".handoff-shards")?
        .map(|(file, lock_path)| RunHandoffLock(file, lock_path)))
}

pub(crate) async fn lock_run_handoff(
    run_dir: &Utf8Path,
    shutdown: &CancellationToken,
) -> Result<Option<RunHandoffLock>, ServiceError> {
    wait_for_run_lock(run_dir, shutdown, try_lock_run_handoff, true).await
}

/// Admission probes once even after shutdown; handoff/execution stop before probing.
/// A successful acquisition always transfers settlement responsibility to the caller.
async fn wait_for_run_lock<T>(
    run_dir: &Utf8Path,
    shutdown: &CancellationToken,
    probe: impl Fn(&Utf8Path) -> Result<Option<T>, ServiceError>,
    stop_before_probe: bool,
) -> Result<Option<T>, ServiceError> {
    loop {
        if stop_before_probe && shutdown.is_cancelled() {
            return Ok(None);
        }
        if let Some(lock) = probe(run_dir)? {
            return Ok(Some(lock));
        }
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Ok(None),
            _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
        }
    }
}

fn try_lock_file(file: File) -> Result<Option<File>, ServiceError> {
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(std::fs::TryLockError::WouldBlock) => Ok(None),
        Err(std::fs::TryLockError::Error(error)) => Err(ServiceError::Io(error)),
    }
}

fn try_lock_run_shard(
    run_dir: &Utf8Path,
    directory: &str,
) -> Result<Option<(File, Utf8PathBuf)>, ServiceError> {
    // Open the stable shard; never unlink it or split ownership.
    let runs_dir = run_dir
        .parent()
        .ok_or_else(|| ServiceError::Invalid(format!("run directory `{run_dir}` has no parent")))?;
    let shards_dir = runs_dir.join(directory);
    std::fs::create_dir_all(&shards_dir)?;
    let run_id = run_dir
        .file_name()
        .ok_or_else(|| ServiceError::Invalid(format!("run directory `{run_dir}` has no name")))?;
    let lock_path = shards_dir.join(shard_name(run_id));
    let file = open_lock_file(&lock_path)?;
    Ok(try_lock_file(file)?.map(|file| (file, lock_path)))
}

/// Wait cancellably for the admission shard; contention is not a same-run conflict.
/// Shutdown returns None without admitting work. Never unlink shard files.
pub(crate) async fn lock_run_admission(
    run_dir: &Utf8Path,
    shutdown: &tokio_util::sync::CancellationToken,
) -> Result<Option<RunAdmissionLock>, ServiceError> {
    wait_for_run_lock(run_dir, shutdown, try_lock_run_admission, false).await
}

/// Explicit unlock ends ownership despite fork/pre-exec descriptor inheritance.
pub(crate) struct RunExecutionLock(pub(super) File, pub(super) Utf8PathBuf);

impl Drop for RunExecutionLock {
    fn drop(&mut self) {
        unlock_advisory_file(&self.0, &self.1);
    }
}

/// Complete durable handoff despite transient competition; shutdown cancels waiting.
pub(crate) async fn lock_run_execution(
    run_dir: &Utf8Path,
    shutdown: &CancellationToken,
) -> Result<Option<RunExecutionLock>, ServiceError> {
    wait_for_run_lock(run_dir, shutdown, try_lock_run_execution, true).await
}

pub(crate) fn try_lock_run_execution(
    run_dir: &Utf8Path,
) -> Result<Option<RunExecutionLock>, ServiceError> {
    ensure_run_directory(run_dir)?;
    create_directory_if_missing(&run_meta_dir(run_dir))?;
    try_lock_existing_run_execution(run_dir)
}

/// Probe without recreating a missing run or metadata directory (retention).
/// Older journals may not yet have an execution.lock, so create the file only.
pub(crate) fn try_lock_existing_run_execution(
    run_dir: &Utf8Path,
) -> Result<Option<RunExecutionLock>, ServiceError> {
    let lock_path = run_meta_dir(run_dir).join("execution.lock");
    let file = open_lock_file(&lock_path)?;
    Ok(try_lock_file(file)?.map(|file| RunExecutionLock(file, lock_path)))
}

/// Persist an advisory owner hint inside the lease file for shared-peer refresh.
/// The file lock, not this bounded hint, remains authoritative.
pub(crate) fn claim_run_execution_owner(
    lock: &RunExecutionLock,
    owner_id: &str,
) -> Result<(), ServiceError> {
    use std::io::Seek as _;
    let mut lock = &lock.0;
    lock.rewind().map_err(ServiceError::Io)?;
    lock.set_len(0).map_err(ServiceError::Io)?;
    lock.write_all(owner_id.as_bytes())
        .map_err(ServiceError::Io)?;
    lock.sync_all().map_err(ServiceError::Io)?;
    Ok(())
}

/// Read a bounded advisory owner hint; missing, linked or malformed means unknown.
pub(crate) fn read_run_execution_owner(run_dir: &Utf8Path) -> Option<String> {
    let path = run_meta_dir(run_dir).join("execution.lock");
    let meta = std::fs::symlink_metadata(&path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return None;
    }
    #[cfg(unix)]
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path)
        .ok()?;
    #[cfg(not(unix))]
    let file = std::fs::File::open(&path).ok()?;
    use std::io::Read as _;
    let mut bytes = Vec::new();
    file.take(256).read_to_end(&mut bytes).ok()?;
    let owner = String::from_utf8(bytes).ok()?;
    if owner.is_empty()
        || owner.len() > 128
        || !owner
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return None;
    }
    Some(owner)
}

/// Store-wide maintenance ownership. Explicitly unlock on drop because a
/// concurrent fork may temporarily retain the descriptor until exec.
pub struct StoreMaintenanceLock(pub(super) File, pub(crate) Utf8PathBuf);

impl Drop for StoreMaintenanceLock {
    fn drop(&mut self) {
        unlock_advisory_file(&self.0, &self.1.join(".maintenance.lock"));
    }
}

/// Try the stable store maintenance lease. Acquire before any execution lease.
pub fn try_lock_store_maintenance(
    runs_dir: &Utf8Path,
) -> Result<Option<StoreMaintenanceLock>, ServiceError> {
    std::fs::create_dir_all(runs_dir)?;
    let file = open_lock_file(&runs_dir.join(".maintenance.lock"))?;
    Ok(try_lock_file(file)?.map(|file| StoreMaintenanceLock(file, runs_dir.to_owned())))
}

/// Stable inode, separate from the durable generation record. Membership is
/// the innermost lease: take it after other store/run leases, never across an
/// await, and never acquire run leases from a membership reader or writer.
#[derive(Debug)]
pub(crate) struct MembershipLock(pub(super) File, pub(super) Utf8PathBuf);

impl Drop for MembershipLock {
    fn drop(&mut self) {
        unlock_advisory_file(&self.0, &self.1);
    }
}

pub(super) const MEMBERSHIP_LOCK: &str = ".membership.lock";
pub(super) const MEMBERSHIP_GENERATION: &str = ".membership.generation";

fn open_membership_file(runs_dir: &Utf8Path, name: &str) -> Result<File, ServiceError> {
    let path = runs_dir.join(name);
    match std::fs::symlink_metadata(&path) {
        Ok(meta) if !meta.is_file() => {
            return Err(ServiceError::invalid(format!(
                "`{path}` is not a plain file"
            )));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    open_lock_file(&path)
}

pub(super) fn membership_generation(runs_dir: &Utf8Path) -> Option<uuid::Uuid> {
    use std::io::Read as _;
    let path = runs_dir.join(MEMBERSHIP_GENERATION);
    if !is_regular_file(&path).ok()? {
        return None;
    }
    // Read one extra byte to reject oversized records without allocating.
    let mut bytes = [0; 48];
    let mut file = File::open(path).ok()?;
    file.read_exact(&mut bytes).ok()?;
    if file.read(&mut [0]).ok()? != 0 {
        return None;
    }
    let (token, digest) = bytes.split_at(16);
    (Sha256::digest(token)[..] == *digest)
        .then(|| uuid::Uuid::from_slice(token).expect("fixed-length generation"))
}

fn advance_membership_generation(runs_dir: &Utf8Path) -> Result<(), ServiceError> {
    let mut file = open_membership_file(runs_dir, MEMBERSHIP_GENERATION)?;
    let generation = uuid::Uuid::now_v7();
    let mut record = [0; 48];
    record[..16].copy_from_slice(generation.as_bytes());
    record[16..].copy_from_slice(&Sha256::digest(generation.as_bytes()));
    // In-place under the stable lock: an interrupted write cannot accompany a
    // visible mutation, and a torn record cannot prove cache membership.
    file.write_all(&record)?;
    file.set_len(record.len() as u64)?;
    file.sync_all()?;
    crate::fork_commit::sync_fork_dir(runs_dir)?;
    Ok(())
}

pub(crate) fn init_membership_generation(runs_dir: &Utf8Path) -> Result<(), ServiceError> {
    let lock = open_membership_file(runs_dir, MEMBERSHIP_LOCK)?;
    lock.lock()?;
    let _lease = MembershipLock(lock, runs_dir.join(MEMBERSHIP_LOCK));
    if membership_generation(runs_dir).is_none() {
        advance_membership_generation(runs_dir)?;
    }
    Ok(())
}

/// A missing, corrupt, or inaccessible generation cannot authorize indexing.
#[cfg(test)]
pub(crate) fn try_read_membership(runs_dir: &Utf8Path) -> Option<(MembershipLock, uuid::Uuid)> {
    let path = runs_dir.join(MEMBERSHIP_LOCK);
    if !is_regular_file(&path).ok()? {
        return None;
    }
    let file = OpenOptions::new().read(true).write(true).open(&path).ok()?;
    file.try_lock_shared().ok()?;
    let lease = MembershipLock(file, path);
    Some((lease, membership_generation(runs_dir)?))
}

/// Acquires the shared lease for a list census or indexed page. This may wait
/// for a membership writer; callers run it on a blocking worker and retain the
/// lease through all candidate validation. Missing coordination permits only
/// an uncached census, while lock failures are surfaced rather than racing a
/// writer.
pub(crate) fn read_membership(
    runs_dir: &Utf8Path,
) -> Result<Option<(MembershipLock, Option<uuid::Uuid>)>, ServiceError> {
    let path = runs_dir.join(MEMBERSHIP_LOCK);
    if !is_regular_file(&path)? {
        return Ok(None);
    }
    let file = OpenOptions::new().read(true).write(true).open(&path)?;
    file.lock_shared()?;
    let lease = MembershipLock(file, path);
    Ok(Some((lease, membership_generation(runs_dir))))
}

/// Membership is coordinated only when the stable lock inode exists. An
/// exclusive-only root without `.membership.lock` performs its directory
/// mutation without creating shared coordination; a present but non-plain
/// lock still fails closed. Callers hold the returned lease only for the
/// synchronous mutation on the same thread, never across an `.await`.
pub(crate) fn change_run_membership(
    run_dir: &Utf8Path,
) -> Result<Option<MembershipLock>, ServiceError> {
    let runs_dir = run_dir
        .parent()
        .ok_or_else(|| ServiceError::invalid("run directory has no parent"))?;
    let runs_dir = if runs_dir.as_str().is_empty() {
        Utf8Path::new(".")
    } else {
        runs_dir
    };
    let lock_path = runs_dir.join(MEMBERSHIP_LOCK);
    match std::fs::symlink_metadata(&lock_path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Ok(meta) if !meta.is_file() => {
            return Err(ServiceError::invalid(format!(
                "`{lock_path}` is not a plain file"
            )));
        }
        Ok(_) => {}
        Err(error) => return Err(error.into()),
    }
    let file = open_membership_file(runs_dir, MEMBERSHIP_LOCK)?;
    file.lock()?;
    let lease = MembershipLock(file, lock_path.clone());
    advance_membership_generation(runs_dir)?;
    Ok(Some(lease))
}
