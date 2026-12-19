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
    pub(crate) publication_id: String,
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
fn sync_store_dir(dir: &camino::Utf8Path) -> Result<(), StoreError> {
    sync_dir(dir).at("sync_directory", dir)
}
mod diagnostic;
pub(super) use diagnostic::StoreError;
use diagnostic::StoreIo;
mod files;
use files::{
    AnchoredFile, create_stage, open_no_follow, rename_from, rename_verified, unlink_stage,
};
mod expiry;
pub(crate) use expiry::IdempotencySweep;
pub(super) use expiry::ensure_current;
pub use expiry::migrate_idempotency_index;
mod pending;
use pending::*;
pub(crate) use pending::{
    BindPendingError, ClaimOutcome, OwnerCheck, bind_pending_gated, check_pending_owner_gated,
    claim_pending_bound, load_durable_pending_digest_result, release_durable_pending_gated,
};
#[cfg(test)]
pub(crate) use pending::{
    check_pending_owner, claim_durable_pending, claim_durable_pending_for_target_gated,
    claim_durable_pending_gated, release_durable_pending,
};
use service::MAX_IDEMPOTENCY_FILE_BYTES;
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
fn require_publication_id(
    path: &camino::Utf8Path,
    record: &DurableIdempotencyRecord,
) -> Result<(), StoreError> {
    if record.publication_id.trim().is_empty() {
        return Err(StoreError::invalid(
            "validate_ready",
            path,
            "empty_publication_id",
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
    require_publication_id(path, &record)?;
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
    if let Some(existing) = &existing
        && (existing.digest != digest || existing.binding.as_ref() != binding)
    {
        return Err(StoreReadyError::DigestConflict);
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
        publication_id: uuid::Uuid::now_v7().to_string(),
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
mod tests;
