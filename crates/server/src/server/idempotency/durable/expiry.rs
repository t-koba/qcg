//! Idle shared-lock expiry ownership; peers apply their frozen TTL to indexed creation times.
use super::*;

#[cfg(test)]
use super::tests::store_durable_ready;
use std::io::ErrorKind::{DirectoryNotEmpty, NotFound};
use std::sync::{Arc, Mutex};
use std::{fs, time::Duration};
use tokio_util::sync::CancellationToken;
#[derive(Debug)]
pub(crate) struct IdempotencySweep {
    interval: Duration,
    max_entries: usize,
    temps: Mutex<Option<fs::ReadDir>>,
    gates: Mutex<Option<fs::ReadDir>>,
    due: Mutex<DueCursor>,
}
impl Default for IdempotencySweep {
    fn default() -> Self {
        Self::new(
            policy::IDEMPOTENCY_SWEEP_INTERVAL,
            policy::IDEMPOTENCY_SWEEP_MAX_ENTRIES,
        )
    }
}
impl IdempotencySweep {
    pub(crate) fn new(interval: Duration, max_entries: usize) -> Self {
        Self {
            interval,
            max_entries,
            temps: Default::default(),
            gates: Default::default(),
            due: Default::default(),
        }
    }
    pub(crate) async fn run(
        self: Arc<Self>,
        runs: Utf8PathBuf,
        ttl: Duration,
        shutdown: CancellationToken,
    ) {
        while !shutdown.is_cancelled() {
            let sweep = Arc::clone(&self);
            let directory = runs.clone();
            let stop = shutdown.clone();
            let result = tokio::task::spawn_blocking(move || {
                sweep.pass_at(&directory, ttl, now_unix, &stop)
            })
            .await;
            match result {
                Err(error) => StoreError::invalid(
                    "sweep_idempotency",
                    &idempotency_dir(&runs),
                    if error.is_panic() {
                        "panic"
                    } else {
                        "task_cancelled"
                    },
                )
                .warn_maintenance(),
                Ok(Err(error)) => error.warn_maintenance(),
                Ok(Ok(_)) => {}
            }
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tokio::time::sleep(self.interval) => {}
            }
        }
    }
    // Independent bounded retirement, traversal, temp and gate work (see server guide).
    fn pass_at(
        &self,
        runs: &Utf8PathBuf,
        ttl: Duration,
        unix: impl FnOnce() -> Result<u64, std::time::SystemTimeError>,
        stop: &CancellationToken,
    ) -> Result<usize, StoreError> {
        let _lock = acquire_maintenance_lock(runs, stop)?;
        check_stop(stop, &idempotency_dir(runs))?;
        ensure_current_locked(runs)?;
        let now = unix().map_err(|_| {
            StoreError::invalid("read_clock", &idempotency_dir(runs), "before_unix_epoch")
        })?;
        let root = idempotency_dir(runs).join(".expiry");
        let mut consumed = 0;
        let mut failure = None;
        let mut cursor = self
            .due
            .lock()
            .map_err(|_| StoreError::invalid("lock_due_cursor", &root, "poisoned"))?;
        let result = (|| {
            ensure_dir(&root)?;
            let mut probes = self.max_entries.saturating_mul(16 * 16);
            if now < ttl.as_secs().max(1) {
                return Ok(());
            }
            let cutoff = format!("{:016x}", now - ttl.as_secs().max(1));
            for _ in 0..self.max_entries.saturating_mul(2) {
                if consumed >= self.max_entries {
                    break;
                }
                let Some(path) = due_work(&root, &cutoff, &mut probes, stop, &mut cursor)? else {
                    break;
                };
                if let Err(error) = reap(runs, &path, now, ttl) {
                    failure.get_or_insert(error);
                } else {
                    consumed += 1;
                }
            }
            Ok(())
        })();
        let temp_result = self.clean_files(temp_dir(runs)?, &self.temps, stop, |path| {
            clean_temp(path, now)
        });
        let gates = execution::directory(runs);
        ensure_dir(&gates)?;
        let gate_result = self.clean_files(gates, &self.gates, stop, |path| {
            if path
                .file_name()
                .and_then(|n| n.strip_suffix(".lock"))
                .is_some_and(canonical_key_hash)
            {
                execution::reclaim(runs, path)?;
            }
            Ok(())
        });
        check_stop(stop, &idempotency_dir(runs))?;
        result
            .and(temp_result)
            .and(gate_result)
            .and(failure.map_or(Ok(()), Err))
            .map(|()| consumed)
    }
    fn clean_files(
        &self,
        dir: Utf8PathBuf,
        cursor: &Mutex<Option<fs::ReadDir>>,
        stop: &CancellationToken,
        clean: impl Fn(&camino::Utf8Path) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let mut cursor = cursor
            .lock()
            .map_err(|_| StoreError::invalid("lock_cleanup_cursor", &dir, "poisoned"))?;
        if cursor.is_none() {
            *cursor = Some(fs::read_dir(&dir).at("read_dir", &dir)?);
        }
        for _ in 0..self.max_entries {
            check_stop(stop, &dir)?;
            let Some(entry) = cursor.as_mut().unwrap().next() else {
                *cursor = None;
                break;
            };
            // Non-UTF8 names cannot be generated temp or gate files.
            if let Ok(path) = Utf8PathBuf::from_path_buf(entry.at("read_entry", &dir)?.path()) {
                clean(&path)?;
            }
        }
        Ok(())
    }
}
fn check_stop(stop: &CancellationToken, path: &camino::Utf8Path) -> Result<(), StoreError> {
    if stop.is_cancelled() {
        Err(StoreError::invalid("sweep_idempotency", path, "shutdown"))
    } else {
        Ok(())
    }
}
fn ensure_dir(path: &Utf8PathBuf) -> Result<(), StoreError> {
    match fs::create_dir(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(StoreError::io("create_dir", path, e)),
    }
    let metadata = fs::symlink_metadata(path).at("symlink_metadata", path)?;
    if !metadata.is_dir() {
        return Err(StoreError::invalid(
            "validate_directory",
            path,
            "not_a_directory",
        ));
    }
    // Sync even on retry after an earlier failed parent sync.
    sync_store_dir(path.parent().unwrap())
}
pub(super) fn temp_dir(runs: &Utf8PathBuf) -> Result<Utf8PathBuf, StoreError> {
    let path = idempotency_dir(runs).join(".temps");
    ensure_dir(&path)?;
    Ok(path)
}
// Index the exact current Ready bytes; UUID prevents generation reuse.
fn expiry_path(runs: &Utf8PathBuf, created_at: u64, bytes: &[u8]) -> Utf8PathBuf {
    format!("{created_at:016x}")
        .chars()
        .fold(idempotency_dir(runs).join(".expiry"), |dir, digit| {
            dir.join(digit.to_string())
        })
        .join(hex::encode(Sha256::digest(bytes)))
}

fn remove_legacy_work(
    runs: &Utf8PathBuf,
    record: &DurableIdempotencyRecord,
    bytes: &[u8],
) -> Result<(), StoreError> {
    let path = expiry_path(runs, record.created_at_unix, bytes);
    match read_bounded_idempotency_file(&path) {
        BoundedRead::Present(indexed) if indexed == bytes => {
            fs::remove_file(&path).at("remove_file", &path)?;
            sync_store_dir(path.parent().unwrap())?;
        }
        BoundedRead::Present(_) => {
            return Err(StoreError::invalid(
                "validate_expiry",
                &path,
                "identity_mismatch",
            ));
        }
        BoundedRead::Absent => {}
        BoundedRead::Unreadable(error) => return Err(error),
    }
    Ok(())
}

pub(super) fn register(runs: &Utf8PathBuf, bytes: &[u8]) -> Result<(), StoreError> {
    let record: DurableIdempotencyRecord = serde_json::from_slice(bytes).map_err(|_| {
        StoreError::invalid(
            "parse_record",
            &idempotency_dir(runs),
            "invalid_json_record",
        )
    })?;
    super::require_publication_id(&idempotency_path(runs, &record.key), &record)?;
    let mut dir = idempotency_dir(runs).join(".expiry");
    ensure_dir(&dir)?;
    for digit in format!("{:016x}", record.created_at_unix).chars() {
        dir.push(digit.to_string());
        ensure_dir(&dir)?;
    }
    let path = expiry_path(runs, record.created_at_unix, bytes);
    publish(runs, &path, bytes)
}
fn publish(runs: &Utf8PathBuf, path: &Utf8PathBuf, bytes: &[u8]) -> Result<(), StoreError> {
    let tmp = temp_dir(runs)?.join(format!(
        "{}.tmp-{}",
        hex::encode(Sha256::digest(bytes)),
        uuid::Uuid::now_v7()
    ));
    let file = create_stage(&tmp).at("create_file", &tmp)?;
    let stage = write_stage(file, &tmp, bytes)?;
    publish_stage(stage, &tmp, path, "rename")?;
    sync_store_dir(path.parent().unwrap())
}
fn required_bytes(path: &camino::Utf8Path) -> Result<Vec<u8>, StoreError> {
    match read_bounded_idempotency_file(path) {
        BoundedRead::Present(bytes) => Ok(bytes),
        BoundedRead::Absent => Err(StoreError::invalid("read_record", path, "missing_record")),
        BoundedRead::Unreadable(e) => Err(e),
    }
}
const CURRENT_INDEX_VERSION: &[u8] = b"2";
const PREVIOUS_INDEX_VERSION: &[u8] = b"1";
const EXPIRY_RADIX_DEPTH: u8 = 16;

const MIGRATION_REQUIRED: &str = concat!(
    "offline conversion required: stop all qcg writers, then run ",
    "qcg runs migrate-idempotency-index --runs-dir <runs-dir>"
);

fn complete(runs: &Utf8PathBuf) -> Result<bool, StoreError> {
    let marker = idempotency_dir(runs).join(".expiry-complete");
    match read_bounded_idempotency_file(&marker) {
        BoundedRead::Present(bytes) if bytes == CURRENT_INDEX_VERSION => Ok(true),
        // Version 1 indexed legacy Ready bytes; only the offline converter may accept it.
        BoundedRead::Present(bytes) if bytes == PREVIOUS_INDEX_VERSION => Ok(false),
        BoundedRead::Present(_) => Err(StoreError::invalid(
            "validate_marker",
            &marker,
            "invalid_migration_marker",
        )),
        BoundedRead::Unreadable(e) => Err(e),
        BoundedRead::Absent => Ok(false),
    }
}

pub(in crate::server::idempotency) fn ensure_current(
    runs: &Utf8PathBuf,
    initialize: bool,
) -> Result<(), StoreError> {
    if complete(runs)? {
        return Ok(());
    }
    // Start preflight may look for replays, but must not create a store.
    let dir = idempotency_dir(runs);
    if !initialize && !dir.try_exists().at("check_directory", &dir)? {
        return Ok(());
    }
    let _lock = acquire_idempotency_lock(runs)?;
    ensure_current_locked(runs)
}

fn ensure_current_locked(runs: &Utf8PathBuf) -> Result<(), StoreError> {
    if complete(runs)? {
        return Ok(());
    }
    let dir = idempotency_dir(runs);
    // Prove emptiness under the metadata lock, not from a racy pre-create check.
    // At most two entries: the lock itself and the first sign of existing state.
    for entry in fs::read_dir(&dir).at("read_dir", &dir)? {
        if entry.at("read_entry", &dir)?.file_name() != ".idempotency.lock" {
            return Err(StoreError::invalid(
                "require_index",
                &dir,
                MIGRATION_REQUIRED,
            ));
        }
    }
    publish(runs, &dir.join(".expiry-complete"), CURRENT_INDEX_VERSION)
}

fn validate_legacy_expiry_leaf(runs: &Utf8PathBuf, path: &Utf8PathBuf) -> Result<(), StoreError> {
    let bytes = required_bytes(path)?;
    let mut value: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|_| StoreError::invalid("parse_record", path, "invalid_json_record"))?;
    let object = value
        .as_object_mut()
        .ok_or_else(|| StoreError::invalid("parse_record", path, "invalid_json_record"))?;
    let legacy = !object.contains_key("publication_id");
    if legacy {
        // A local placeholder validates the former record shape; it is never stored.
        object.insert(
            "publication_id".into(),
            uuid::Uuid::nil().to_string().into(),
        );
    }
    let record: DurableIdempotencyRecord = serde_json::from_value(value)
        .map_err(|_| StoreError::invalid("parse_record", path, "invalid_json_record"))?;
    if expiry_path(runs, record.created_at_unix, &bytes) != *path {
        return Err(StoreError::invalid(
            "validate_expiry",
            path,
            "identity_mismatch",
        ));
    }
    if !legacy {
        return super::require_publication_id(path, &record);
    }
    let ready = idempotency_path(runs, &record.key);
    match read_bounded_idempotency_file(&ready) {
        BoundedRead::Present(current) if current == bytes => Err(StoreError::invalid(
            "migrate_expiry",
            path,
            "legacy_ready_not_converted",
        )),
        BoundedRead::Present(_) | BoundedRead::Absent => remove_legacy_work(runs, &record, &bytes),
        BoundedRead::Unreadable(error) => Err(error),
    }
}

fn scan_legacy_expiry_branch(
    runs: &Utf8PathBuf,
    dir: &Utf8PathBuf,
    depth: u8,
) -> Result<(), StoreError> {
    for entry in fs::read_dir(dir).at("read_dir", dir)? {
        let entry = entry.at("read_entry", dir)?;
        let path = Utf8PathBuf::from_path_buf(entry.path())
            .map_err(|_| StoreError::invalid("read_entry", dir, "non_utf8"))?;
        let name = path.file_name().unwrap_or_default();
        let meta = fs::symlink_metadata(&path).at("symlink_metadata", &path)?;
        if depth < EXPIRY_RADIX_DEPTH
            && meta.is_dir()
            && name.len() == 1
            && name
                .bytes()
                .next()
                .is_some_and(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            scan_legacy_expiry_branch(runs, &path, depth + 1)?;
        } else if depth == EXPIRY_RADIX_DEPTH && meta.is_file() {
            validate_legacy_expiry_leaf(runs, &path)?;
        } else {
            return Err(StoreError::invalid(
                "migrate_expiry",
                &path,
                "invalid_radix_entry",
            ));
        }
    }
    Ok(())
}

fn migrate_legacy_expiry(runs: &Utf8PathBuf) -> Result<(), StoreError> {
    let root = idempotency_dir(runs).join(".expiry");
    match fs::symlink_metadata(&root) {
        Ok(meta) if meta.is_dir() => scan_legacy_expiry_branch(runs, &root, 0),
        Ok(_) => Err(StoreError::invalid(
            "migrate_expiry",
            &root,
            "invalid_radix_root",
        )),
        Err(error) if error.kind() == NotFound => Ok(()),
        Err(error) => Err(StoreError::io("symlink_metadata", &root, error)),
    }
}

/// Offline conversion. Returns false if the store was already current.
pub fn migrate_idempotency_index(runs: &Utf8Path) -> anyhow::Result<bool> {
    migrate(&runs.to_owned()).map_err(|e| anyhow::anyhow!("{} at {}: {e}", e.operation, e.path))
}

fn migrate(runs: &Utf8PathBuf) -> Result<bool, StoreError> {
    let _lock = acquire_idempotency_lock(runs)?;
    if complete(runs)? {
        return Ok(false);
    }
    let dir = idempotency_dir(runs);
    let temps = temp_dir(runs)?;
    for entry in fs::read_dir(&dir).at("read_dir", &dir)? {
        if let Ok(path) = Utf8PathBuf::from_path_buf(entry.at("read_entry", &dir)?.path()) {
            discover(runs, &temps, &path)?;
        }
    }
    migrate_legacy_expiry(runs)?;
    publish(runs, &dir.join(".expiry-complete"), CURRENT_INDEX_VERSION)?;
    Ok(true)
}
fn discover(runs: &Utf8PathBuf, temps: &Utf8PathBuf, path: &Utf8PathBuf) -> Result<(), StoreError> {
    let name = path.file_name().unwrap();
    if !(name.strip_suffix(".json").is_some_and(canonical_key_hash) || generated_temp(name)) {
        return Ok(());
    }
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(StoreError::io("symlink_metadata", path, e)),
    };
    if name.strip_suffix(".json").is_some_and(canonical_key_hash) {
        let mut bytes = required_bytes(path)?;
        let mut legacy: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|_| StoreError::invalid("parse_record", path, "invalid_json_record"))?;
        let object = legacy
            .as_object_mut()
            .ok_or_else(|| StoreError::invalid("parse_record", path, "invalid_json_record"))?;
        let missing_publication_id = !object.contains_key("publication_id");
        if missing_publication_id {
            object.insert(
                "publication_id".into(),
                uuid::Uuid::now_v7().to_string().into(),
            );
        }
        let record: DurableIdempotencyRecord = serde_json::from_value(legacy.clone())
            .map_err(|_| StoreError::invalid("parse_record", path, "invalid_json_record"))?;
        if idempotency_path(runs, &record.key) != *path {
            return Err(StoreError::invalid(
                "validate_ready",
                path,
                "key_hash_mismatch",
            ));
        }
        if missing_publication_id {
            remove_legacy_work(runs, &record, &bytes)?;
            bytes = serde_json::to_vec(&legacy)
                .map_err(|error| StoreError::json("serialize_ready", path, error))?;
            publish(runs, path, &bytes)?;
        }
        super::require_publication_id(path, &record)?;
        register(runs, &bytes)?;
    } else if meta.file_type().is_symlink() {
        // Exact generated staging leaves under locked, trusted runs-dir ancestry:
        // unlink never follows the leaf; no target content or identity is trusted.
        #[cfg(windows)]
        if std::os::windows::fs::FileTypeExt::is_symlink_dir(&meta.file_type()) {
            fs::remove_dir(path).at("remove_dir", path)?;
        } else {
            fs::remove_file(path).at("remove_file", path)?;
        }
        #[cfg(not(windows))]
        fs::remove_file(path).at("remove_file", path)?;
        sync_store_dir(&idempotency_dir(runs))?;
    } else if meta.is_file() {
        let target = temps.join(name);
        match fs::symlink_metadata(&target) {
            Ok(_) => {
                return Err(StoreError::invalid(
                    "migrate_temp",
                    &target,
                    "temp_collision",
                ));
            }
            Err(e) if e.kind() == NotFound => {}
            Err(e) => return Err(StoreError::io("symlink_metadata", &target, e)),
        }
        super::rename_verified(path, &target).at("rename", &target)?;
        sync_store_dir(temps)?;
        sync_store_dir(&idempotency_dir(runs))?;
    }
    Ok(())
}
#[derive(Debug, Default)]
struct DueCursor {
    branches: Vec<(Utf8PathBuf, u8)>,
    leaf: Option<fs::ReadDir>,
}
// The fixed 16-level radix bounds child probes; count probes, leaf entries, and
// pruning attempts. Retain positions on failure to retry without rescanning.
fn due_work(
    root: &Utf8PathBuf,
    cutoff: &str,
    probes: &mut usize,
    stop: &CancellationToken,
    cursor: &mut DueCursor,
) -> Result<Option<Utf8PathBuf>, StoreError> {
    let ceiling = cutoff
        .chars()
        .fold(root.clone(), |dir, digit| dir.join(digit.to_string()));
    if cursor.branches.is_empty() {
        cursor.branches.push((root.clone(), 0));
    }
    while *probes > 0 && !cursor.branches.is_empty() {
        check_stop(stop, root)?;
        *probes -= 1;
        if let Some(entries) = &mut cursor.leaf {
            if let Some(entry) = entries.next() {
                let leaf = &cursor.branches.last().unwrap().0;
                return Utf8PathBuf::from_path_buf(entry.at("read_entry", leaf)?.path())
                    .map(Some)
                    .map_err(|_| StoreError::invalid("read_entry", leaf, "non_utf8"));
            }
            cursor.leaf = None;
        }
        let (dir, next) = cursor.branches.last_mut().unwrap();
        if *next == EXPIRY_RADIX_DEPTH {
            if dir != root {
                match fs::remove_dir(&*dir) {
                    Ok(()) => {}
                    Err(e) if matches!(e.kind(), DirectoryNotEmpty | NotFound) => {}
                    Err(e) => return Err(StoreError::io("remove_dir", dir, e)),
                }
                // Keep the exhausted branch until its removal is durable.
                match sync_dir(dir.parent().unwrap()) {
                    Ok(()) => {}
                    Err(e) if e.kind() == NotFound => {} // Peer pruned ancestors; climb to a surviving parent.
                    Err(e) => {
                        return Err(StoreError::io("sync_directory", dir.parent().unwrap(), e));
                    }
                }
            }
            cursor.branches.pop();
            continue;
        }
        let child = dir.join((b"0123456789abcdef"[*next as usize] as char).to_string());
        *next += 1;
        if child > ceiling {
            *next = EXPIRY_RADIX_DEPTH;
            continue;
        }
        match fs::symlink_metadata(&child) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(StoreError::io("symlink_metadata", &child, e)),
            Ok(meta) if !meta.is_dir() => continue,
            Ok(_) if cursor.branches.len() == EXPIRY_RADIX_DEPTH as usize => {
                cursor.leaf = Some(fs::read_dir(&child).at("read_dir", &child)?);
                cursor.branches.push((child, EXPIRY_RADIX_DEPTH));
            }
            Ok(_) => cursor.branches.push((child, 0)),
        }
    }
    Ok(None)
}
fn reap(runs: &Utf8PathBuf, work: &Utf8PathBuf, now: u64, ttl: Duration) -> Result<(), StoreError> {
    // A foreign leaf name is not safe diagnostic metadata.
    if !work.file_name().is_some_and(canonical_key_hash) {
        return Err(StoreError::invalid(
            "validate_expiry",
            work.parent().unwrap(),
            "invalid_leaf",
        ));
    }
    let scheduled = required_bytes(work)?;
    let record: DurableIdempotencyRecord = serde_json::from_slice(&scheduled)
        .map_err(|_| StoreError::invalid("parse_record", work, "invalid_json_record"))?;
    super::require_publication_id(work, &record)?;
    let expected = expiry_path(runs, record.created_at_unix, &scheduled);
    if *work != expected {
        return Err(StoreError::invalid(
            "validate_expiry",
            work,
            "identity_mismatch",
        ));
    }
    let ready = idempotency_path(runs, &record.key);
    match read_bounded_idempotency_file(&ready) {
        BoundedRead::Present(bytes) => {
            let current: DurableIdempotencyRecord = serde_json::from_slice(&bytes)
                .map_err(|_| StoreError::invalid("parse_record", &ready, "invalid_json_record"))?;
            super::require_publication_id(&ready, &current)?;
            if current.key != record.key {
                return Err(StoreError::invalid(
                    "validate_ready",
                    &ready,
                    "key_hash_mismatch",
                ));
            }
            if bytes == scheduled {
                if !current.expired_at(now, ttl) {
                    return Err(StoreError::invalid("validate_expiry", work, "not_due"));
                }
                // Retire exact resolved evidence and sync it before Ready.
                // Ambiguous Pending survives; failed removal/sync retries
                // with the Ready still present under this metadata lock.
                retire_ready_pending(runs, &current, None)?;
                fs::remove_file(&ready).at("remove_file", &ready)?;
            }
        }
        BoundedRead::Absent => {}
        BoundedRead::Unreadable(e) => return Err(e),
    }
    // Retry this sync even if Ready is absent after an earlier failed sync.
    sync_store_dir(&idempotency_dir(runs))?;
    fs::remove_file(work).at("remove_file", work)?;
    if let Err(error) = sync_store_dir(work.parent().unwrap()) {
        // Restore retryable evidence if retirement could not be made durable.
        register(runs, &scheduled)?;
        return Err(error);
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;

    fn runs() -> Utf8PathBuf {
        let dir = std::env::temp_dir().join(format!("qcg-expiry-{}", uuid::Uuid::now_v7()));
        let runs = Utf8PathBuf::from_path_buf(dir).unwrap();
        ensure_current(&runs, true).unwrap();
        runs
    }

    fn ready(runs: &Utf8PathBuf, key: &str, created: u64, indexed: bool) -> Utf8PathBuf {
        let record = DurableIdempotencyRecord {
            binding: None,
            key: key.into(),
            digest: "digest".into(),
            run_id: "run".into(),
            created_at_unix: created,
            generation: 1,
            publication_id: uuid::Uuid::now_v7().to_string(),
        };
        let bytes = serde_json::to_vec(&record).unwrap();
        if indexed {
            register(runs, &bytes).unwrap();
        }
        let path = idempotency_path(runs, key);
        fs::write(&path, bytes).unwrap();
        path
    }

    fn legacy_ready(runs: &Utf8PathBuf, key: &str, created: u64) -> Utf8PathBuf {
        let path = idempotency_path(runs, key);
        let old_record = serde_json::json!({
            "key": key,
            "digest": "digest",
            "run_id": "run",
            "created_at_unix": created,
            "generation": 1
        });
        fs::write(&path, serde_json::to_vec(&old_record).unwrap()).unwrap();
        path
    }

    fn index_files(dir: &camino::Utf8Path) -> Vec<Utf8PathBuf> {
        fs::read_dir(dir)
            .unwrap()
            .flat_map(|e| {
                let path = Utf8PathBuf::from_path_buf(e.unwrap().path()).unwrap();
                if path.is_dir() {
                    index_files(&path)
                } else {
                    vec![path]
                }
            })
            .collect()
    }

    #[test]
    fn store_failures_identify_operation_and_path_without_payloads() {
        // The warn callsite's cached interest is process-wide: under the
        // single-dispatch fast path, a parallel test's first use of the
        // callsite on a thread without a scoped subscriber caches
        // Interest::never, which can land between this capture's rebuild
        // and its warn. Run alone, as the otlp capture tests do; see
        // tests::isolate_environment_test.
        if crate::tests::isolate_environment_test(
            "server::idempotency::durable::expiry::tests::store_failures_identify_operation_and_path_without_payloads",
        ) {
            return;
        }
        use super::super::tests::capture_logs;
        let runs = runs();
        let dir = idempotency_dir(&runs);
        let private = "PRIVATE_REQUEST_CONTENT";
        fs::remove_dir(dir.join(".temps")).unwrap();
        for name in [".temps", ".execution"] {
            let path = dir.join(name);
            fs::write(&path, private).unwrap();
            let (_, logs) = capture_logs(|| {
                IdempotencySweep::default()
                    .pass_at(
                        &runs,
                        Duration::from_secs(1),
                        now_unix,
                        &CancellationToken::new(),
                    )
                    .unwrap_err()
                    .warn_maintenance()
            });
            for field in [
                "idempotency_maintenance_incomplete",
                "validate_directory",
                "not_a_directory",
                path.as_str(),
            ] {
                assert!(logs.contains(field), "{logs}");
            }
            assert!(!logs.contains(private));
            fs::remove_file(path).unwrap();
        }
        fs::remove_file(dir.join(".expiry-complete")).unwrap();
        fs::write(
            idempotency_path(&runs, private),
            format!(r#"{{"generation":"{private}"}}"#),
        )
        .unwrap();
        let (_, logs) = capture_logs(|| migrate(&runs).unwrap_err().warn_maintenance());
        assert!(
            logs.contains("parse_record") && !logs.contains(private),
            "{logs}"
        );
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn exact_due_ready_retires_only_resolved_pending() {
        let runs = runs();
        let _lock = acquire_idempotency_lock(&runs).unwrap();
        for field in [
            "exact",
            "key",
            "digest",
            "run_id",
            "generation",
            "corrupt",
            "unreadable",
        ] {
            let path = ready(&runs, field, 1, true);
            let work = index_files(&idempotency_dir(&runs).join(".expiry"))
                .pop()
                .unwrap();
            let pending = pending_path(&runs, field);
            let mut record = serde_json::json!({
                "key": field, "digest": "digest", "run_id": "run",
                "operation_id": "00000000-0000-0000-0000-000000000000",
                "owner": "owner", "generation": 1, "created_at_unix": 1
            });
            if !["exact", "corrupt", "unreadable"].contains(&field) {
                record[field] = if field == "generation" {
                    serde_json::json!(2)
                } else {
                    serde_json::json!("different")
                };
            }
            let bytes = if field == "corrupt" {
                b"{torn".to_vec()
            } else {
                serde_json::to_vec(&record).unwrap()
            };
            if field == "unreadable" {
                fs::create_dir(&pending).unwrap();
            } else {
                fs::write(&pending, &bytes).unwrap();
            }
            reap(&runs, &work, 100, Duration::from_secs(10)).unwrap();
            assert!(!path.exists());
            assert!(!work.exists());
            match field {
                "exact" => assert!(!pending.exists()),
                "unreadable" => assert!(pending.is_dir()),
                _ => assert_eq!(fs::read(&pending).unwrap(), bytes, "{field}"),
            }
        }
        drop(_lock);
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn pending_retirement_requires_exact_present_due_ready() {
        let runs = runs();
        let _lock = acquire_idempotency_lock(&runs).unwrap();
        let ready = ready(&runs, "key", 1, true);
        let work = index_files(&idempotency_dir(&runs).join(".expiry"))
            .pop()
            .unwrap();
        let pending = pending_path(&runs, "key");
        let bytes = br#"{"key":"key","digest":"digest","run_id":"run","operation_id":"00000000-0000-0000-0000-000000000000","owner":"owner","generation":1,"created_at_unix":1}"#;
        fs::write(&pending, bytes).unwrap();
        let ttl = Duration::from_secs(10);
        assert!(reap(&runs, &work, 10, ttl).is_err());
        assert!(ready.exists());
        assert_eq!(fs::read(&pending).unwrap(), bytes);
        // A stale schedule must not resolve Pending against a new publication,
        // even when every operation field and timestamp is identical.
        let mut successor: DurableIdempotencyRecord =
            serde_json::from_slice(&fs::read(&ready).unwrap()).unwrap();
        successor.publication_id = uuid::Uuid::now_v7().to_string();
        fs::write(&ready, serde_json::to_vec(&successor).unwrap()).unwrap();
        reap(&runs, &work, 100, ttl).unwrap();
        assert!(ready.exists());
        assert_eq!(fs::read(&pending).unwrap(), bytes);
        // Without the Ready itself, the index alone cannot resolve Pending.
        let scheduled = fs::read(&ready).unwrap();
        register(&runs, &scheduled).unwrap();
        let work = index_files(&idempotency_dir(&runs).join(".expiry"))
            .pop()
            .unwrap();
        fs::remove_file(&ready).unwrap();
        reap(&runs, &work, 100, ttl).unwrap();
        assert_eq!(fs::read(&pending).unwrap(), bytes);
        drop(_lock);
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn maintenance_reclaims_process_exit_leftovers_with_bounded_cursor() {
        let runs = runs();
        assert!(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "server::idempotency::execution_gate_tests::gate_process"
                ])
                .env("QCG_GATE_TEST_RUNS", runs.as_str())
                .env("QCG_GATE_TEST_MODE", "leftover")
                .status()
                .unwrap()
                .success()
        );
        let dir = execution::directory(&runs);
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
        // Two more abandoned files demonstrate the independent one-entry budget.
        for key in ["abandoned-1", "abandoned-2"] {
            fs::write(
                dir.join(format!("{}.lock", hex::encode(Sha256::digest(key)))),
                b"",
            )
            .unwrap();
        }
        fs::write(
            idempotency_dir(&runs).join(".expiry-complete"),
            CURRENT_INDEX_VERSION,
        )
        .unwrap();
        let sweep = IdempotencySweep::new(Duration::from_secs(1), 1);
        for remaining in (0..3).rev() {
            sweep
                .pass_at(
                    &runs,
                    Duration::from_secs(1),
                    || Ok(u64::MAX),
                    &CancellationToken::new(),
                )
                .unwrap();
            assert_eq!(fs::read_dir(&dir).unwrap().count(), remaining);
        }
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn maintenance_reclaims_idle_but_not_held_execution_gates() {
        let runs = runs();
        let key = "gate-retention";
        let held = ExecutionGate::try_acquire(&runs, key).unwrap().unwrap();
        let path =
            execution::directory(&runs).join(format!("{}.lock", hex::encode(Sha256::digest(key))));
        fs::write(
            idempotency_dir(&runs).join(".expiry-complete"),
            CURRENT_INDEX_VERSION,
        )
        .unwrap();
        let sweep = IdempotencySweep::new(Duration::from_secs(1), 1);
        let pass = || {
            sweep
                .pass_at(
                    &runs,
                    Duration::from_secs(1),
                    || Ok(u64::MAX),
                    &CancellationToken::new(),
                )
                .unwrap()
        };
        pass();
        assert!(path.exists());
        assert!(ExecutionGate::try_acquire(&runs, key).unwrap().is_none());
        // An independent registry owner makes final-drop cleanup defer.
        let registry = open_no_follow(
            &idempotency_dir(&runs).join(".execution-registry.lock"),
            true,
            true,
            false,
            false,
        )
        .unwrap();
        registry.try_lock().unwrap();
        drop(held);
        assert!(path.exists());
        drop(registry);
        // The deferred final-drop worker and the sweep compete for the same
        // registry and lock file. Let the worker finish first, then give the
        // sweep an idle gate with no Drop owner so this assertion measures
        // maintenance reclamation rather than whichever actor wins the race.
        super::execution::wait_for_retry_workers();
        assert!(!path.exists());
        fs::write(&path, b"").unwrap();
        for _ in 0..3 {
            pass();
        }
        assert!(!path.exists());
        let successor = ExecutionGate::try_acquire(&runs, key).unwrap().unwrap();
        pass();
        assert!(ExecutionGate::try_acquire(&runs, key).unwrap().is_none());
        drop(successor);
        assert!(!path.exists(), "normal completion reclaims promptly");
        // The deferred final-drop worker may still be revisiting this runs
        // directory; let it finish before removing the directory underneath it.
        super::execution::wait_for_retry_workers();
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn offline_conversion_normalizes_old_ready_and_resumes_bounded_expiry() {
        let runs = runs();
        let ttl = Duration::from_secs(10);
        let old: Vec<_> = (0..5)
            .map(|i| legacy_ready(&runs, &format!("old-{i}"), 90))
            .collect();
        let old_bytes: Vec<_> = old.iter().map(fs::read).collect::<Result<_, _>>().unwrap();
        let live = ready(&runs, "live", 91, false);
        let sweep = IdempotencySweep::new(Duration::from_secs(60), 2);
        let stop = CancellationToken::new();
        let root = idempotency_dir(&runs).join(".expiry");
        let marker = idempotency_dir(&runs).join(".expiry-complete");
        fs::write(&marker, PREVIOUS_INDEX_VERSION).unwrap();
        let bytes = fs::read(&live).unwrap();
        let partial = expiry_path(&runs, 90, &old_bytes[0]);
        fs::create_dir_all(partial.parent().unwrap()).unwrap();
        fs::write(&partial, &old_bytes[0]).unwrap();
        let corrupt_index = expiry_path(&runs, 90, &old_bytes[1]);
        fs::create_dir_all(corrupt_index.parent().unwrap()).unwrap();
        fs::write(&corrupt_index, b"misplaced index contents").unwrap();
        let crashed_ready = legacy_ready(&runs, "crash-left", 89);
        let crashed_bytes = fs::read(&crashed_ready).unwrap();
        let crashed_work = expiry_path(&runs, 89, &crashed_bytes);
        fs::create_dir_all(crashed_work.parent().unwrap()).unwrap();
        fs::write(&crashed_work, &crashed_bytes).unwrap();
        fs::remove_file(crashed_ready).unwrap();
        let replaced_bytes = serde_json::to_vec(&serde_json::json!({
            "key": "live",
            "digest": "previous-digest",
            "run_id": "previous-run",
            "created_at_unix": 90,
            "generation": 1
        }))
        .unwrap();
        let replaced_work = expiry_path(&runs, 90, &replaced_bytes);
        fs::create_dir_all(replaced_work.parent().unwrap()).unwrap();
        fs::write(&replaced_work, &replaced_bytes).unwrap();
        assert_eq!(
            ensure_current(&runs, true).unwrap_err().to_string(),
            MIGRATION_REQUIRED
        );
        assert!(sweep.pass_at(&runs, ttl, || Ok(100), &stop).is_err());
        assert_eq!(fs::read(&marker).unwrap(), PREVIOUS_INDEX_VERSION);
        {
            let _lock = acquire_idempotency_lock(&runs).unwrap();
            assert!(reap(&runs, &partial, 100, ttl).is_err());
        }
        assert!(migrate_idempotency_index(&runs).is_err());
        assert_eq!(fs::read(&marker).unwrap(), PREVIOUS_INDEX_VERSION);
        assert_eq!(fs::read(&old[1]).unwrap(), old_bytes[1]);
        assert_eq!(fs::read(&crashed_work).unwrap(), crashed_bytes);
        assert_eq!(fs::read(&replaced_work).unwrap(), replaced_bytes);
        assert_eq!(
            fs::read(&corrupt_index).unwrap(),
            b"misplaced index contents"
        );
        fs::remove_file(&corrupt_index).unwrap();
        assert!(migrate_idempotency_index(&runs).unwrap());
        assert_eq!(fs::read(&marker).unwrap(), CURRENT_INDEX_VERSION);
        assert!(!partial.exists(), "legacy partial-index work is replaced");
        assert!(!crashed_work.exists(), "crash-left legacy work is retired");
        assert!(!replaced_work.exists(), "replaced legacy work is retired");
        assert_eq!(fs::read(&live).unwrap(), bytes);
        let normalized: Vec<_> = old.iter().map(fs::read).collect::<Result<_, _>>().unwrap();
        let mut publication_ids = std::collections::HashSet::new();
        for (i, (path, converted)) in old.iter().zip(&normalized).enumerate() {
            assert_ne!(converted, &old_bytes[i]);
            let record: DurableIdempotencyRecord = serde_json::from_slice(converted).unwrap();
            assert_eq!(record.key, format!("old-{i}"));
            assert_eq!(record.digest, "digest");
            assert_eq!(record.run_id, "run");
            assert_eq!(record.created_at_unix, 90);
            assert_eq!(record.generation, 1);
            assert!(publication_ids.insert(record.publication_id));
            assert!(path.exists());
        }
        assert_eq!(index_files(&root).len(), 6);
        assert!(!migrate_idempotency_index(&runs).unwrap());
        fs::write(&marker, PREVIOUS_INDEX_VERSION).unwrap();
        assert!(migrate_idempotency_index(&runs).unwrap());
        assert!(!migrate_idempotency_index(&runs).unwrap());
        assert_eq!(
            old.iter()
                .map(fs::read)
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            normalized
        );
        assert_eq!(fs::read(&live).unwrap(), bytes);
        assert_eq!(index_files(&root).len(), 6);
        // A completed migration never re-reads unrelated Ready keys.
        let foreign = idempotency_dir(&runs).join(format!("{}.json", "a".repeat(64)));
        fs::write(&foreign, b"not json").unwrap();
        assert_eq!(sweep.pass_at(&runs, ttl, || Ok(100), &stop).unwrap(), 2);
        assert_eq!(old.iter().filter(|p| !p.exists()).count(), 2);
        drop(sweep);
        let restart = IdempotencySweep::new(Duration::from_secs(60), 2);
        assert_eq!(restart.pass_at(&runs, ttl, || Ok(100), &stop).unwrap(), 2);
        assert_eq!(restart.pass_at(&runs, ttl, || Ok(100), &stop).unwrap(), 1);
        assert!(old.iter().all(|p| !p.exists()));
        assert!(live.exists());
        assert!(
            load_durable_ready_result(&runs, "live", Duration::from_secs(u64::MAX))
                .unwrap()
                .is_some()
        );
        assert_eq!(index_files(&root).len(), 1);
        assert_eq!(
            restart
                .pass_at(&runs, ttl, || Ok(101), &CancellationToken::new())
                .unwrap(),
            1
        );
        assert!(index_files(&root).is_empty());
        assert_eq!(fs::read(&foreign).unwrap(), b"not json");
        fs::remove_dir_all(runs).unwrap();
    }

    #[tokio::test]
    async fn resident_progress_needs_no_claim_and_joins_on_cancellation() {
        let runs = runs();
        let first = ready(&runs, "old-1", 0, true);
        let second = ready(&runs, "old-2", 0, true);
        let sweep = Arc::new(IdempotencySweep::new(Duration::from_millis(1), 1));
        let stop = CancellationToken::new();
        let future = sweep.run(runs.clone(), Duration::from_secs(1), stop.clone());
        tokio::pin!(future);
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                tokio::select! {
                    _ = &mut future => panic!("resident stopped before cancellation"),
                    _ = tokio::task::yield_now() => {}
                }
                // A one-entry budget requires a later resident pass as well
                // as startup. Both timestamps are controlled, already due.
                if !first.exists() && !second.exists() {
                    break;
                }
            }
            stop.cancel();
            future.await;
        })
        .await
        .unwrap();
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn stale_work_cannot_delete_replacement_even_with_generation_and_time_reuse() {
        let runs = runs();
        let path = ready(&runs, "key", 90, true);
        let old_bytes = fs::read(&path).unwrap();
        let root = idempotency_dir(&runs).join(".expiry");
        let old_work = index_files(&root).pop().unwrap();
        ready(&runs, "key", 90, true);
        let new_bytes = fs::read(&path).unwrap();
        assert_ne!(old_bytes, new_bytes);
        let _lock = acquire_idempotency_lock(&runs).unwrap();
        // Even an expired replacement must not be deleted by old work.
        reap(&runs, &old_work, 100, Duration::from_secs(10)).unwrap();
        assert_eq!(fs::read(&path).unwrap(), new_bytes);
        assert_eq!(index_files(&root).len(), 1);
        drop(_lock);
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn pending_evidence_and_corrupt_or_foreign_ready_survive_errors_and_retry() {
        let runs = runs();
        let sweep = IdempotencySweep::new(Duration::from_secs(60), 4);
        let ttl = Duration::from_secs(10);
        let bad = idempotency_path(&runs, "bad");
        fs::write(&bad, b"broken").unwrap();
        let ready_path = legacy_ready(&runs, "old", 90);
        let marker = idempotency_dir(&runs).join(".expiry-complete");
        fs::remove_file(&marker).unwrap();
        assert!(migrate_idempotency_index(&runs).is_err());
        assert!(!marker.exists());
        assert_eq!(fs::read(&bad).unwrap(), b"broken");
        fs::remove_file(&bad).unwrap();
        assert!(migrate_idempotency_index(&runs).unwrap());
        assert_eq!(
            index_files(&idempotency_dir(&runs).join(".expiry")).len(),
            1
        );
        let bytes = fs::read(&ready_path).unwrap();
        let live_created = now_unix().unwrap();
        for created in [1, live_created] {
            let key = format!("pending-{created}");
            let record = DurablePendingRecord {
                binding: None,
                operation_id: uuid::Uuid::now_v7().to_string(),
                key: key.clone(),
                digest: "digest".into(),
                run_id: Some("reserved".into()),
                owner: "owner".into(),
                created_at_unix: created,
                generation: 1,
            };
            let pending = pending_path(&runs, &key);
            let original = serde_json::to_vec(&record).unwrap();
            fs::write(&pending, &original).unwrap();
            assert!(
                sweep
                    .pass_at(
                        &runs,
                        ttl,
                        || UNIX_EPOCH
                            .duration_since(UNIX_EPOCH + Duration::from_secs(1))
                            .map(|d| d.as_secs()),
                        &CancellationToken::new()
                    )
                    .is_err()
            );
            assert_eq!(fs::read(&pending).unwrap(), original);
            // Check evidence again after actual maintenance, below.
        }
        for bad_bytes in [b"broken".to_vec(), {
            let mut foreign: DurableIdempotencyRecord = serde_json::from_slice(&bytes).unwrap();
            foreign.key = "foreign".into();
            serde_json::to_vec(&foreign).unwrap()
        }] {
            fs::write(&ready_path, &bad_bytes).unwrap();
            assert!(
                sweep
                    .pass_at(&runs, ttl, || Ok(100), &CancellationToken::new())
                    .is_err()
            );
            assert_eq!(fs::read(&ready_path).unwrap(), bad_bytes);
            assert_eq!(
                index_files(&idempotency_dir(&runs).join(".expiry")).len(),
                1
            );
        }
        fs::write(&ready_path, bytes).unwrap();
        assert_eq!(
            sweep
                .pass_at(&runs, ttl, || Ok(100), &CancellationToken::new())
                .unwrap(),
            1
        );
        // Expired pending is still adoptable with the reserved run identity.
        let adopted =
            claim_durable_pending(&runs, "pending-1", "digest", None, ttl, &sweep).unwrap();
        assert!(
            matches!(adopted, ClaimOutcome::Owner { run_id: Some(id), .. } if id == "reserved")
        );
        let live = format!("pending-{live_created}");
        assert!(matches!(
            claim_durable_pending(&runs, &live, "digest", None, ttl, &sweep).unwrap(),
            ClaimOutcome::Peer
        ));
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn peers_serialize_publication_and_expiry() {
        let runs = runs();
        let ttl = Duration::from_secs(100);
        let key = "peer";
        let owner = match claim_durable_pending(
            &runs,
            key,
            "digest",
            Some("run".into()),
            ttl,
            &IdempotencySweep::default(),
        )
        .unwrap()
        {
            ClaimOutcome::Owner {
                owner,
                generation: 1,
                ..
            } => owner,
            _ => panic!("expected owner"),
        };
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let peer_runs = runs.clone();
        let peer_barrier = barrier.clone();
        let peer = std::thread::spawn(move || {
            peer_barrier.wait();
            IdempotencySweep::default()
                .pass_at(&peer_runs, ttl, || Ok(100), &CancellationToken::new())
                .unwrap();
        });
        barrier.wait();
        let committed = store_durable_ready(&runs, key, "digest", "run", &owner, 1, ttl).unwrap();
        peer.join().unwrap();
        let root = idempotency_dir(&runs).join(".expiry");
        assert_eq!(index_files(&root).len(), 1);
        assert_eq!(
            load_durable_ready_result(&runs, key, ttl)
                .unwrap()
                .unwrap()
                .publication_id,
            committed.publication_id
        );
        // Independent peers can expire together without double-removing.
        let now = committed.created_at_unix + 100;
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    IdempotencySweep::default()
                        .pass_at(&runs, ttl, || Ok(now), &CancellationToken::new())
                        .unwrap();
                });
            }
        });
        assert!(index_files(&root).is_empty());
        assert!(!idempotency_path(&runs, key).exists());
        fs::remove_dir_all(runs).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn linked_ready_is_never_followed_by_migration_or_expiry() {
        let runs = runs();
        let path = ready(&runs, "linked", 1, true);
        let target = runs.join("outside");
        let bytes = fs::read(&path).unwrap();
        fs::rename(&path, &target).unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();
        let sweep = IdempotencySweep::default();
        assert!(
            sweep
                .pass_at(
                    &runs,
                    Duration::from_secs(1),
                    || Ok(100),
                    &CancellationToken::new()
                )
                .is_err()
        );
        fs::remove_file(idempotency_dir(&runs).join(".expiry-complete")).unwrap();
        assert!(migrate_idempotency_index(&runs).is_err());
        assert!(!idempotency_dir(&runs).join(".expiry-complete").exists());
        assert_eq!(fs::read(&target).unwrap(), bytes);
        assert!(
            fs::symlink_metadata(&path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            index_files(&idempotency_dir(&runs).join(".expiry")).len(),
            1
        );
        // Repair and retry complete discovery and expiry without lost work.
        fs::remove_file(&path).unwrap();
        fs::rename(target, &path).unwrap();
        assert!(migrate_idempotency_index(&runs).unwrap());
        assert_eq!(
            IdempotencySweep::default()
                .pass_at(
                    &runs,
                    Duration::from_secs(1),
                    || Ok(100),
                    &CancellationToken::new()
                )
                .unwrap(),
            1
        );
        assert!(!path.exists());
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn index_failure_never_publishes_ready_or_removes_pending() {
        let runs = runs();
        let ttl = Duration::from_secs(100);
        let sweep = IdempotencySweep::default();
        let owner =
            match claim_durable_pending(&runs, "key", "digest", Some("run".into()), ttl, &sweep)
                .unwrap()
            {
                ClaimOutcome::Owner { owner, .. } => owner,
                _ => panic!("owner"),
            };
        let pending = fs::read(pending_path(&runs, "key")).unwrap();
        fs::write(idempotency_dir(&runs).join(".expiry"), b"blocked").unwrap();
        assert!(store_durable_ready(&runs, "key", "digest", "run", &owner, 1, ttl).is_err());
        assert!(!idempotency_path(&runs, "key").exists());
        assert_eq!(fs::read(pending_path(&runs, "key")).unwrap(), pending);
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn temp_cleanup_has_its_own_bound_and_preserves_unverified_names_and_age() {
        let runs = runs();
        fs::remove_file(idempotency_dir(&runs).join(".expiry-complete")).unwrap();
        let legacy_name = format!("{}.pending.tmp-{}", "a".repeat(64), uuid::Uuid::now_v7());
        fs::write(idempotency_dir(&runs).join(&legacy_name), b"old").unwrap();
        for i in 0..9 {
            ready(&runs, &format!("old-{i}"), 1, true);
        }
        let sweep = IdempotencySweep::new(Duration::from_secs(60), 1);
        assert!(migrate_idempotency_index(&runs).unwrap());
        // Controlled time relative to filesystem mtime, no real ageing sleep.
        let now = now_unix().unwrap();
        assert_eq!(
            sweep
                .pass_at(
                    &runs,
                    Duration::from_secs(1),
                    || Ok(now),
                    &CancellationToken::new()
                )
                .unwrap(),
            1
        );
        let temps = temp_dir(&runs).unwrap();
        assert!(temps.join(&legacy_name).exists()); // Fresh temp is retained.
        let ignored = temps.join("invalid.tmp-name");
        fs::write(&ignored, b"keep").unwrap();
        #[cfg(unix)]
        let link = {
            let link = temps.join(format!("{}.tmp-{}", "b".repeat(64), uuid::Uuid::now_v7()));
            std::os::unix::fs::symlink(&ignored, &link).unwrap();
            link
        };
        for digit in ["c", "d"] {
            let path = temps.join(format!("{}.tmp-{}", digit.repeat(64), uuid::Uuid::now_v7()));
            fs::write(path, b"stale").unwrap();
        }
        let count = || fs::read_dir(&temps).unwrap().count();
        let before = count();
        sweep
            .pass_at(
                &runs,
                Duration::from_secs(1),
                || Ok(now + 61),
                &CancellationToken::new(),
            )
            .unwrap();
        assert!(
            before - count() <= 1,
            "temp budget is independent and bounded"
        );
        // Cursor may reach EOF before reopening. Each pass inspects at most
        // one temp, independently of the remaining expired Ready backlog.
        for _ in 0..8 {
            sweep
                .pass_at(
                    &runs,
                    Duration::from_secs(1),
                    || Ok(now + 61),
                    &CancellationToken::new(),
                )
                .unwrap();
        }
        assert!(!temps.join(&legacy_name).exists());
        assert_eq!(fs::read(&ignored).unwrap(), b"keep");
        #[cfg(unix)]
        assert!(fs::symlink_metadata(link).is_err());
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn two_corrupt_obligations_cannot_starve_later_healthy_work_with_budget_one() {
        // Cover both leaf-entry and radix-branch cursor persistence. All bad
        // work precedes the healthy timestamp regardless of directory order.
        for stamps in [[70, 70], [70, 71]] {
            let runs = runs();
            let ttl = Duration::from_secs(10);
            let root = idempotency_dir(&runs).join(".expiry");
            let corrupt: Vec<_> = stamps
                .into_iter()
                .enumerate()
                .map(|(i, stamp)| {
                    let dir = format!("{stamp:016x}")
                        .chars()
                        .fold(root.clone(), |p, c| p.join(c.to_string()));
                    fs::create_dir_all(&dir).unwrap();
                    let path = dir.join(if i == 0 { "a" } else { "b" }.repeat(64));
                    fs::write(&path, b"broken").unwrap();
                    path
                })
                .collect();
            let healthy = ready(&runs, "valid-late", 90, true);
            let sweep = IdempotencySweep::new(Duration::from_secs(60), 1);
            let stop = CancellationToken::new();
            assert!(sweep.pass_at(&runs, ttl, || Ok(100), &stop).is_err());
            assert!(healthy.exists(), "both attempts were spent on corruption");
            assert_eq!(sweep.pass_at(&runs, ttl, || Ok(100), &stop).unwrap(), 1);
            assert!(
                !healthy.exists(),
                "the next pass must resume past both failures"
            );
            for path in corrupt {
                assert_eq!(fs::read(&path).unwrap(), b"broken");
            }
            assert_eq!(index_files(&root).len(), 2);
            fs::remove_dir_all(runs).unwrap();
        }
    }

    #[test]
    fn radix_cursor_resumes_after_probe_exhaustion_instead_of_restarting() {
        let runs = runs();
        ready(&runs, "due", 90, true);
        let root = idempotency_dir(&runs).join(".expiry");
        let expected = index_files(&root).pop().unwrap();
        let stop = CancellationToken::new();
        let mut cursor = DueCursor::default();
        // One traversal step cannot reach a sixteen-level timestamp leaf.
        let mut probes = 1;
        assert!(
            due_work(&root, "000000000000005a", &mut probes, &stop, &mut cursor)
                .unwrap()
                .is_none()
        );
        assert_eq!(probes, 0);
        let mut found = None;
        for _ in 0..256 {
            let mut probes = 1;
            found = due_work(&root, "000000000000005a", &mut probes, &stop, &mut cursor).unwrap();
            assert_eq!(probes, 0);
            if found.is_some() {
                break;
            }
        }
        assert_eq!(found, Some(expected));
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn failed_registration_empty_radix_branches_are_eventually_pruned() {
        let runs = runs();
        let stop = CancellationToken::new();
        let root = idempotency_dir(&runs).join(".expiry");
        let temps = temp_dir(&runs).unwrap();
        fs::remove_dir(&temps).unwrap();
        fs::write(&temps, b"publication obstruction").unwrap();
        let record = DurableIdempotencyRecord {
            binding: None,
            key: "unpublished".into(),
            digest: "digest".into(),
            run_id: "run".into(),
            created_at_unix: 90,
            generation: 1,
            publication_id: uuid::Uuid::now_v7().to_string(),
        };
        assert!(register(&runs, &serde_json::to_vec(&record).unwrap()).is_err());
        assert!(index_files(&root).is_empty());
        assert_ne!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_file(temps).unwrap();
        let sweep = IdempotencySweep::new(Duration::from_secs(60), 1);
        // The radix cursor's bounded probes also finish empty branches, even
        // though there was never an obligation for the normal reaper to prune.
        for _ in 0..4 {
            assert_eq!(
                sweep
                    .pass_at(&runs, Duration::from_secs(10), || Ok(100), &stop)
                    .unwrap(),
                0
            );
        }
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir_all(runs).unwrap();
    }

    #[test]
    fn exhausted_cursor_retains_pruning_failure_and_tolerates_peer_removal() {
        let runs = runs();
        let root = idempotency_dir(&runs).join(".expiry");
        let ttl = Duration::from_secs(10);
        let ready = ready(&runs, "retired", 90, true);
        let stop = CancellationToken::new();
        let mut cursor = DueCursor::default();
        let work = due_work(&root, "000000000000005a", &mut 256, &stop, &mut cursor)
            .unwrap()
            .unwrap();
        reap(&runs, &work, 100, ttl).unwrap();
        assert!(!ready.exists());
        assert!(!work.exists());
        cursor.leaf = None; // Close enumeration before simulating a peer on Windows.
        let leaf = work.parent().unwrap();
        // A transient replacement obstructs pruning after the work is gone.
        fs::remove_dir(leaf).unwrap();
        fs::write(leaf, b"obstruction").unwrap();
        assert!(due_work(&root, "000000000000005a", &mut 1, &stop, &mut cursor).is_err());
        assert_eq!(cursor.branches.len(), 17);
        assert_eq!(cursor.branches.last().unwrap().0, leaf);
        fs::remove_file(leaf).unwrap();
        // A peer can remove all those branches before the retained retry.
        fs::remove_dir_all(root.join("0")).unwrap();
        assert!(
            due_work(&root, "000000000000005a", &mut 256, &stop, &mut cursor)
                .unwrap()
                .is_none()
        );
        assert!(cursor.branches.is_empty());
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir_all(runs).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn legacy_generated_symlinks_retire_without_following_targets() {
        let runs = runs();
        let target = runs.join("target");
        let directory = runs.join("directory");
        fs::write(&target, b"untouched").unwrap();
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join("child"), b"also untouched").unwrap();
        for (is_dir, target) in [(false, &target), (true, &directory)] {
            let link = idempotency_dir(&runs).join(format!(
                "{}.tmp-{}",
                "a".repeat(64),
                uuid::Uuid::now_v7()
            ));
            let result = if is_dir {
                std::os::windows::fs::symlink_dir(target, &link)
            } else {
                std::os::windows::fs::symlink_file(target, &link)
            };
            match result {
                Ok(()) => {}
                Err(e) if matches!(e.raw_os_error(), Some(1314 | 50)) => {
                    eprintln!("Windows symlink privilege/filesystem unavailable: {e}");
                    fs::remove_dir_all(runs).unwrap();
                    return;
                }
                Err(e) => panic!("create legacy symlink: {e}"),
            }
            // Ordinary record opens still refuse reparse leaves.
            assert!(open_no_follow(&link, true, false, false, false).is_err());
        }
        fs::remove_file(idempotency_dir(&runs).join(".expiry-complete")).unwrap();
        assert!(migrate_idempotency_index(&runs).unwrap());
        assert_eq!(
            fs::read(idempotency_dir(&runs).join(".expiry-complete")).unwrap(),
            b"2"
        );
        assert_eq!(fs::read(&target).unwrap(), b"untouched");
        assert_eq!(
            fs::read(directory.join("child")).unwrap(),
            b"also untouched"
        );
        assert!(
            !fs::read_dir(idempotency_dir(&runs))
                .unwrap()
                .any(|e| generated_temp(e.unwrap().file_name().to_str().unwrap()))
        );
        fs::remove_dir_all(runs).unwrap();
    }

    #[tokio::test]
    async fn maintenance_lock_contention_is_cancellable_without_mutation() {
        let runs = runs();
        let ttl = Duration::from_secs(1);
        let target = ready(&runs, "blocked", 0, true);
        let sweep = Arc::new(IdempotencySweep::new(Duration::from_secs(60), 4));
        let stop = CancellationToken::new();
        let _held = acquire_idempotency_lock(&runs).unwrap();
        let runs2 = runs.clone();
        let stop2 = stop.clone();
        let sweep2 = Arc::clone(&sweep);
        let handle =
            tokio::task::spawn_blocking(move || sweep2.pass_at(&runs2, ttl, || Ok(100), &stop2));
        tokio::time::sleep(Duration::from_millis(100)).await;
        stop.cancel();
        let outcome = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("join")
            .expect("blocking");
        assert!(outcome.is_err());
        assert_eq!(outcome.unwrap_err().to_string(), "shutdown");
        assert!(target.exists());
        drop(_held);
        fs::remove_dir_all(runs).unwrap();
    }
}
