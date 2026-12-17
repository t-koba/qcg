use crate::{FilePin, OutputLimits, ResourceSnapshot, RunState};
use camino::Utf8PathBuf;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Write};
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;

use super::types::EngineError;

pub(crate) fn default_metadata_dir(workspace: &camino::Utf8Path, run_id: &str) -> Utf8PathBuf {
    workspace
        .parent()
        .unwrap_or_else(|| camino::Utf8Path::new("."))
        .join(".data/runs")
        .join(run_id)
        .join("meta")
}

#[derive(Default)]
pub(crate) struct CheckpointAccounting {
    bytes_by_path: BTreeMap<String, u64>,
    total_bytes: u64,
    // Pending aggregate transactions reserve only growth over the old committed
    // size. Shrinks keep their old bytes charged until persistence commits.
    pending_growth_bytes: u64,
    pending_new_paths: usize,
    path_locks: Arc<PathLockTable>,
}

#[derive(Clone, Copy)]
struct CheckpointReservation {
    previous: Option<u64>,
    growth_bytes: u64,
    new_path: bool,
}

#[derive(Default)]
struct PathLockTable {
    locked: Mutex<BTreeSet<String>>,
    cvar: Condvar,
}

struct SamePathGuard {
    table: Arc<PathLockTable>,
    key: String,
}

impl PathLockTable {
    fn acquire(self: &Arc<Self>, path: &str) -> Result<SamePathGuard, EngineError> {
        let mut locked = self.locked.lock().map_err(|error| {
            EngineError::Failed(format!("checkpoint path-lock table was poisoned: {error}"))
        })?;
        while locked.contains(path) {
            locked = self.cvar.wait(locked).map_err(|error| {
                EngineError::Failed(format!("checkpoint path-lock table was poisoned: {error}"))
            })?;
        }
        locked.insert(path.to_owned());
        drop(locked);
        Ok(SamePathGuard {
            table: Arc::clone(self),
            key: path.to_owned(),
        })
    }

    #[cfg(test)]
    fn try_acquire(self: &Arc<Self>, path: &str) -> Result<Option<SamePathGuard>, EngineError> {
        let mut locked = self.locked.lock().map_err(|error| {
            EngineError::Failed(format!("checkpoint path-lock table was poisoned: {error}"))
        })?;
        if locked.contains(path) {
            return Ok(None);
        }
        locked.insert(path.to_owned());
        drop(locked);
        Ok(Some(SamePathGuard {
            table: Arc::clone(self),
            key: path.to_owned(),
        }))
    }

    #[cfg(test)]
    fn is_empty_for_test(&self) -> bool {
        self.locked
            .lock()
            .map(|locked| locked.is_empty())
            .unwrap_or(false)
    }
}

impl Drop for SamePathGuard {
    fn drop(&mut self) {
        if let Ok(mut locked) = self.table.locked.lock() {
            locked.remove(&self.key);
            drop(locked);
            self.table.cvar.notify_all();
        }
        // If the table is poisoned, leave it poisoned so later acquires fail
        // closed instead of proceeding without a same-path lock.
    }
}

impl CheckpointAccounting {
    fn checked_path_count(
        &self,
        path: &camino::Utf8Path,
        limits: OutputLimits,
    ) -> Result<Option<u64>, EngineError> {
        let previous = self.bytes_by_path.get(path.as_str()).copied();
        let next_count = self
            .bytes_by_path
            .len()
            .checked_add(self.pending_new_paths)
            .and_then(|count| count.checked_add(usize::from(previous.is_none())))
            .ok_or_else(|| EngineError::Failed("output artifact count overflowed".into()))?;
        if let Some(limit) = limits.artifact_count
            && next_count > limit
        {
            return Err(EngineError::Failed(format!(
                "output artifact count exceeds {limit}"
            )));
        }
        Ok(previous)
    }

    /// Returns committed bytes on other paths plus growth reserved by in-flight
    /// pins. The old committed size of `path` is excluded so its replacement
    /// can use its own allowance, but no other path can spend that space until
    /// persistence resolves.
    fn total_without_previous(
        &self,
        previous: Option<u64>,
        total_limit: Option<u64>,
    ) -> Result<u64, EngineError> {
        let committed = self
            .total_bytes
            .checked_sub(previous.unwrap_or(0))
            .ok_or_else(|| EngineError::Failed("output byte accounting underflowed".into()))?;
        let active = committed
            .checked_add(self.pending_growth_bytes)
            .ok_or_else(|| EngineError::Failed("output byte accounting overflowed".into()))?;
        if let Some(limit) = total_limit
            && active > limit
        {
            return Err(total_limit_error(limit));
        }
        Ok(active)
    }

    /// Preflight one projected path and return its remaining aggregate allowance.
    pub(crate) fn remaining_total_bytes(
        &self,
        path: &camino::Utf8Path,
        limits: OutputLimits,
    ) -> Result<Option<u64>, EngineError> {
        let previous = self.checked_path_count(path, limits)?;
        limits
            .total_bytes
            .map(|limit| {
                let used = self.total_without_previous(previous, Some(limit))?;
                limit
                    .checked_sub(used)
                    .ok_or_else(|| total_limit_error(limit))
            })
            .transpose()
    }

    pub(crate) fn record(
        &mut self,
        path: &camino::Utf8Path,
        bytes: u64,
        limits: OutputLimits,
    ) -> Result<Option<u64>, EngineError> {
        if let Some(limit) = limits.file_bytes
            && bytes > limit
        {
            return Err(EngineError::Failed(format!(
                "output file `{path}` exceeds {limit} bytes"
            )));
        }
        let previous = self.checked_path_count(path, limits)?;
        let committed_without_previous = self
            .total_bytes
            .checked_sub(previous.unwrap_or(0))
            .ok_or_else(|| EngineError::Failed("output byte accounting underflowed".into()))?;
        let active_without_previous = committed_without_previous
            .checked_add(self.pending_growth_bytes)
            .ok_or_else(|| EngineError::Failed("output byte accounting overflowed".into()))?;
        let active_total = active_without_previous
            .checked_add(bytes)
            .ok_or_else(|| EngineError::Failed("output byte accounting overflowed".into()))?;
        if let Some(limit) = limits.total_bytes
            && active_total > limit
        {
            return Err(total_limit_error(limit));
        }
        let next_total = committed_without_previous
            .checked_add(bytes)
            .ok_or_else(|| EngineError::Failed("output byte accounting overflowed".into()))?;
        self.total_bytes = next_total;
        self.bytes_by_path.insert(path.as_str().to_owned(), bytes);
        Ok(previous)
    }

    fn reserve(
        &mut self,
        path: &camino::Utf8Path,
        bytes: u64,
        limits: OutputLimits,
    ) -> Result<CheckpointReservation, EngineError> {
        if let Some(limit) = limits.file_bytes
            && bytes > limit
        {
            return Err(EngineError::Failed(format!(
                "output file `{path}` exceeds {limit} bytes"
            )));
        }
        let previous = self.checked_path_count(path, limits)?;
        let other_active = self.total_without_previous(previous, limits.total_bytes)?;
        let committed_total = other_active
            .checked_add(bytes)
            .ok_or_else(|| EngineError::Failed("output byte accounting overflowed".into()))?;
        if let Some(limit) = limits.total_bytes
            && committed_total > limit
        {
            return Err(total_limit_error(limit));
        }
        // A repair shrink may start from an already over-limit accounting
        // state. Keep the old bytes charged through persistence (so other paths
        // cannot spend them), but allow the transaction if its committed result
        // fits. Failed persistence leaves the original over-limit state intact.
        let retained = previous.unwrap_or(0).max(bytes);
        let active_total = other_active
            .checked_add(retained)
            .ok_or_else(|| EngineError::Failed("output byte accounting overflowed".into()))?;
        if let Some(limit) = limits.total_bytes
            && active_total > limit
            && bytes >= previous.unwrap_or(0)
        {
            return Err(total_limit_error(limit));
        }
        let growth_bytes = bytes.saturating_sub(previous.unwrap_or(0));
        let pending_growth_bytes = self
            .pending_growth_bytes
            .checked_add(growth_bytes)
            .ok_or_else(|| EngineError::Failed("output byte accounting overflowed".into()))?;
        let pending_new_paths = self
            .pending_new_paths
            .checked_add(usize::from(previous.is_none()))
            .ok_or_else(|| EngineError::Failed("output artifact count overflowed".into()))?;
        self.pending_growth_bytes = pending_growth_bytes;
        self.pending_new_paths = pending_new_paths;
        Ok(CheckpointReservation {
            previous,
            growth_bytes,
            new_path: previous.is_none(),
        })
    }

    fn settle_reservation(
        &mut self,
        path: &camino::Utf8Path,
        reservation: CheckpointReservation,
        committed_bytes: Option<u64>,
    ) -> Result<(), EngineError> {
        if self.bytes_by_path.get(path.as_str()).copied() != reservation.previous {
            return Err(EngineError::Failed(format!(
                "checkpoint accounting for `{path}` changed while persistence was pending"
            )));
        }
        let pending_growth_bytes = self
            .pending_growth_bytes
            .checked_sub(reservation.growth_bytes)
            .ok_or_else(|| EngineError::Failed("checkpoint reservation byte underflowed".into()))?;
        let pending_new_paths = if reservation.new_path {
            self.pending_new_paths.checked_sub(1).ok_or_else(|| {
                EngineError::Failed("checkpoint reservation count underflowed".into())
            })?
        } else {
            self.pending_new_paths
        };
        let next_total = match committed_bytes {
            Some(bytes) => Some(
                self.total_bytes
                    .checked_sub(reservation.previous.unwrap_or(0))
                    .and_then(|total| total.checked_add(bytes))
                    .ok_or_else(|| {
                        EngineError::Failed("output byte accounting overflowed".into())
                    })?,
            ),
            None => None,
        };
        self.pending_growth_bytes = pending_growth_bytes;
        self.pending_new_paths = pending_new_paths;
        if let (Some(bytes), Some(total)) = (committed_bytes, next_total) {
            self.total_bytes = total;
            self.bytes_by_path.insert(path.as_str().to_owned(), bytes);
        }
        Ok(())
    }

    fn rollback(&mut self, path: &camino::Utf8Path, bytes: u64, previous: Option<u64>) {
        let key = path.as_str();
        self.total_bytes = self
            .total_bytes
            .saturating_sub(bytes)
            .saturating_add(previous.unwrap_or(0));
        match previous {
            Some(previous) => {
                self.bytes_by_path.insert(key.to_owned(), previous);
            }
            None => {
                self.bytes_by_path.remove(key);
            }
        }
    }
}

fn total_limit_error(limit: u64) -> EngineError {
    EngineError::Failed(format!("output bytes exceed {limit}"))
}

fn hash_and_persist(
    accounting: &Mutex<CheckpointAccounting>,
    path: &camino::Utf8Path,
    limits: OutputLimits,
    hash: impl FnOnce(Option<u64>) -> io::Result<Option<FileDigest>>,
    persist: impl FnOnce(&FileDigest) -> Result<(), EngineError>,
) -> Result<FileDigest, EngineError> {
    let lock_accounting = || {
        accounting.lock().map_err(|error| {
            EngineError::Failed(format!("checkpoint accounting mutex was poisoned: {error}"))
        })
    };
    // Serialize only operations on this path. The accounting mutex is held
    // through aggregate-bounded hashing and reservation, then released for blob
    // persistence so distinct paths still progress concurrently.
    let table = {
        let guard = lock_accounting()?;
        guard.path_locks.clone()
    };
    let _same_path = table.acquire(path.as_str())?;
    enum AccountingUpdate {
        Immediate { previous: Option<u64> },
        Reserved(CheckpointReservation),
    }
    let (digest, update) = if let Some(limit) = limits.total_bytes {
        // Keep committed bytes charged while persistence is pending. In
        // particular, a shrinking replacement must not lend its old space to
        // another path until the replacement is durable.
        let mut guard = lock_accounting()?;
        let previous = guard.checked_path_count(path, limits)?;
        let remaining = limit - guard.total_without_previous(previous, Some(limit))?;
        let aggregate_bound = limits
            .file_bytes
            .is_none_or(|file_limit| remaining < file_limit)
            .then_some(remaining);
        let hash_limit = aggregate_bound.or(limits.file_bytes);
        let digest = hash(hash_limit)?.ok_or_else(|| match aggregate_bound {
            Some(_) => total_limit_error(limit),
            None => file_limit_error(limits.file_bytes).into(),
        })?;
        let reservation = guard.reserve(path, digest.bytes, limits)?;
        (digest, AccountingUpdate::Reserved(reservation))
    } else {
        // Without an aggregate cap, hash outside the global mutex so unrelated
        // paths can be processed in parallel.
        let digest = hash(limits.file_bytes)?.ok_or_else(|| file_limit_error(limits.file_bytes))?;
        let previous = {
            let mut guard = lock_accounting()?;
            guard.record(path, digest.bytes, limits)?
        };
        (digest, AccountingUpdate::Immediate { previous })
    };
    if let Err(error) = persist(&digest) {
        match update {
            AccountingUpdate::Immediate { previous } => {
                let mut guard = accounting.lock().map_err(|rollback_error| {
                    EngineError::Failed(format!(
                        "checkpoint accounting mutex was poisoned while rolling back `{path}`: {rollback_error}; \
                         original persist error: {error}"
                    ))
                })?;
                guard.rollback(path, digest.bytes, previous);
            }
            AccountingUpdate::Reserved(reservation) => {
                let mut guard = accounting.lock().map_err(|rollback_error| {
                    EngineError::Failed(format!(
                        "checkpoint accounting mutex was poisoned while releasing `{path}`: {rollback_error}; \
                         original persist error: {error}"
                    ))
                })?;
                guard.settle_reservation(path, reservation, None).map_err(|rollback_error| {
                    EngineError::Failed(format!(
                        "checkpoint accounting reservation for `{path}` could not be released: {rollback_error}; \
                         original persist error: {error}"
                    ))
                })?;
            }
        }
        return Err(error);
    }
    if let AccountingUpdate::Reserved(reservation) = update {
        let mut guard = lock_accounting()?;
        guard.settle_reservation(path, reservation, Some(digest.bytes))?;
    }
    Ok(digest)
}

pub(crate) fn pin_files(
    workspace: &camino::Utf8Path,
    metadata: &camino::Utf8Path,
    files: &[Utf8PathBuf],
    limits: OutputLimits,
    accounting: &Arc<Mutex<CheckpointAccounting>>,
) -> Result<Vec<FilePin>, EngineError> {
    let canonical_workspace = dunce::canonicalize(workspace)?;
    let canonical_workspace = Utf8PathBuf::from_path_buf(canonical_workspace).map_err(|path| {
        EngineError::Failed(format!(
            "workspace path is not valid UTF-8: {}",
            path.display()
        ))
    })?;
    let relative_paths = files
        .iter()
        .map(|path| {
            if is_symlink_no_follow(path)? {
                return Err(EngineError::Failed(format!(
                    "step output `{path}` is a symbolic link"
                )));
            }
            let canonical_path = dunce::canonicalize(path).map_err(|error| {
                EngineError::Failed(format!(
                    "step output `{path}` is not in the workspace: {error}"
                ))
            })?;
            let canonical_path = Utf8PathBuf::from_path_buf(canonical_path).map_err(|path| {
                EngineError::Failed(format!(
                    "step output path is not valid UTF-8: {}",
                    path.display()
                ))
            })?;
            let relative = if canonical_path.is_absolute() {
                canonical_path
                    .strip_prefix(&canonical_workspace)
                    .map_err(|_| {
                        EngineError::Failed(format!(
                            "step output `{path}` is outside workspace `{workspace}`"
                        ))
                    })?
            } else {
                canonical_path.as_path()
            };
            if relative
                .components()
                .any(|component| matches!(component, camino::Utf8Component::ParentDir))
            {
                return Err(EngineError::Failed(format!(
                    "step output `{relative}` escapes the workspace"
                )));
            }
            // Journaled pins use portable slash separators on every platform.
            Ok(Utf8PathBuf::from(policy::portable_relative_path(relative)))
        })
        .collect::<Result<Vec<_>, EngineError>>()?;
    policy::path::validate_path_tree_set(relative_paths.iter().map(|p| (p.as_str(), false)))?;
    relative_paths
        .iter()
        .map(|relative| {
            let source = workspace.join(relative);
            let digest = hash_and_persist(
                accounting,
                relative,
                limits,
                |limit| hash_file_bounded(&source, limit),
                |digest| persist_checkpoint_blob(metadata, &source, digest),
            )?;
            Ok(FilePin {
                path: relative.to_path_buf(),
                sha256: digest.sha256,
            })
        })
        .collect()
}

/// Pins the files one attempt produced. Every site that journals an
/// attempt's files - the success path and the suspension paths alike -
/// goes through this one owner, so a pin means the same thing wherever
/// it is recorded (E06).
pub(crate) fn pin_attempt_files(
    context: &super::types::RunContext,
    files: &[Utf8PathBuf],
) -> Result<Vec<FilePin>, EngineError> {
    pin_files(
        &context.workspace,
        &context.metadata,
        files,
        context.read_bounds.output,
        &context.checkpoint_accounting,
    )
}

pub(crate) fn existing_regular_files(
    files: Vec<Utf8PathBuf>,
) -> Result<Vec<Utf8PathBuf>, EngineError> {
    let mut existing = Vec::with_capacity(files.len());
    let mut seen = BTreeSet::new();
    for path in files.into_iter().filter(|path| seen.insert(path.clone())) {
        match std::fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_file() => existing.push(path),
            Ok(_) => {
                return Err(EngineError::Failed(format!(
                    "step output `{path}` is not a regular file"
                )));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(existing)
}

fn persist_checkpoint_blob(
    metadata: &camino::Utf8Path,
    source: &camino::Utf8Path,
    expected: &FileDigest,
) -> Result<(), EngineError> {
    let blobs = metadata.join("checkpoint-blobs");
    std::fs::create_dir_all(&blobs)?;
    let sha256 = &expected.sha256;
    let destination = blobs.join(sha256);
    // Inspect the leaf itself: a symlink is planted damage, never a valid blob.
    // The open below also refuses terminal symlinks (E06).
    match std::fs::symlink_metadata(&destination) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(EngineError::Failed(format!(
                "checkpoint blob `{sha256}` collides with a symbolic link"
            )));
        }
        Ok(_) => {
            verify_blob_content(
                files::open_read_nofollow(&destination)?,
                io::sink(),
                expected,
                &destination,
            )?;
            return Ok(());
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    // Verify the staged bytes before publish. Concurrent writers of the same
    // digest can replace one another only with verified content.
    files::write_file_atomic(&destination, |file| {
        verify_blob_content(files::open_read_nofollow(source)?, file, expected, source)
    })?;
    Ok(())
}

fn verify_blob_content(
    input: impl Read,
    output: impl Write,
    expected: &FileDigest,
    path: &camino::Utf8Path,
) -> io::Result<()> {
    if hash_and_copy(input, output, Some(expected.bytes))?.as_ref() != Some(expected) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "checkpoint content `{path}` does not match admitted size ({} bytes) and digest ({})",
                expected.bytes, expected.sha256
            ),
        ));
    }
    Ok(())
}

#[derive(PartialEq, Eq)]
pub(crate) struct FileDigest {
    pub(crate) sha256: String,
    pub(crate) bytes: u64,
}

/// Reports whether `path` is a symlink without following it. A missing path
/// is not a symlink; any other inspection failure propagates so callers fail
/// closed instead of treating an unreadable path as safe (E06).
pub(crate) fn is_symlink_no_follow(path: &camino::Utf8Path) -> Result<bool, std::io::Error> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => Ok(metadata.file_type().is_symlink()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn file_limit_error(limit: Option<u64>) -> io::Error {
    match limit {
        Some(limit) => io::Error::other(format!("output file exceeds {limit} bytes")),
        None => io::Error::other("output byte count overflowed"),
    }
}

pub(crate) fn hash_file_bounded(
    path: &camino::Utf8Path,
    limit: Option<u64>,
) -> io::Result<Option<FileDigest>> {
    hash_reader(files::open_read_nofollow(path)?, limit)
}

fn hash_reader(reader: impl Read, limit: Option<u64>) -> io::Result<Option<FileDigest>> {
    hash_and_copy(reader, io::sink(), limit)
}

/// Returns `None` if the reader has more bytes than the limit or count can represent.
fn hash_and_copy(
    mut reader: impl Read,
    mut writer: impl Write,
    limit: Option<u64>,
) -> io::Result<Option<FileDigest>> {
    let mut digest = Sha256::new();
    let max = limit.unwrap_or(u64::MAX);
    let mut remaining = max;
    let mut buffer = [0; 8192];
    loop {
        // At the bound, probe for EOF without computing `max + 1`.
        let chunk = remaining.clamp(1, buffer.len() as u64) as usize;
        let bytes = match reader.read(&mut buffer[..chunk]) {
            Ok(0) => break,
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        if remaining == 0 {
            return Ok(None);
        }
        remaining -= bytes as u64;
        writer.write_all(&buffer[..bytes])?;
        digest.update(&buffer[..bytes]);
    }
    Ok(Some(FileDigest {
        sha256: hex::encode(digest.finalize()),
        bytes: max - remaining,
    }))
}

pub(crate) fn verify_resource_pins(
    state: &RunState,
    snapshots: &[ResourceSnapshot],
) -> Result<(), EngineError> {
    if state.run_id.is_none() {
        return Ok(());
    }
    let current = snapshots
        .iter()
        .map(|snapshot| (snapshot.name.clone(), snapshot.sha256.clone()))
        .collect::<BTreeMap<_, _>>();
    for (name, expected) in &state.resource_pins {
        let actual = current.get(name).ok_or_else(|| {
            EngineError::Failed(format!(
                "pinned resource `{name}` is unavailable while resuming"
            ))
        })?;
        if actual != expected {
            return Err(EngineError::Failed(format!(
                "resource `{name}` changed while resuming: expected {expected}, got {actual}"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use contract::RuntimeLimits;

    struct CountingReader<R> {
        input: R,
        consumed: usize,
    }

    impl<R: Read> Read for CountingReader<R> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let bytes = self.input.read(buffer)?;
            self.consumed += bytes;
            Ok(bytes)
        }
    }

    #[test]
    fn checkpoint_hash_reads_only_the_path_allowance_and_probe() {
        let limits = OutputLimits::from_runtime(&RuntimeLimits {
            output_file_limit_bytes: Some(9),
            output_total_limit_bytes: Some(10),
            output_artifact_limit: Some(3),
            ..RuntimeLimits::default()
        })
        .unwrap();
        let replace = camino::Utf8Path::new("replace.txt");
        let new = camino::Utf8Path::new("new.txt");
        let accounting = Mutex::new(CheckpointAccounting::default());
        {
            let mut guard = accounting.lock().unwrap();
            guard.record(replace, 4, limits).unwrap();
            guard
                .record(camino::Utf8Path::new("other.txt"), 3, limits)
                .unwrap();
        }
        let path_locks = accounting.lock().unwrap().path_locks.clone();

        for (path, file_limit, expected_read, error) in [
            (new, 9, 4, "output bytes exceed 10"),
            (replace, 9, 8, "output bytes exceed 10"),
            (replace, 5, 6, "output file exceeds 5 bytes"),
        ] {
            let mut limits = limits;
            limits.file_bytes = Some(file_limit);
            let mut reader = CountingReader {
                input: &[b'x'; 32][..],
                consumed: 0,
            };
            let result = hash_and_persist(
                &accounting,
                path,
                limits,
                |limit| {
                    // Aggregate bounds stay locked through hashing; path locks
                    // remain independent of the accounting mutex.
                    assert!(matches!(
                        accounting.try_lock(),
                        Err(std::sync::TryLockError::WouldBlock)
                    ));
                    assert!(path_locks.locked.lock().unwrap().contains(path.as_str()));
                    hash_reader(&mut reader, limit)
                },
                |_| panic!("over-budget content must not be persisted"),
            );
            assert!(result.err().unwrap().to_string().contains(error));
            assert_eq!(reader.consumed, expected_read);
            let guard = accounting.lock().unwrap();
            assert_eq!(guard.total_bytes, 7);
            assert_eq!(
                guard.bytes_by_path,
                BTreeMap::from([("other.txt".into(), 3), ("replace.txt".into(), 4)])
            );
        }

        let input = b"new pin";
        let mut reader = CountingReader {
            input: &input[..],
            consumed: 0,
        };
        let digest = hash_and_persist(
            &accounting,
            replace,
            limits,
            |limit| hash_reader(&mut reader, limit),
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(reader.consumed, 7);
        assert_eq!(digest.bytes, 7);
        assert_eq!(digest.sha256, hex::encode(Sha256::digest(input)));

        let mut reader = CountingReader {
            input: &input[..],
            consumed: 0,
        };
        let result = hash_and_persist(
            &accounting,
            new,
            limits,
            |limit| hash_reader(&mut reader, limit),
            |_| panic!("over-budget content must not be persisted"),
        );
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("output bytes exceed 10")
        );
        assert_eq!(
            reader.consumed, 1,
            "a full budget allows only the EOF probe"
        );
        let guard = accounting.lock().unwrap();
        assert_eq!(guard.total_bytes, 10);
        assert_eq!(
            guard.bytes_by_path,
            BTreeMap::from([("other.txt".into(), 3), ("replace.txt".into(), 7)])
        );
    }

    #[test]
    fn checkpoint_hash_refuses_invalid_accounting_before_reading() {
        let limits = OutputLimits::from_runtime(&RuntimeLimits {
            output_total_limit_bytes: Some(10),
            ..RuntimeLimits::default()
        })
        .unwrap();
        for (total_bytes, error) in [
            (3, "accounting underflowed"),
            (15, "output bytes exceed 10"),
        ] {
            let mut bytes_by_path = BTreeMap::from([("replace.txt".into(), 4)]);
            if total_bytes > 4 {
                bytes_by_path.insert("other.txt".into(), total_bytes - 4);
            }
            let accounting = Mutex::new(CheckpointAccounting {
                bytes_by_path,
                total_bytes,
                ..Default::default()
            });
            let result = hash_and_persist(
                &accounting,
                camino::Utf8Path::new("replace.txt"),
                limits,
                |_| panic!("invalid accounting must fail before hashing"),
                |_| panic!("invalid accounting must fail before persistence"),
            );
            assert!(result.err().unwrap().to_string().contains(error));
            assert_eq!(accounting.lock().unwrap().total_bytes, total_bytes);
        }
    }

    #[test]
    fn checkpoint_hash_replacement_uses_space_freed_by_the_same_path() {
        let limits = OutputLimits::from_runtime(&RuntimeLimits {
            output_total_limit_bytes: Some(10),
            ..RuntimeLimits::default()
        })
        .unwrap();
        let accounting = Mutex::new(CheckpointAccounting {
            bytes_by_path: BTreeMap::from([("replace.txt".into(), 4), ("other.txt".into(), 7)]),
            total_bytes: 11,
            ..Default::default()
        });
        let path = camino::Utf8Path::new("replace.txt");
        let input = b"new";
        let mut reader = CountingReader {
            input: &input[..],
            consumed: 0,
        };
        let digest = hash_and_persist(
            &accounting,
            path,
            limits,
            |limit| hash_reader(&mut reader, limit),
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(reader.consumed, input.len());
        assert_eq!(digest.bytes, input.len() as u64);
        let guard = accounting.lock().unwrap();
        assert_eq!(guard.total_bytes, 10);
        assert_eq!(guard.bytes_by_path["replace.txt"], 3);
        assert_eq!(guard.bytes_by_path["other.txt"], 7);
    }

    #[test]
    fn checkpoint_hash_without_aggregate_cap_does_not_hold_accounting_lock() {
        let limits = OutputLimits::from_runtime(&RuntimeLimits::default()).unwrap();
        let accounting = Mutex::new(CheckpointAccounting::default());
        let digest = hash_and_persist(
            &accounting,
            camino::Utf8Path::new("new.txt"),
            limits,
            |limit| {
                assert!(accounting.try_lock().is_ok());
                assert_eq!(limit, None);
                hash_reader(&b"unbounded"[..], limit)
            },
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(accounting.lock().unwrap().total_bytes, digest.bytes);
    }

    #[test]
    fn checkpoint_same_path_replacement_keeps_the_last_successful_accounting() {
        let path = camino::Utf8Path::new("replace.txt");
        for total_limit in [None, Some(10)] {
            let limits = OutputLimits::from_runtime(&RuntimeLimits {
                output_total_limit_bytes: total_limit,
                ..RuntimeLimits::default()
            })
            .unwrap();
            for outcomes in [[false, true], [true, false]] {
                let accounting = Mutex::new(CheckpointAccounting {
                    bytes_by_path: BTreeMap::from([
                        ("replace.txt".into(), 2),
                        ("other.txt".into(), 3),
                    ]),
                    total_bytes: 5,
                    ..Default::default()
                });
                let mut expected_bytes = 2;
                for (succeeds, input) in outcomes.into_iter().zip([&b"first"[..], &b"next"[..]]) {
                    let result = hash_and_persist(
                        &accounting,
                        path,
                        limits,
                        |limit| hash_reader(input, limit),
                        |_| {
                            // Same-path serialization is per-path: the global
                            // accounting mutex is released during persist so
                            // distinct paths persist concurrently, while the
                            // per-path lock stays held.
                            assert!(accounting.try_lock().is_ok());
                            assert!(
                                accounting
                                    .lock()
                                    .unwrap()
                                    .path_locks
                                    .locked
                                    .lock()
                                    .unwrap()
                                    .contains(path.as_str())
                            );
                            if succeeds {
                                Ok(())
                            } else {
                                Err(io::Error::other("persist failed").into())
                            }
                        },
                    );
                    if succeeds {
                        expected_bytes = input.len() as u64;
                        assert_eq!(result.unwrap().bytes, expected_bytes);
                    } else {
                        assert!(
                            matches!(result, Err(EngineError::Io(err)) if err.to_string() == "persist failed")
                        );
                    }
                    let guard = accounting.lock().unwrap();
                    assert_eq!(guard.total_bytes, expected_bytes + 3);
                    assert_eq!(guard.bytes_by_path["replace.txt"], expected_bytes);
                    assert_eq!(guard.bytes_by_path["other.txt"], 3);
                    assert!(
                        guard.path_locks.is_empty_for_test(),
                        "path-lock table must be cleaned after success and error"
                    );
                }
            }
        }
    }

    #[test]
    fn checkpoint_shrink_releases_aggregate_capacity_only_after_persist_commits() {
        let limits = OutputLimits::from_runtime(&RuntimeLimits {
            output_total_limit_bytes: Some(100),
            ..RuntimeLimits::default()
        })
        .unwrap();
        let shrink = [b'a'; 20];
        let candidate = [b'b'; 70];

        for shrink_persist_succeeds in [false, true] {
            let accounting = Mutex::new(CheckpointAccounting {
                bytes_by_path: BTreeMap::from([("a.txt".into(), 80)]),
                total_bytes: 80,
                ..Default::default()
            });
            let mut during_persist = CountingReader {
                input: &candidate[..],
                consumed: 0,
            };
            let shrink_result = hash_and_persist(
                &accounting,
                camino::Utf8Path::new("a.txt"),
                limits,
                |limit| hash_reader(&shrink[..], limit),
                |_| {
                    let other_path = hash_and_persist(
                        &accounting,
                        camino::Utf8Path::new("b.txt"),
                        limits,
                        |limit| hash_reader(&mut during_persist, limit),
                        |_| Ok(()),
                    );
                    assert!(
                        other_path.as_ref().is_err_and(|error| error
                            .to_string()
                            .contains("output bytes exceed 100")),
                        "another path must not spend bytes temporarily freed by an uncommitted shrink"
                    );
                    assert_eq!(
                        during_persist.consumed, 21,
                        "read only the remaining allowance plus probe"
                    );
                    let guard = accounting.lock().unwrap();
                    assert_eq!(guard.total_bytes, 80);
                    assert_eq!(guard.bytes_by_path["a.txt"], 80);
                    assert!(!guard.bytes_by_path.contains_key("b.txt"));
                    drop(guard);

                    if shrink_persist_succeeds {
                        Ok(())
                    } else {
                        Err(io::Error::other("persist failed").into())
                    }
                },
            );

            let guard = accounting.lock().unwrap();
            if shrink_persist_succeeds {
                assert_eq!(shrink_result.unwrap().bytes, 20);
                assert_eq!(guard.total_bytes, 20);
                assert_eq!(guard.bytes_by_path["a.txt"], 20);
                drop(guard);

                let mut after_commit = CountingReader {
                    input: &candidate[..],
                    consumed: 0,
                };
                let digest = hash_and_persist(
                    &accounting,
                    camino::Utf8Path::new("b.txt"),
                    limits,
                    |limit| hash_reader(&mut after_commit, limit),
                    |_| Ok(()),
                )
                .unwrap();
                assert_eq!(digest.bytes, 70);
                assert_eq!(after_commit.consumed, 70);
                let guard = accounting.lock().unwrap();
                assert_eq!(guard.total_bytes, 90);
                assert_eq!(guard.bytes_by_path["a.txt"], 20);
                assert_eq!(guard.bytes_by_path["b.txt"], 70);
            } else {
                assert!(
                    matches!(shrink_result, Err(EngineError::Io(error)) if error.to_string() == "persist failed")
                );
                assert_eq!(guard.total_bytes, 80);
                assert_eq!(guard.bytes_by_path["a.txt"], 80);
                assert!(!guard.bytes_by_path.contains_key("b.txt"));
                drop(guard);

                let mut after_failure = CountingReader {
                    input: &candidate[..],
                    consumed: 0,
                };
                let result = hash_and_persist(
                    &accounting,
                    camino::Utf8Path::new("b.txt"),
                    limits,
                    |limit| hash_reader(&mut after_failure, limit),
                    |_| panic!("over-budget distinct path must not be persisted"),
                );
                assert!(
                    result
                        .err()
                        .unwrap()
                        .to_string()
                        .contains("output bytes exceed 100")
                );
                assert_eq!(after_failure.consumed, 21);
                assert_eq!(accounting.lock().unwrap().total_bytes, 80);
            }
        }
    }

    #[test]
    fn checkpoint_growth_reservation_blocks_other_paths_until_failure_resolves() {
        let limits = OutputLimits::from_runtime(&RuntimeLimits {
            output_total_limit_bytes: Some(100),
            ..RuntimeLimits::default()
        })
        .unwrap();
        let growth = [b'a'; 95];
        let candidate = [b'b'; 10];
        let accounting = Mutex::new(CheckpointAccounting {
            bytes_by_path: BTreeMap::from([("a.txt".into(), 80)]),
            total_bytes: 80,
            ..Default::default()
        });
        let mut during_persist = CountingReader {
            input: &candidate[..],
            consumed: 0,
        };
        let result = hash_and_persist(
            &accounting,
            camino::Utf8Path::new("a.txt"),
            limits,
            |limit| hash_reader(&growth[..], limit),
            |_| {
                let other_path = hash_and_persist(
                    &accounting,
                    camino::Utf8Path::new("b.txt"),
                    limits,
                    |limit| hash_reader(&mut during_persist, limit),
                    |_| panic!("growth reservation must leave no room for this pin"),
                );
                assert!(
                    other_path
                        .err()
                        .unwrap()
                        .to_string()
                        .contains("output bytes exceed 100")
                );
                assert_eq!(during_persist.consumed, 6);
                let guard = accounting.lock().unwrap();
                assert_eq!(guard.total_bytes, 80);
                assert_eq!(guard.bytes_by_path["a.txt"], 80);
                Err(io::Error::other("persist failed").into())
            },
        );
        assert!(
            matches!(result, Err(EngineError::Io(error)) if error.to_string() == "persist failed")
        );
        assert_eq!(accounting.lock().unwrap().total_bytes, 80);

        let mut after_failure = CountingReader {
            input: &candidate[..],
            consumed: 0,
        };
        hash_and_persist(
            &accounting,
            camino::Utf8Path::new("b.txt"),
            limits,
            |limit| hash_reader(&mut after_failure, limit),
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(after_failure.consumed, 10);
        let guard = accounting.lock().unwrap();
        assert_eq!(guard.total_bytes, 90);
        assert_eq!(guard.bytes_by_path["a.txt"], 80);
        assert_eq!(guard.bytes_by_path["b.txt"], 10);
    }

    #[test]
    fn checkpoint_pending_new_path_holds_artifact_count_until_persist_resolves() {
        let limits = OutputLimits::from_runtime(&RuntimeLimits {
            output_total_limit_bytes: Some(100),
            output_artifact_limit: Some(1),
            ..RuntimeLimits::default()
        })
        .unwrap();
        let first = [b'a'; 10];
        let second = [b'b'; 1];
        let accounting = Mutex::new(CheckpointAccounting::default());
        let mut during_persist = CountingReader {
            input: &second[..],
            consumed: 0,
        };
        let result = hash_and_persist(
            &accounting,
            camino::Utf8Path::new("a.txt"),
            limits,
            |limit| hash_reader(&first[..], limit),
            |_| {
                let other_path = hash_and_persist(
                    &accounting,
                    camino::Utf8Path::new("b.txt"),
                    limits,
                    |limit| hash_reader(&mut during_persist, limit),
                    |_| panic!("over-count path must not be persisted"),
                );
                assert!(
                    other_path
                        .err()
                        .unwrap()
                        .to_string()
                        .contains("output artifact count exceeds 1")
                );
                assert_eq!(during_persist.consumed, 0);
                let guard = accounting.lock().unwrap();
                assert_eq!(guard.total_bytes, 0);
                assert!(guard.bytes_by_path.is_empty());
                Err(io::Error::other("persist failed").into())
            },
        );
        assert!(
            matches!(result, Err(EngineError::Io(error)) if error.to_string() == "persist failed")
        );

        let digest = hash_and_persist(
            &accounting,
            camino::Utf8Path::new("b.txt"),
            limits,
            |limit| hash_reader(&second[..], limit),
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(digest.bytes, 1);
        let guard = accounting.lock().unwrap();
        assert_eq!(guard.total_bytes, 1);
        assert_eq!(guard.bytes_by_path.len(), 1);
        assert_eq!(guard.bytes_by_path["b.txt"], 1);
    }

    #[test]
    fn checkpoint_same_path_concurrent_failure_then_success_serializes() {
        use std::sync::mpsc;
        let path = camino::Utf8Path::new("replace.txt");
        let limits = OutputLimits::from_runtime(&RuntimeLimits {
            output_total_limit_bytes: Some(10),
            ..RuntimeLimits::default()
        })
        .unwrap();
        let accounting = Mutex::new(CheckpointAccounting {
            bytes_by_path: BTreeMap::from([("replace.txt".into(), 2), ("other.txt".into(), 3)]),
            total_bytes: 5,
            ..Default::default()
        });
        let (a_entered_tx, a_entered_rx) = mpsc::channel::<()>();
        let path_locks = accounting.lock().unwrap().path_locks.clone();
        let (b_checked_tx, b_checked_rx) = mpsc::channel::<bool>();
        let log = Arc::new(Mutex::new(Vec::<String>::new()));
        let log_a = Arc::clone(&log);
        let log_b = Arc::clone(&log);
        let acc = &accounting;
        std::thread::scope(|scope| {
            let handle_a = scope.spawn(move || {
                hash_and_persist(
                    acc,
                    path,
                    limits,
                    |limit| {
                        a_entered_tx.send(()).unwrap();
                        hash_reader(&b"first"[..], limit)
                    },
                    |_| {
                        log_a.lock().unwrap().push("a_persist_enter".into());
                        // Ensure B has started and is blocked on the same-path
                        // lock before failing, so B's work must follow A's.
                        assert!(b_checked_rx.recv().unwrap());
                        log_a.lock().unwrap().push("a_persist_fail".into());
                        Err::<(), EngineError>(io::Error::other("persist failed").into())
                    },
                )
            });
            // Force A to acquire the per-path lock first.
            a_entered_rx.recv().unwrap();
            let table_b = Arc::clone(&path_locks);
            let handle_b = scope.spawn(move || {
                let blocked = table_b.try_acquire(path.as_str()).unwrap().is_none();
                b_checked_tx.send(blocked).unwrap();
                assert!(
                    blocked,
                    "same-path pin must wait for the in-progress persist"
                );
                hash_and_persist(
                    acc,
                    path,
                    limits,
                    |limit| {
                        log_b.lock().unwrap().push("b_hash".into());
                        hash_reader(&b"next"[..], limit)
                    },
                    |_| {
                        log_b.lock().unwrap().push("b_persist".into());
                        Ok(())
                    },
                )
            });
            let result_a = handle_a.join().unwrap();
            assert!(
                matches!(result_a, Err(EngineError::Io(error)) if error.to_string() == "persist failed")
            );
            let digest_b = handle_b.join().unwrap().unwrap();
            assert_eq!(digest_b.bytes, 4);
        });
        // B's hashing must have run after A's persist failed (serialization),
        // never interleaved with it.
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "a_persist_enter".to_string(),
                "a_persist_fail".to_string(),
                "b_hash".to_string(),
                "b_persist".to_string()
            ]
        );
        let guard = accounting.lock().unwrap();
        assert_eq!(guard.bytes_by_path["replace.txt"], 4);
        assert_eq!(guard.total_bytes, 7);
        assert!(
            guard.path_locks.is_empty_for_test(),
            "path-lock table must be cleaned after concurrent same-path error"
        );
    }

    #[test]
    fn checkpoint_same_path_concurrent_success_then_failure_keeps_first() {
        use std::sync::mpsc;
        let path = camino::Utf8Path::new("replace.txt");
        let limits = OutputLimits::from_runtime(&RuntimeLimits {
            output_total_limit_bytes: Some(10),
            ..RuntimeLimits::default()
        })
        .unwrap();
        let accounting = Mutex::new(CheckpointAccounting {
            bytes_by_path: BTreeMap::from([("replace.txt".into(), 2), ("other.txt".into(), 3)]),
            total_bytes: 5,
            ..Default::default()
        });
        let (a_entered_tx, a_entered_rx) = mpsc::channel::<()>();
        let path_locks = accounting.lock().unwrap().path_locks.clone();
        let (b_checked_tx, b_checked_rx) = mpsc::channel::<bool>();
        let log = Arc::new(Mutex::new(Vec::<String>::new()));
        let log_a = Arc::clone(&log);
        let log_b = Arc::clone(&log);
        let acc = &accounting;
        std::thread::scope(|scope| {
            let handle_a = scope.spawn(move || {
                hash_and_persist(
                    acc,
                    path,
                    limits,
                    |limit| {
                        a_entered_tx.send(()).unwrap();
                        hash_reader(&b"first"[..], limit)
                    },
                    |_| {
                        log_a.lock().unwrap().push("a_persist_enter".into());
                        // Ensure B has started and is blocked on the same-path
                        // lock before succeeding, so B's failure must follow.
                        assert!(b_checked_rx.recv().unwrap());
                        log_a.lock().unwrap().push("a_persist_ok".into());
                        Ok(())
                    },
                )
            });
            // Force A to acquire the per-path lock first.
            a_entered_rx.recv().unwrap();
            let table_b = Arc::clone(&path_locks);
            let handle_b = scope.spawn(move || {
                let blocked = table_b.try_acquire(path.as_str()).unwrap().is_none();
                b_checked_tx.send(blocked).unwrap();
                assert!(
                    blocked,
                    "same-path pin must wait for the in-progress persist"
                );
                hash_and_persist(
                    acc,
                    path,
                    limits,
                    |limit| {
                        log_b.lock().unwrap().push("b_hash".into());
                        hash_reader(&b"next"[..], limit)
                    },
                    |_| {
                        log_b.lock().unwrap().push("b_persist_fail".into());
                        Err::<(), EngineError>(io::Error::other("persist failed").into())
                    },
                )
            });
            let digest_a = handle_a.join().unwrap().unwrap();
            assert_eq!(digest_a.bytes, 5);
            let result_b = handle_b.join().unwrap();
            assert!(
                matches!(result_b, Err(EngineError::Io(error)) if error.to_string() == "persist failed")
            );
        });
        // B's hashing must have run after A's persist succeeded, never
        // interleaved with it; the failed replacement rolls back to A's bytes.
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "a_persist_enter".to_string(),
                "a_persist_ok".to_string(),
                "b_hash".to_string(),
                "b_persist_fail".to_string()
            ]
        );
        let guard = accounting.lock().unwrap();
        assert_eq!(guard.bytes_by_path["replace.txt"], 5);
        assert_eq!(guard.total_bytes, 8);
        assert!(
            guard.path_locks.is_empty_for_test(),
            "path-lock table must be cleaned after concurrent same-path error"
        );
    }

    #[test]
    fn checkpoint_distinct_path_pin_progresses_during_persistence() {
        let limits = OutputLimits::from_runtime(&RuntimeLimits {
            output_total_limit_bytes: Some(100),
            ..RuntimeLimits::default()
        })
        .unwrap();
        let accounting = Mutex::new(CheckpointAccounting::default());
        let path_locks = accounting.lock().unwrap().path_locks.clone();
        let digest_a = hash_and_persist(
            &accounting,
            camino::Utf8Path::new("a.txt"),
            limits,
            |limit| hash_reader(&b"data-a"[..], limit),
            |_| {
                // Run B's distinct-path persistence inside A's persistence.
                // This proves the accounting mutex is free and different path
                // locks do not block one another, without a timeout or barrier.
                assert!(accounting.try_lock().is_ok());
                let digest_b = hash_and_persist(
                    &accounting,
                    camino::Utf8Path::new("b.txt"),
                    limits,
                    |limit| hash_reader(&b"data-b"[..], limit),
                    |_| {
                        assert!(accounting.try_lock().is_ok());
                        let locked = path_locks.locked.lock().unwrap();
                        assert!(locked.contains("a.txt"));
                        assert!(locked.contains("b.txt"));
                        Ok(())
                    },
                )?;
                assert_eq!(digest_b.bytes, 6);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(digest_a.bytes, 6);
        let guard = accounting.lock().unwrap();
        assert_eq!(guard.total_bytes, 12);
        assert_eq!(guard.bytes_by_path["a.txt"], 6);
        assert_eq!(guard.bytes_by_path["b.txt"], 6);
        assert!(guard.path_locks.is_empty_for_test());
    }

    #[test]
    fn checkpoint_path_table_poison_fails_closed() {
        // Poisoning the per-path table must fail closed instead of silently
        // recreating an unlocked path.
        let accounting = Mutex::new(CheckpointAccounting::default());
        let table = accounting.lock().unwrap().path_locks.clone();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _held = table.locked.lock().unwrap();
            panic!("poison path-lock table");
        }));
        assert!(table.locked.lock().is_err());
        let limits = OutputLimits::from_runtime(&RuntimeLimits::default()).unwrap();
        let result = hash_and_persist(
            &accounting,
            camino::Utf8Path::new("a.txt"),
            limits,
            |_| panic!("poisoned table must fail before hashing"),
            |_| panic!("poisoned table must fail before persistence"),
        );
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("path-lock table was poisoned")
        );
        // Accounting is untouched; no unlocked path was created.
        let guard = accounting.lock().unwrap();
        assert_eq!(guard.total_bytes, 0);
        assert!(guard.bytes_by_path.is_empty());
    }

    #[test]
    fn checkpoint_accounting_poison_fails_closed_without_unlocked_path() {
        let accounting = Mutex::new(CheckpointAccounting::default());
        let table = accounting.lock().unwrap().path_locks.clone();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _held = accounting.lock().unwrap();
            panic!("poison accounting");
        }));
        assert!(accounting.lock().is_err());
        let limits = OutputLimits::from_runtime(&RuntimeLimits::default()).unwrap();
        let result = hash_and_persist(
            &accounting,
            camino::Utf8Path::new("a.txt"),
            limits,
            |_| panic!("poisoned accounting must fail before hashing"),
            |_| panic!("poisoned accounting must fail before persistence"),
        );
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("accounting mutex was poisoned")
        );
        // No per-path lock leaked while failing closed.
        assert!(table.is_empty_for_test());
    }

    #[test]
    fn checkpoint_hash_accepts_u64_max_limit_without_wrapping_the_probe_bound() {
        let digest = hash_reader(&b"data"[..], Some(u64::MAX)).unwrap().unwrap();
        assert_eq!(digest.bytes, 4);
    }

    struct TempGuard(Utf8PathBuf);

    impl TempGuard {
        fn new(name: &str) -> Self {
            let root = Utf8PathBuf::from_path_buf(
                std::env::temp_dir().join(format!("engine-{name}-{}", uuid::Uuid::now_v7())),
            )
            .unwrap();
            std::fs::create_dir_all(&root).unwrap();
            Self(root)
        }
    }

    impl Drop for TempGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn checkpoint_copy_rejects_source_changes_after_admission_and_rolls_back() {
        let root = TempGuard::new("checkpoint-mutation");
        let source = root.0.join("output.txt");
        let relative = camino::Utf8Path::new("output.txt");
        let metadata = root.0.join("meta");
        let limits = OutputLimits::from_runtime(&RuntimeLimits {
            output_total_limit_bytes: Some(12),
            ..RuntimeLimits::default()
        })
        .unwrap();
        assert_eq!(limits.file_bytes, None);

        for (changed, previous) in [
            (&b"edit"[..], Some(3)),
            (&b"data with extra bytes"[..], None),
            (&b"dat"[..], Some(5)),
        ] {
            let mut before = CheckpointAccounting::default();
            if let Some(bytes) = previous {
                before.record(relative, bytes, limits).unwrap();
            }
            before
                .record(camino::Utf8Path::new("other.txt"), 2, limits)
                .unwrap();
            let old_paths = before.bytes_by_path.clone();
            let old_total = before.total_bytes;
            let accounting = Mutex::new(before);

            std::fs::write(&source, b"data").unwrap();
            let result = hash_and_persist(
                &accounting,
                relative,
                limits,
                |limit| hash_file_bounded(&source, limit),
                |digest| {
                    std::fs::write(&source, changed).unwrap();
                    persist_checkpoint_blob(&metadata, &source, digest)
                },
            );
            assert!(
                matches!(result, Err(EngineError::Io(err)) if err.kind() == io::ErrorKind::InvalidData)
            );
            assert!(
                std::fs::read_dir(metadata.join("checkpoint-blobs"))
                    .unwrap()
                    .next()
                    .is_none()
            );
            let after = accounting.lock().unwrap();
            assert_eq!(after.total_bytes, old_total);
            assert_eq!(after.bytes_by_path, old_paths);
        }
    }

    #[test]
    fn checkpoint_verifies_existing_blob_with_only_admitted_bytes_and_probe() {
        let root = TempGuard::new("checkpoint-existing");
        let workspace = root.0.join("workspace");
        let metadata = root.0.join("meta");
        let blobs = metadata.join("checkpoint-blobs");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&blobs).unwrap();
        let source = workspace.join("output.txt");
        std::fs::write(&source, b"data").unwrap();
        let expected = hash_file_bounded(&source, None).unwrap().unwrap();
        let blob = blobs.join(&expected.sha256);
        let oversized = b"data with extra bytes";
        std::fs::write(&blob, oversized).unwrap();

        let accounting = Arc::new(Mutex::new(CheckpointAccounting::default()));
        let result = pin_files(
            &workspace,
            &metadata,
            std::slice::from_ref(&source),
            OutputLimits::from_runtime(&RuntimeLimits::default()).unwrap(),
            &accounting,
        );
        assert!(
            matches!(result, Err(EngineError::Io(err)) if err.kind() == io::ErrorKind::InvalidData)
        );
        assert_eq!(std::fs::read(&blob).unwrap(), oversized);
        assert_eq!(accounting.lock().unwrap().total_bytes, 0);

        let mut reader = CountingReader {
            input: files::open_read_nofollow(&blob).unwrap(),
            consumed: 0,
        };
        assert!(verify_blob_content(&mut reader, io::sink(), &expected, &blob).is_err());
        assert_eq!(reader.consumed, 5, "four admitted bytes and one probe");
    }

    #[test]
    fn pin_files_reject_collisions_before_checkpoint_writes() {
        let root = TempGuard::new("pin-collision");
        let workspace = root.0.join("workspace");
        let metadata = root.0.join("meta");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&metadata).unwrap();
        let file = workspace.join("same.txt");
        std::fs::write(&file, b"x").unwrap();
        let accounting = Arc::new(Mutex::new(CheckpointAccounting::default()));
        assert!(
            pin_files(
                &workspace,
                &metadata,
                &[file.clone(), file],
                OutputLimits::from_runtime(&RuntimeLimits::default()).unwrap(),
                &accounting,
            )
            .is_err()
        );
        assert!(!metadata.join("checkpoint-blobs").exists());
        assert_eq!(accounting.lock().unwrap().total_bytes, 0);
    }
}
