use crate::{FilePin, OutputLimits, ResourceSnapshot, RunState};
use camino::Utf8PathBuf;
use contract::RuntimeLimits;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Write};
use std::sync::Arc;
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
}

impl CheckpointAccounting {
    fn total_without_previous(
        &self,
        previous: Option<u64>,
        total_limit: Option<u64>,
    ) -> Result<u64, EngineError> {
        let total = self
            .total_bytes
            .checked_sub(previous.unwrap_or(0))
            .ok_or_else(|| EngineError::Failed("output byte accounting underflowed".into()))?;
        if let Some(limit) = total_limit
            && total > limit
        {
            return Err(total_limit_error(limit));
        }
        Ok(total)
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
        let key = path.as_str();
        let previous = self.bytes_by_path.get(key).copied();
        let next_count = self
            .bytes_by_path
            .len()
            .checked_add(if previous.is_some() { 0 } else { 1 })
            .ok_or_else(|| EngineError::Failed("output artifact count overflowed".into()))?;
        if let Some(limit) = limits.artifact_count
            && next_count > limit
        {
            return Err(EngineError::Failed(format!(
                "output artifact count exceeds {limit}"
            )));
        }
        let next_total = self
            .total_without_previous(previous, limits.total_bytes)?
            .checked_add(bytes)
            .ok_or_else(|| EngineError::Failed("output byte accounting overflowed".into()))?;
        if let Some(limit) = limits.total_bytes
            && next_total > limit
        {
            return Err(total_limit_error(limit));
        }
        self.total_bytes = next_total;
        self.bytes_by_path.insert(key.to_owned(), bytes);
        Ok(previous)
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

fn hash_and_record(
    accounting: &Mutex<CheckpointAccounting>,
    path: &camino::Utf8Path,
    limits: OutputLimits,
    hash: impl FnOnce(Option<u64>) -> io::Result<Option<FileDigest>>,
) -> Result<(FileDigest, Option<u64>), EngineError> {
    let lock = || {
        accounting.lock().map_err(|error| {
            EngineError::Failed(format!("checkpoint accounting mutex was poisoned: {error}"))
        })
    };
    // Hold the aggregate allowance stable through hashing and recording. Without
    // an aggregate cap, parallel hashes don't need to take the lock until record.
    let (guard, aggregate_bound) = if let Some(limit) = limits.total_bytes {
        let guard = lock()?;
        let previous = guard.bytes_by_path.get(path.as_str()).copied();
        let remaining = limit - guard.total_without_previous(previous, Some(limit))?;
        let bound = limits
            .file_bytes
            .is_none_or(|file_limit| remaining < file_limit)
            .then_some((remaining, limit));
        (Some(guard), bound)
    } else {
        (None, None)
    };
    let hash_limit = aggregate_bound
        .map(|(remaining, _)| remaining)
        .or(limits.file_bytes);
    let digest = hash(hash_limit)?.ok_or_else(|| match aggregate_bound {
        Some((_, limit)) => total_limit_error(limit),
        None => file_limit_error(limits.file_bytes).into(),
    })?;
    let mut guard = match guard {
        Some(guard) => guard,
        None => lock()?,
    };
    let previous = guard.record(path, digest.bytes, limits)?;
    Ok((digest, previous))
}

pub(crate) fn pin_files(
    workspace: &camino::Utf8Path,
    metadata: &camino::Utf8Path,
    files: &[Utf8PathBuf],
    runtime: &RuntimeLimits,
    accounting: &Arc<Mutex<CheckpointAccounting>>,
) -> Result<Vec<FilePin>, EngineError> {
    let limits = OutputLimits::from_runtime(runtime)?;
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
            let (digest, previous) = hash_and_record(accounting, relative, limits, |limit| {
                hash_file_bounded(&source, limit)
            })?;
            persist_pin(metadata, &source, relative, accounting, digest, previous)
        })
        .collect()
}

fn persist_pin(
    metadata: &camino::Utf8Path,
    source: &camino::Utf8Path,
    relative: &camino::Utf8Path,
    accounting: &Mutex<CheckpointAccounting>,
    digest: FileDigest,
    previous: Option<u64>,
) -> Result<FilePin, EngineError> {
    if let Err(error) = persist_checkpoint_blob(metadata, source, &digest) {
        let mut accounting = accounting.lock().map_err(|poison| {
            EngineError::Failed(format!(
                "checkpoint accounting mutex was poisoned while rolling back `{relative}`: {poison}; \
                 original persist error: {error}"
            ))
        })?;
        accounting.rollback(relative, digest.bytes, previous);
        return Err(error);
    }
    Ok(FilePin {
        path: relative.to_path_buf(),
        sha256: digest.sha256,
    })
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
        &context.contract.manifest.runtime,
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

pub(crate) fn hash_file(
    path: &camino::Utf8Path,
    file_limit: Option<u64>,
) -> io::Result<FileDigest> {
    hash_file_bounded(path, file_limit)?.ok_or_else(|| file_limit_error(file_limit))
}

fn file_limit_error(limit: Option<u64>) -> io::Error {
    match limit {
        Some(limit) => io::Error::other(format!("output file exceeds {limit} bytes")),
        None => io::Error::other("output byte count overflowed"),
    }
}

fn hash_file_bounded(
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
            let result = hash_and_record(&accounting, path, limits, |limit| {
                assert!(matches!(
                    accounting.try_lock(),
                    Err(std::sync::TryLockError::WouldBlock)
                ));
                hash_reader(&mut reader, limit)
            });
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
        let (digest, previous) = hash_and_record(&accounting, replace, limits, |limit| {
            hash_reader(&mut reader, limit)
        })
        .unwrap();
        assert_eq!(reader.consumed, 7);
        assert_eq!(digest.bytes, 7);
        assert_eq!(digest.sha256, hex::encode(Sha256::digest(input)));
        assert_eq!(previous, Some(4));

        let mut reader = CountingReader {
            input: &input[..],
            consumed: 0,
        };
        let result = hash_and_record(&accounting, new, limits, |limit| {
            hash_reader(&mut reader, limit)
        });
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
            });
            let result = hash_and_record(
                &accounting,
                camino::Utf8Path::new("replace.txt"),
                limits,
                |_| panic!("invalid accounting must fail before hashing"),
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
        });
        let path = camino::Utf8Path::new("replace.txt");
        let input = b"new";
        let mut reader = CountingReader {
            input: &input[..],
            consumed: 0,
        };
        let (digest, previous) = hash_and_record(&accounting, path, limits, |limit| {
            hash_reader(&mut reader, limit)
        })
        .unwrap();
        assert_eq!(reader.consumed, input.len());
        assert_eq!(digest.bytes, input.len() as u64);
        assert_eq!(previous, Some(4));
        let guard = accounting.lock().unwrap();
        assert_eq!(guard.total_bytes, 10);
        assert_eq!(guard.bytes_by_path["replace.txt"], 3);
        assert_eq!(guard.bytes_by_path["other.txt"], 7);
    }

    #[test]
    fn checkpoint_hash_without_aggregate_cap_does_not_hold_accounting_lock() {
        let limits = OutputLimits::from_runtime(&RuntimeLimits::default()).unwrap();
        let accounting = Mutex::new(CheckpointAccounting::default());
        let (digest, _) = hash_and_record(
            &accounting,
            camino::Utf8Path::new("new.txt"),
            limits,
            |limit| {
                assert!(accounting.try_lock().is_ok());
                assert_eq!(limit, None);
                hash_reader(&b"unbounded"[..], limit)
            },
        )
        .unwrap();
        assert_eq!(accounting.lock().unwrap().total_bytes, digest.bytes);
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
            let (digest, replaced) = hash_and_record(&accounting, relative, limits, |limit| {
                hash_file_bounded(&source, limit)
            })
            .unwrap();
            assert_eq!(replaced, previous);
            std::fs::write(&source, changed).unwrap();

            let result = persist_pin(&metadata, &source, relative, &accounting, digest, replaced);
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
        let expected = hash_file(&source, None).unwrap();
        let blob = blobs.join(&expected.sha256);
        let oversized = b"data with extra bytes";
        std::fs::write(&blob, oversized).unwrap();

        let accounting = Arc::new(Mutex::new(CheckpointAccounting::default()));
        let result = pin_files(
            &workspace,
            &metadata,
            std::slice::from_ref(&source),
            &RuntimeLimits::default(),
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
                &RuntimeLimits::default(),
                &accounting,
            )
            .is_err()
        );
        assert!(!metadata.join("checkpoint-blobs").exists());
        assert_eq!(accounting.lock().unwrap().total_bytes, 0);
    }
}
