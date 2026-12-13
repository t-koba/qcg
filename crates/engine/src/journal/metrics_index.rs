//! Run-store index shared by journal writers and the resident metrics reader.
use super::types::{JournalError, JournalIo, WriterResult};
use camino::{Utf8Path, Utf8PathBuf};
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Read, Write},
    ops::RangeInclusive,
};

pub const DIRECTORY: &str = ".otlp-metrics-pending";
const PENDING: &str = ".pending";
const STAGED: &str = ".staged";

const LOCK: &str = ".otlp-metrics.lock";

fn open_lease_file(path: &Utf8Path) -> io::Result<File> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
}

/// The exclusive lock stays alive until the last in-flight index read ends,
/// even when the async exporter is canceled during a blocking journal read.
pub struct Lease(File, Utf8PathBuf);

impl Lease {
    pub fn acquire(runs_dir: &Utf8Path) -> Result<Self, String> {
        let directory = runs_dir.join(DIRECTORY);
        match fs::create_dir(&directory) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                require_directory(&directory)
            }
            Err(error) => Err(error),
        }
        .map_err(|error| format!("cannot initialize OTLP metrics index: {error}"))?;
        let file = open_lease_file(&runs_dir.join(LOCK))
            .map_err(|error| format!("cannot open OTLP metrics store lock: {error}"))?;
        let lock_error = |error| format!("cannot acquire OTLP metrics store lock: {error}");
        for attempt in 0..=10 {
            match file.try_lock() {
                Ok(()) => {
                    return Ok(Self(file, runs_dir.to_owned()));
                }
                Err(TryLockError::WouldBlock) => {}
                Err(TryLockError::Error(error)) => return Err(lock_error(error)),
            }
            match file.try_lock_shared() {
                Ok(()) => file.unlock().map_err(lock_error)?,
                Err(TryLockError::WouldBlock) => return Err("run store already has an OTLP metrics exporter; configure OTLP_METRICS_ENDPOINT on only one server per store".into()),
                Err(TryLockError::Error(error)) => return Err(lock_error(error)),
            }
            if attempt < 10 {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }
        Err("run store OTLP metrics lock is busy with journal writers; retry startup".into())
    }

    pub fn now() -> io::Result<u64> {
        std::time::SystemTime::UNIX_EPOCH
            .elapsed()
            .ok()
            .and_then(|elapsed| u64::try_from(elapsed.as_nanos()).ok())
            .ok_or_else(|| io::Error::other("clock is outside OTLP timestamp range"))
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        // A concurrent fork can keep the descriptor alive until exec.
        if let Err(error) = self.0.unlock() {
            tracing::warn!(
                diagnostic_code = "otlp_metrics_unlock_failed",
                operation = "unlock_metrics_store",
                runs_dir = %policy::sanitize_diagnostic_value(self.1.as_str()),
                failure_kind = crate::engine::io_failure_kind(error.kind()),
                os_code = ?error.raw_os_error(),
                "could not explicitly release OTLP metrics store lock"
            );
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{0} is not a plain directory")]
pub struct NonPlainDirectory(Utf8PathBuf);

pub fn require_directory(path: &Utf8Path) -> io::Result<()> {
    if fs::symlink_metadata(path)?.is_dir() {
        Ok(())
    } else {
        Err(io::Error::other(NonPlainDirectory(path.to_owned())))
    }
}

pub fn relevant(kind: &str) -> bool {
    api::is_llm_route_event(kind) || api::is_terminal_event_kind(kind)
}

fn valid_id(id: &str) -> bool {
    policy::is_safe_path_component(id) && !id.starts_with('.') && id != "idempotency"
}

pub fn entry_id(name: &str) -> io::Result<&str> {
    name.strip_suffix(PENDING)
        .or_else(|| name.strip_suffix(STAGED))
        .filter(|id| valid_id(id))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid OTLP metrics index entry",
            )
        })
}

/// All marker operations require the same run's journal lock (or, for a
/// deleted run, the admission shard protecting the absent run directory).
pub struct Marker(Utf8PathBuf);

impl Marker {
    pub fn new(root: &Utf8Path, id: &str) -> io::Result<Self> {
        if !valid_id(id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid metrics run ID",
            ));
        }
        let directory = root.join(DIRECTORY);
        require_directory(&directory)?;
        Ok(Self(directory.join(id)))
    }

    // Append, rather than replace, the suffix: the run ID can contain a dot.
    fn path(&self, suffix: &str) -> Utf8PathBuf {
        format!("{}{suffix}", self.0).into()
    }

    pub fn read(&self) -> io::Result<Option<RangeInclusive<u64>>> {
        Self::read_path(&self.path(PENDING))
    }

    fn read_path(path: &Utf8Path) -> io::Result<Option<RangeInclusive<u64>>> {
        match fs::symlink_metadata(path) {
            Ok(meta) if meta.is_file() => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
            Ok(_) => return Err(io::Error::other(format!("{path} is not a plain file"))),
        }
        // Two u64 decimal sequences, a space and a newline, plus one byte
        // to detect oversize input. Keep the first pending seq so a fresh
        // cursor never re-counts old routes after terminal cursor eviction.
        let mut text = String::new();
        File::open(path)?.take(43).read_to_string(&mut text)?;
        let range = text
            .strip_suffix('\n')
            .and_then(|line| line.split_once(' '))
            .and_then(|(first, through)| Some((first.parse().ok()?, through.parse().ok()?)))
            .filter(|(first, through)| 0 < *first && first <= through);
        match range {
            Some((first, through)) if text == format!("{first} {through}\n") => {
                Ok(Some(first..=through))
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid OTLP metrics marker {path}"),
            )),
        }
    }

    fn update(&self, seq: u64) -> Result<(), JournalError> {
        let pending = self.path(PENDING);
        let range = Self::read_path(&pending)
            .at("read_metrics_marker", &pending)?
            .unwrap_or(seq..=seq);
        let (first, through) = ((*range.start()).min(seq), (*range.end()).max(seq));
        // Fixed per-run staging slot: a killed process cannot tear the old
        // marker or strand unbounded scratch files. The reader can reclaim
        // an abandoned slot once it owns the journal lock.
        let staged = self.path(STAGED);
        let clear = || files::remove_reporting(&staged).at("remove_staged_metrics_marker", &staged);
        clear()?;
        let result = (|| {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&staged)
                .at("create_metrics_marker", &staged)?;
            writeln!(file, "{first} {through}").at("write_metrics_marker", &staged)?;
            drop(file);
            fs::rename(&staged, &pending).at("rename_metrics_marker", &pending)
        })();
        if result.is_err() {
            clear()?;
        }
        result
    }

    pub fn clear_staged(&self) -> io::Result<()> {
        files::remove_reporting(&self.path(STAGED))
    }

    pub fn acknowledge(&self) -> io::Result<()> {
        files::remove_reporting(&self.path(PENDING))
    }

    /// Remove both marker slots for a deleted run. A missing index
    /// directory or missing slots are success (nothing was ever indexed);
    /// every other failure (a non-plain directory, a symlinked slot, an
    /// I/O error) is reported so the deleter can log it. Removing a
    /// missing file is a no-op, so a later reader acknowledgement stays
    /// safe.
    pub fn reclaim(root: &Utf8Path, id: &str) -> io::Result<()> {
        match require_directory(&root.join(DIRECTORY)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
            Ok(()) => {}
        }
        let marker = Self::new(root, id)?;
        marker.clear_staged()?;
        marker.acknowledge()?;
        Ok(())
    }
}

pub(super) enum WriteGuard {
    Shared(File),
    Indexed(Marker),
}

impl WriteGuard {
    /// Acquire before stamping a relevant event, inside its journal lock.
    /// Standalone journals outside the run-store layout have no exporter.
    pub(super) fn acquire(path: &Utf8Path, id: &str) -> Result<Option<Self>, JournalError> {
        let Some(meta) = path.parent().filter(|p| p.file_name() == Some("meta")) else {
            return Ok(None);
        };
        let Some(run) = meta.parent().filter(|p| p.file_name() == Some(id)) else {
            return Ok(None);
        };
        let Some(root) = run
            .parent()
            .filter(|_| valid_id(id) && path.file_name() == Some("journal.jsonl"))
        else {
            return Ok(None);
        };
        let lock = root.join(LOCK);
        let file = open_lease_file(&lock).at("open_metrics_lock", &lock)?;
        match file.try_lock_shared() {
            Ok(()) => Ok(Some(Self::Shared(file))),
            Err(TryLockError::WouldBlock) => Ok(Some(Self::Indexed(
                Marker::new(root, id).at("check_metrics_directory", &root.join(DIRECTORY))?,
            ))),
            Err(TryLockError::Error(error)) => Err(error).at("lock_metrics_store", &lock),
        }
    }

    /// Best-effort marker cover for one durable seq. The journal is
    /// authoritative: a marker failure is logged with typed operator fields
    /// and never fails the append. The marker stays truthful (the old range
    /// or an unreadable file the reader fail-closes on), so a later success
    /// unions over the gap instead of silently skipping it.
    pub(super) fn before_append(guard: Option<&Self>, seq: u64) {
        if let Some(Self::Indexed(marker)) = guard
            && let Err(error) = marker.update(seq)
        {
            marker.report_update_failure(&error);
        }
    }
}

impl Marker {
    fn report_update_failure(&self, error: &JournalError) {
        if let JournalError::Io(io) = error
            && let Some(context) = JournalIo::context(io)
        {
            tracing::warn!(
                diagnostic_code = "otlp_metrics_marker_update_failed",
                operation = context.operation,
                object = %policy::sanitize_diagnostic_value(context.path.as_str()),
                failure_kind = ?io.kind(),
                os_code = ?context.source.raw_os_error(),
                "OTLP metrics marker update failed; journal append continues without index cover"
            );
        } else {
            tracing::warn!(
                diagnostic_code = "otlp_metrics_marker_update_failed",
                operation = "update_metrics_marker",
                object = %policy::sanitize_diagnostic_value(self.0.as_str()),
                failure_kind = error.failure_kind(),
                os_code = ?error.os_code(),
                "OTLP metrics marker update failed; journal append continues without index cover"
            );
        }
    }
}

impl Drop for WriteGuard {
    fn drop(&mut self) {
        if let Self::Shared(file) = self {
            // A fork can retain the descriptor until exec.
            let _ = file.unlock();
        }
    }
}
