//! Run-store index shared by journal writers and the resident metrics reader.
use camino::{Utf8Path, Utf8PathBuf};
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Read, Write},
    ops::RangeInclusive,
};

pub const DIRECTORY: &str = ".otlp-metrics-pending";
const PENDING: &str = ".pending";
const STAGED: &str = ".staged";

fn open_lease_file(root: &Utf8Path) -> io::Result<File> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(root.join(".otlp-metrics.lock"))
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
        let file = open_lease_file(runs_dir)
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
        let path = self.path(PENDING);
        match fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_file() => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
            Ok(_) => return Err(io::Error::other(format!("{path} is not a plain file"))),
        }
        // Two u64 decimal sequences, a space and a newline, plus one byte
        // to detect oversize input. Keep the first pending seq so a fresh
        // cursor never re-counts old routes after terminal cursor eviction.
        let mut text = String::new();
        File::open(&path)?.take(43).read_to_string(&mut text)?;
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

    fn update(&self, seq: u64) -> io::Result<()> {
        let range = self.read()?.unwrap_or(seq..=seq);
        let (first, through) = ((*range.start()).min(seq), (*range.end()).max(seq));
        // Fixed per-run staging slot: a killed process cannot tear the old
        // marker or strand unbounded scratch files. The reader can reclaim
        // an abandoned slot once it owns the journal lock.
        self.clear_staged()?;
        let staged = self.path(STAGED);
        let result = (|| {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&staged)?;
            writeln!(file, "{first} {through}")?;
            drop(file);
            fs::rename(&staged, self.path(PENDING))
        })();
        if result.is_err() {
            self.clear_staged()?;
        }
        result
    }

    pub fn clear_staged(&self) -> io::Result<()> {
        files::remove_reporting(&self.path(STAGED))
    }

    pub fn acknowledge(&self) -> io::Result<()> {
        files::remove_reporting(&self.path(PENDING))
    }
}

pub(super) enum WriteGuard {
    Shared(File),
    Indexed(Marker),
}

impl WriteGuard {
    /// Acquire before stamping a relevant event, inside its journal lock.
    /// Standalone journals outside the run-store layout have no exporter.
    pub(super) fn acquire(path: &Utf8Path, id: &str) -> io::Result<Option<Self>> {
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
        let file = open_lease_file(root)?;
        match file.try_lock_shared() {
            Ok(()) => Ok(Some(Self::Shared(file))),
            Err(TryLockError::WouldBlock) => Ok(Some(Self::Indexed(Marker::new(root, id)?))),
            Err(TryLockError::Error(error)) => Err(error),
        }
    }

    pub(super) fn before_append(guard: Option<&Self>, seq: u64) -> io::Result<()> {
        if let Some(Self::Indexed(marker)) = guard {
            marker.update(seq)?;
        }
        Ok(())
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
