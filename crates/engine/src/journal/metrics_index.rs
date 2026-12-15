//! Run-store index shared by journal writers and the resident metrics reader.
use super::types::{JournalError, JournalIo, WriterResult};
use camino::{Utf8Path, Utf8PathBuf};
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Read, Seek, SeekFrom, Write},
    ops::RangeInclusive,
};

pub const DIRECTORY: &str = ".otlp-metrics-pending";
const PENDING: &str = ".pending";
const FAILED: &str = ".failed";
pub const FALLBACK: &str = ".otlp-metrics-failed";
const TERMINAL: &str = ".otlp-metrics-terminal";
const STAGED: &str = ".staged";

pub const RECOVERY: &str = ".otlp-metrics-recovery";
pub const RECOVERY_RETRY: &str = ".otlp-metrics-recovery-retry";
const RECOVERY_STAGE: &str = ".otlp-metrics-recovery.staged";
const LOCK: &str = ".otlp-metrics.lock";

fn open_lease_file(path: &Utf8Path) -> io::Result<File> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
}

// Stable inode: never unlink or replace it. Empty means idle, one byte
// requests discovery, and a sweep token is itself a durable request on
// cancellation or restart. Never take a journal lock while holding this lock.
// Absence means an older store may have unsignalled records. Publish the
// inode already raised: even a failed first lock or interrupted initialization
// must not leave an empty (idle) signal. Never replace a concurrent creator.
fn initialize_recovery(root: &Utf8Path, path: &Utf8Path) -> io::Result<()> {
    // A separate stable lock serializes reclaim through publication. Locking
    // the replaceable slot itself would let a stale linker publish a new,
    // still-empty slot. The exporter already holds the store lock.
    let guard = open_lease_file(&root.join(".otlp-metrics-recovery.lock"))?;
    guard.lock()?;
    if path.try_exists()? {
        return Ok(());
    }
    let staged = root.join(RECOVERY_STAGE);
    discard_stage(&staged)?;
    File::create_new(&staged)?.set_len(1)?;
    match fs::hard_link(staged, path) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        other => other,
    }
}

fn discard_stage(path: &Utf8Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

fn recovery_lock(root: &Utf8Path) -> io::Result<File> {
    let path = root.join(RECOVERY);
    let meta = match fs::symlink_metadata(&path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            initialize_recovery(root, &path)?;
            fs::symlink_metadata(&path)?
        }
        other => other?,
    };
    if !meta.is_file() {
        return Err(io::Error::other("invalid metrics recovery signal"));
    }
    // Publication is permanent: no initializer needs the slot now, even
    // if the publisher died immediately after linking it.
    let staged = root.join(RECOVERY_STAGE);
    if staged.try_exists()? {
        discard_stage(&staged)?;
    }
    let file = OpenOptions::new().read(true).write(true).open(path)?;
    file.lock()?;
    Ok(file)
}

pub struct RecoverySweep {
    token: uuid::Uuid,
    retry_token: Option<Vec<u8>>,
}

impl RecoverySweep {
    pub fn begin(root: &Utf8Path) -> io::Result<Option<Self>> {
        let mut file = recovery_lock(root)?;
        let mut retry = recovery_retry_lock(root, false)?;
        let retry_token = retry.as_mut().map(read_retry_token).transpose()?.flatten();
        if file.metadata()?.len() == 0 && retry_token.is_none() {
            return Ok(None);
        }
        let token = uuid::Uuid::now_v7();
        write_token(&mut file, &token)?;
        Ok(Some(Self { token, retry_token }))
    }

    /// Only a complete, empty sweep can clear its own request. A concurrent
    /// writer invalidates either token even if its run was already visited.
    pub fn finish(self, root: &Utf8Path, found: bool) -> io::Result<bool> {
        let mut file = recovery_lock(root)?;
        let mut retry = recovery_retry_lock(root, false)?;
        let mut token = [0; 16];
        if file.metadata()?.len() != token.len() as u64 {
            return Ok(false);
        }
        file.read_exact(&mut token)?;
        let retry_token = retry.as_mut().map(read_retry_token).transpose()?.flatten();
        if token != *self.token.as_bytes() || retry_token != self.retry_token {
            return Ok(false);
        }
        if !found {
            file.set_len(0)?;
            if let Some(retry) = &mut retry {
                retry.set_len(0)?;
            }
        }
        Ok(true)
    }
}

fn write_token(file: &mut File, token: &uuid::Uuid) -> io::Result<()> {
    file.set_len(token.as_bytes().len() as u64)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(token.as_bytes())
}

fn read_retry_token(file: &mut File) -> io::Result<Option<Vec<u8>>> {
    let length = file.metadata()?.len();
    if length == 0 {
        return Ok(None);
    }
    if length > 16 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid metrics recovery retry token",
        ));
    }
    file.seek(SeekFrom::Start(0))?;
    let mut token = vec![0; length as usize];
    file.read_exact(&mut token)?;
    Ok(Some(token))
}

/// The retry slot is stable once created. Its lock and generation let a
/// fallback writer invalidate a sweep that already passed its run directory.
fn recovery_retry_lock(root: &Utf8Path, create: bool) -> io::Result<Option<File>> {
    let path = root.join(RECOVERY_RETRY);
    let file = match fs::symlink_metadata(&path) {
        Ok(meta) if !meta.is_file() => {
            return Err(io::Error::other("invalid metrics recovery retry signal"));
        }
        Ok(_) => open_lease_file(&path)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound && !create => return Ok(None),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            match OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&path)
            {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    let meta = fs::symlink_metadata(&path)?;
                    if !meta.is_file() {
                        return Err(io::Error::other("invalid metrics recovery retry signal"));
                    }
                    open_lease_file(&path)?
                }
                Err(error) => return Err(error),
            }
        }
        Err(error) => return Err(error),
    };
    file.lock()?;
    Ok(Some(file))
}

fn raise_recovery_retry(root: &Utf8Path) -> Result<File, JournalError> {
    let object = Utf8Path::new(RECOVERY_RETRY);
    let mut file = recovery_retry_lock(root, true)
        .at("lock_metrics_recovery_retry", object)?
        .ok_or_else(|| io::Error::other("metrics recovery retry slot was not created"))
        .at("open_metrics_recovery_retry", object)?;
    let token = uuid::Uuid::now_v7();
    file.set_len(token.as_bytes().len() as u64)
        .at("raise_metrics_recovery_retry", object)?;
    file.seek(SeekFrom::Start(0))
        .at("write_metrics_recovery_retry", object)?;
    file.write_all(token.as_bytes())
        .at("write_metrics_recovery_retry", object)?;
    Ok(file)
}

fn raise_recovery(root: &Utf8Path) -> Result<File, JournalError> {
    let object = Utf8Path::new(RECOVERY);
    #[cfg(feature = "test-probe")]
    if test_probe::take_recovery_raise_failure() {
        return Err(io::Error::other("injected recovery signal failure"))
            .at("raise_metrics_recovery", object);
    }
    let file = recovery_lock(root).at("open_metrics_recovery", object)?;
    file.set_len(1).at("raise_metrics_recovery", object)?;
    Ok(file)
}

#[cfg(feature = "test-probe")]
pub mod test_probe {
    use std::cell::Cell;

    thread_local! {
        static FAIL_NEXT_RECOVERY_RAISE: Cell<bool> = const { Cell::new(false) };
    }

    /// Fail the next writer attempt to raise the primary recovery signal.
    pub fn fail_next_recovery_raise() {
        FAIL_NEXT_RECOVERY_RAISE.with(|fail| fail.set(true));
    }

    pub(super) fn take_recovery_raise_failure() -> bool {
        FAIL_NEXT_RECOVERY_RAISE.with(|fail| fail.replace(false))
    }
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
                cause = %error,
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
        .or_else(|| name.strip_suffix(FAILED))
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

    // A separate create-only slot survives acknowledgement of an older
    // pending range. Later failures need no rewrite: MAX tells the locked
    // reader to drain both streams to their complete-line boundaries.
    fn record_failure(path: &Utf8Path, seq: u64) -> Result<(), JournalError> {
        let object = Utf8Path::new(path.file_name().unwrap_or("."));
        match File::create_new(path) {
            Ok(mut file) => {
                writeln!(file, "{seq} {}", u64::MAX).at("write_metrics_failure", object)
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                Self::failure_range(path).at("read_metrics_failure", object)?;
                Ok(())
            }
            Err(error) => Err(error).at("create_metrics_failure", object),
        }
    }

    fn failure_range(path: &Utf8Path) -> io::Result<Option<RangeInclusive<u64>>> {
        let range = Self::read_path(path)?;
        if range.as_ref().is_some_and(|r| *r.end() != u64::MAX) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid metrics recovery boundary",
            ));
        }
        Ok(range)
    }

    /// Check both sources under the journal lock even for an ordinary pending
    /// hit: a later successful write may start after the first missed seq.
    /// Each slot survives until atomic replacement covers its entire range.
    pub fn recover(&self, meta: &Utf8Path) -> io::Result<()> {
        for path in [self.path(FAILED), meta.join(FALLBACK)] {
            let failure = match Self::failure_range(&path) {
                // create_new may have succeeded without even the first digit
                // reaching disk. Never infer a lower bound from a torn prefix.
                Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                    let first = Self::read_path(&meta.join(TERMINAL))?
                        .map_or(1, |last| last.end().saturating_add(1));
                    Some(first..=u64::MAX)
                }
                result => result?,
            };
            if let Some(range) = failure {
                self.update(range).map_err(Self::io_error)?;
                files::remove_reporting(&path)?;
            }
        }
        Ok(())
    }

    fn update(&self, range: RangeInclusive<u64>) -> Result<(), JournalError> {
        let pending = self.path(PENDING);
        let (mut first, mut through) = range.into_inner();
        if let Some(old) = self.read().at("read_metrics_marker", &pending)? {
            first = first.min(*old.start());
            through = through.max(*old.end());
        }
        self.replace(&pending, first, through)
    }

    // Active cursors already deduplicate by sequence. Before eviction save
    // the terminal boundary with the run (so deletion reclaims it), outside
    // the pending index. If ack fails, pending's earlier start still wins.
    pub fn remember_terminal(&self, meta: &Utf8Path, seq: u64) -> io::Result<()> {
        self.replace(&meta.join(TERMINAL), seq, seq)
            .map_err(Self::io_error)
    }

    fn io_error(error: JournalError) -> io::Error {
        match error {
            JournalError::Io(io) => io,
            other => io::Error::other(other),
        }
    }

    fn replace(&self, pending: &Utf8Path, first: u64, through: u64) -> Result<(), JournalError> {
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
            fs::rename(&staged, pending).at("rename_metrics_marker", pending)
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

    /// Remove all marker slots for a deleted run. A missing index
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
        marker
            .clear_staged()
            .and(marker.acknowledge())
            .and(files::remove_reporting(&marker.path(FAILED)))
    }
}

pub(super) enum WriteGuard<'a> {
    Unindexed,
    Shared(File),
    Indexed(Option<Marker>, &'a Utf8Path, &'a Utf8Path),
}

impl<'a> WriteGuard<'a> {
    /// Acquire before stamping a relevant event, inside its journal lock.
    /// Standalone journals outside the run-store layout have no exporter.
    pub(super) fn acquire(path: &'a Utf8Path, id: &str) -> Self {
        let Some(meta) = path.parent().filter(|p| p.file_name() == Some("meta")) else {
            return Self::Unindexed;
        };
        let Some(run) = meta.parent().filter(|p| p.file_name() == Some(id)) else {
            return Self::Unindexed;
        };
        let Some(root) = run
            .parent()
            .filter(|_| valid_id(id) && path.file_name() == Some("journal.jsonl"))
        else {
            return Self::Unindexed;
        };
        Self::try_acquire(root, id, meta).unwrap_or_else(|error| {
            report_failure(
                "otlp_metrics_acquire_failed",
                "acquire_metrics_guard",
                Utf8Path::new(LOCK),
                &error,
            );
            Self::Indexed(None, root, meta)
        })
    }

    fn try_acquire(root: &'a Utf8Path, id: &str, meta: &'a Utf8Path) -> Result<Self, JournalError> {
        // Diagnostic objects are store-relative; never log the store root.
        let lock = Utf8Path::new(LOCK);
        let file = open_lease_file(&root.join(lock)).at("open_metrics_lock", lock)?;
        match file.try_lock_shared() {
            Ok(()) => Ok(Self::Shared(file)),
            Err(TryLockError::WouldBlock) => Ok(Self::Indexed(
                Some(
                    Marker::new(root, id)
                        .at("check_metrics_directory", Utf8Path::new(DIRECTORY))?,
                ),
                root,
                meta,
            )),
            Err(TryLockError::Error(error)) => Err(error).at("lock_metrics_store", lock),
        }
    }

    /// Keep a create-only run-local slot when the store index is unavailable.
    /// No indexing failure may veto the authoritative journal append.
    pub(super) fn before_append(&self, seq: u64) {
        let Self::Indexed(marker, root, meta) = self else {
            return;
        };
        if let Some(marker) = marker {
            let Err(error) = marker.update(seq..=seq) else {
                return;
            };
            report_failure(
                "otlp_metrics_marker_update_failed",
                "update_metrics_marker",
                &marker.0,
                &error,
            );
            let Err(error) = Marker::record_failure(&marker.path(FAILED), seq) else {
                return;
            };
            report_failure(
                "otlp_metrics_failure_record_failed",
                "record_metrics_failure",
                &marker.0,
                &error,
            );
        }
        // Hold the signal lock through slot
        // creation so no sweep can start between the wakeup and the record.
        let signal = raise_recovery(root);
        if let Err(error) = &signal {
            report_failure(
                "otlp_metrics_recovery_signal_failed",
                "raise_metrics_recovery",
                Utf8Path::new(RECOVERY),
                error,
            );
        }
        // If the primary signal is temporarily unavailable, publish a second
        // generation before the run-local fallback. Holding its lock through
        // the record prevents an in-flight sweep from clearing this request.
        let retry = if signal.is_err() {
            match raise_recovery_retry(root) {
                Ok(file) => Some(file),
                Err(error) => {
                    report_failure(
                        "otlp_metrics_recovery_retry_signal_failed",
                        "raise_metrics_recovery_retry",
                        Utf8Path::new(RECOVERY_RETRY),
                        &error,
                    );
                    None
                }
            }
        } else {
            None
        };
        let path = meta.join(FALLBACK);
        if let Err(error) = Marker::record_failure(&path, seq) {
            report_failure(
                "otlp_metrics_fallback_record_failed",
                "record_metrics_fallback",
                &path,
                &error,
            );
        }
        drop(retry);
        drop(signal);
    }
}

fn report_failure(
    diagnostic_code: &'static str,
    operation: &'static str,
    path: &Utf8Path,
    error: &JournalError,
) {
    if let JournalError::Io(io) = error
        && let Some(context) = JournalIo::context(io)
    {
        // Never stringify arbitrary/custom source text: custom payloads
        // (for example NonPlainDirectory) embed the full store path. Only
        // a direct OS error has a fixed strerror display safe to log.
        if context.source.raw_os_error().is_some() {
            tracing::warn!(
                diagnostic_code,
                operation = context.operation,
                object = %policy::sanitize_diagnostic_value(context.path.as_str()),
                failure_kind = ?io.kind(),
                os_code = ?context.source.raw_os_error(),
                cause = %context.source,
                "OTLP metrics indexing failed; journal append continues"
            );
        } else if context
            .source
            .get_ref()
            .is_some_and(|source| source.downcast_ref::<NonPlainDirectory>().is_some())
        {
            tracing::warn!(
                diagnostic_code,
                operation = context.operation,
                object = %policy::sanitize_diagnostic_value(context.path.as_str()),
                failure_kind = ?io.kind(),
                os_code = ?context.source.raw_os_error(),
                cause = "not_plain_directory",
                "OTLP metrics indexing failed; journal append continues"
            );
        } else {
            let cause = error.failure_kind();
            tracing::warn!(
                diagnostic_code,
                operation = context.operation,
                object = %policy::sanitize_diagnostic_value(context.path.as_str()),
                failure_kind = ?io.kind(),
                os_code = ?context.source.raw_os_error(),
                cause = cause,
                "OTLP metrics indexing failed; journal append continues"
            );
        }
    } else {
        tracing::warn!(
            diagnostic_code,
            operation,
            object = %policy::sanitize_diagnostic_value(path.as_str()),
            failure_kind = error.failure_kind(),
            os_code = ?error.os_code(),
            "OTLP metrics indexing failed; journal append continues"
        );
    }
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        if let Self::Shared(file) = self {
            // A fork can retain the descriptor until exec.
            let _ = file.unlock();
        }
    }
}

#[test]
fn concurrent_metrics_initializers_publish_one_raised_signal() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("qcg-init-{}", uuid::Uuid::now_v7()));
    fs::create_dir(&root).unwrap();
    let signal = root.join(RECOVERY);
    let staged = root.join(RECOVERY_STAGE);
    File::create_new(&staged).unwrap();
    let start = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                start.wait();
                initialize_recovery(&root, &signal).unwrap();
            });
        }
    });
    // Both stopped after publication, before cleanup.
    assert_eq!(fs::read(&signal).unwrap(), [0]);
    assert!(staged.exists());
    assert!(RecoverySweep::begin(&root).unwrap().is_some());
    assert!(!staged.exists());
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn recovery_retry_generation_invalidates_and_then_clears_sweeps() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("qcg-retry-{}", uuid::Uuid::now_v7()));
    fs::create_dir(&root).unwrap();
    fs::write(root.join(RECOVERY), []).unwrap();

    drop(raise_recovery_retry(&root).unwrap());
    let sweep = RecoverySweep::begin(&root).unwrap().unwrap();
    drop(raise_recovery_retry(&root).unwrap());
    assert!(!sweep.finish(&root, false).unwrap());

    let sweep = RecoverySweep::begin(&root).unwrap().unwrap();
    assert!(sweep.finish(&root, false).unwrap());
    assert!(RecoverySweep::begin(&root).unwrap().is_none());
    assert_eq!(fs::metadata(root.join(RECOVERY)).unwrap().len(), 0);
    assert_eq!(fs::metadata(root.join(RECOVERY_RETRY)).unwrap().len(), 0);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn metrics_report_failure_hides_store_path_in_cause() {
    let secret = format!("SENTINEL_SECRET_{}", uuid::Uuid::now_v7().simple());
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!(
            "qcg-metrics-cause-{}-token={secret}",
            uuid::Uuid::now_v7().simple()
        ));
    fs::create_dir(&root).unwrap();
    // A regular file blocks the index directory so Marker::new fails with
    // the real path-bearing NonPlainDirectory source.
    fs::write(root.join(DIRECTORY), b"block").unwrap();
    let error = match Marker::new(&root, "runabc123")
        .at("check_metrics_directory", Utf8Path::new(DIRECTORY))
    {
        Ok(_) => panic!("blocking file must make Marker::new fail"),
        Err(error) => error,
    };
    // Prove the fixture really carries the store path in its display.
    assert!(
        error.to_string().contains(root.as_str()),
        "fixture must carry the store path: {error}"
    );
    let logs = crate::test_support::capture_warns(|| {
        report_failure(
            "otlp_metrics_acquire_failed",
            "acquire_metrics_guard",
            Utf8Path::new(LOCK),
            &error,
        );
    });
    assert!(
        logs.contains("otlp_metrics_acquire_failed"),
        "diagnostic code must stay: {logs}"
    );
    assert!(
        logs.contains("check_metrics_directory"),
        "context operation must stay: {logs}"
    );
    assert!(
        logs.contains(DIRECTORY),
        "store-relative object must stay: {logs}"
    );
    assert!(
        logs.contains("failure_kind"),
        "failure_kind must stay: {logs}"
    );
    assert!(logs.contains("os_code"), "os_code must stay: {logs}");
    assert!(logs.contains("cause"), "cause field must stay: {logs}");
    assert!(
        logs.contains("not_plain_directory"),
        "custom source must map to a safe static cause: {logs}"
    );
    assert!(
        !logs.contains("SENTINEL_SECRET"),
        "credential text must never reach the log: {logs}"
    );
    assert!(
        !logs.contains(&secret),
        "planted secret value must never reach the log: {logs}"
    );
    assert!(
        !logs.contains("is not a plain directory"),
        "path-bearing source display must never reach the log: {logs}"
    );
    assert!(
        !logs.contains(root.as_str()),
        "full store path must never reach the log: {logs}"
    );
    // A direct OS error keeps its human-readable strerror cause.
    let os_error = match Err::<(), _>(io::Error::from_raw_os_error(13))
        .at("probe_os_cause", Utf8Path::new("probe"))
    {
        Ok(_) => panic!("probe must fail"),
        Err(error) => error,
    };
    let os_logs = crate::test_support::capture_warns(|| {
        report_failure(
            "otlp_metrics_acquire_failed",
            "probe_os_cause",
            Utf8Path::new("probe"),
            &os_error,
        );
    });
    assert!(
        os_logs.contains("cause"),
        "os cause field must stay: {os_logs}"
    );
    assert!(
        os_logs.contains("Permission denied") || os_logs.contains("os error 13"),
        "direct OS error cause must stay human-readable: {os_logs}"
    );
    fs::remove_dir_all(&root).unwrap();
}
