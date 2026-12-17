//! Incremental, bounded merge of the durable and observation journals.
use crate::{LocalService, ServiceError, read_store::ReadStore, run_meta_dir};
use api::{ApiError, RunEvent};
use camino::Utf8Path;
use engine::metrics_index as index;
use serde_json::Value;
use std::{
    fs::{self, File, ReadDir},
    io::{BufRead, BufReader, Read, Seek},
    sync::Arc,
};

pub const EVENT_BATCH_COUNT: usize = 256;
pub const EVENT_BATCH_BYTES: usize = 4 * 1024 * 1024;
#[derive(Debug, Clone, Default)]
pub struct EventCursor {
    offsets: [u64; 2],
    counts: [usize; 2],
    last_seq: u64,
    stream_seq: [u64; 2],
    identities: [Option<(u64, u64)>; 2],
}
pub struct EventBatch {
    pub events: Vec<Value>,
    pub cursor: EventCursor,
    pub exhausted: bool,
    /// The metrics marker covers an open-ended recovery, not a normal page.
    pub recovering_metrics: bool,
}

/// Only the indexed metrics reader may disregard malformed route timing.
fn validate_metrics_event(event: &mut Value) -> Result<(), String> {
    if event["t"].as_str().is_some_and(api::is_llm_route_event)
        && let Some(inference) = event.get_mut("inference").and_then(Value::as_object_mut)
    {
        let invalid_start = !inference.get("started_at").is_some_and(Value::is_string);
        let invalid_duration = inference
            .get("duration_ns")
            .is_some_and(|value| !value.is_null() && value.as_u64().is_none());
        // Substitute only for strict validation. The projection receives the original
        // event, so a placeholder cannot become a duration or a trace timestamp.
        let originals = [
            ("started_at", invalid_start, Value::String(String::new())),
            ("duration_ns", invalid_duration, Value::Null),
        ]
        .map(|(key, invalid, replacement)| {
            invalid.then(|| (key, inference.insert(key.into(), replacement)))
        });
        let result = RunEvent::from_flat(event).map(drop);
        for (key, original) in originals.into_iter().flatten() {
            let inference = event["inference"].as_object_mut().unwrap();
            if let Some(original) = original {
                inference.insert(key.into(), original);
            } else {
                inference.remove(key);
            }
        }
        result
    } else {
        RunEvent::from_flat(event).map(drop)
    }
}

impl EventCursor {
    #[cfg(test)]
    fn read(&self, directory: &Utf8Path) -> Result<EventBatch, ServiceError> {
        self.read_with_limits(directory, engine::JournalLimits::default().into())
    }
    pub(crate) fn read_with_limits(
        &self,
        directory: &Utf8Path,
        limits: engine::RunReadBounds,
    ) -> Result<EventBatch, ServiceError> {
        self.read_boundary(directory, limits, None, |_, _, error| error)
    }

    fn read_boundary<E>(
        &self,
        directory: &Utf8Path,
        limits: engine::RunReadBounds,
        through_locked: Option<u64>,
        at: impl Fn(&'static str, &Utf8Path, ServiceError) -> E,
    ) -> Result<EventBatch, E> {
        let meta = run_meta_dir(directory);
        let mut cursor = self.clone();
        let paths = [meta.join("journal.jsonl"), meta.join("audit.jsonl")];
        let limits = [limits.journal, limits.audit()];
        // Ordinary readers pin both file boundaries, then parse outside the
        // lock. Metrics already holds the lock through parsing and ack.
        let guard = through_locked
            .is_none()
            .then(|| engine::acquire_journal_read_lock(&paths[0]))
            .transpose()
            .map_err(|e| {
                at(
                    "lock_journal",
                    &engine::journal_lock_path(&paths[0]),
                    e.into(),
                )
            })?;
        let mut readers = Vec::new();
        for (index, path) in paths.iter().enumerate() {
            let file = match File::open(path) {
                Ok(file) => Some(file),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound && index == 1 => None,
                Err(error) => return Err(at("open_stream", path, error.into())),
            };
            readers.push(if let Some(mut file) = file {
                let metadata = file
                    .metadata()
                    .map_err(|e| at("stream_metadata", path, e.into()))?;
                let size = metadata.len();
                #[cfg(unix)]
                let identity = {
                    use std::os::unix::fs::MetadataExt;
                    (metadata.dev(), metadata.ino())
                };
                #[cfg(not(unix))]
                let identity = (0, 0);
                if cursor.identities[index].is_some_and(|prior| prior != identity)
                    || size < cursor.offsets[index]
                {
                    cursor.offsets[index] = 0;
                    cursor.counts[index] = 0;
                    cursor.stream_seq[index] = 0;
                }
                cursor.identities[index] = Some(identity);
                let limit = limits[index].max_total_bytes.unwrap_or(usize::MAX);
                if size > limit as u64 {
                    return Err(at(
                        "stream_byte_limit",
                        path,
                        ServiceError::Invalid(format!("{path} exceeds byte limit")),
                    ));
                }
                file.seek(std::io::SeekFrom::Start(cursor.offsets[index]))
                    .map_err(|e| at("seek_stream", path, e.into()))?;
                Some(BufReader::new(file.take(size - cursor.offsets[index])))
            } else {
                None
            });
            #[cfg(test)]
            if index == 0 {
                tests::between_boundary_captures();
            }
        }
        drop(guard);
        let max_event = limits.map(|limit| limit.max_event_bytes.unwrap_or(usize::MAX));
        let mut next = |index: usize| -> Result<Option<(Value, usize)>, E> {
            let reader = &mut readers[index];
            let max_event = max_event[index];
            let path = &paths[index];
            let Some(reader) = reader else {
                return Ok(None);
            };
            let mut line = Vec::new();
            let bytes = reader
                .take(max_event.saturating_add(2) as u64)
                .read_until(b'\n', &mut line)
                .map_err(|e| at("read_stream", path, e.into()))?;
            if bytes > max_event.saturating_add(1) {
                return Err(at(
                    "event_byte_limit",
                    path,
                    ServiceError::Invalid("journal event exceeds byte limit".into()),
                ));
            }
            if bytes == 0 || line.last() != Some(&b'\n') {
                return Ok(None);
            }
            let mut value: Value =
                serde_json::from_slice(&line).map_err(|e| at("parse_event", path, e.into()))?;
            if through_locked.is_some() {
                validate_metrics_event(&mut value)
            } else {
                RunEvent::from_flat(&value).map(drop)
            }
            .map_err(|e| at("validate_event", path, ServiceError::Invalid(e)))?;
            Ok(Some((value, bytes)))
        };
        let mut heads = [next(0)?, next(1)?];
        let mut events = Vec::new();
        let mut bytes = 0;
        let mut count = 0;
        while heads.iter().any(Option::is_some) {
            let index = match (&heads[0], &heads[1]) {
                (Some((a, _)), Some((b, _))) => {
                    let a = a["seq"].as_u64().unwrap();
                    let b = b["seq"].as_u64().unwrap();
                    if a == b {
                        return Err(at(
                            "merge_streams",
                            &meta,
                            ServiceError::Invalid(
                                "durable and audit events have duplicate seq".into(),
                            ),
                        ));
                    }
                    usize::from(b < a)
                }
                (Some(_), None) => 0,
                _ => 1,
            };
            let (value, size) = heads[index].take().unwrap();
            let seq = value["seq"].as_u64().unwrap();
            if through_locked.is_some_and(|through| seq > through) {
                heads = [None, None];
                break;
            }
            if count > 0 && (count >= EVENT_BATCH_COUNT || bytes + size > EVENT_BATCH_BYTES) {
                heads[index] = Some((value, size));
                break;
            }
            cursor.offsets[index] += size as u64;
            cursor.counts[index] += 1;
            if cursor.counts[index] > limits[index].max_event_count.unwrap_or(usize::MAX) {
                return Err(at(
                    "event_count_limit",
                    &paths[index],
                    ServiceError::Invalid("journal exceeds event count limit".into()),
                ));
            }
            if seq <= cursor.stream_seq[index] {
                return Err(at(
                    "validate_sequence",
                    &paths[index],
                    ServiceError::Invalid("journal seq is not strictly increasing".into()),
                ));
            }
            cursor.stream_seq[index] = seq;
            bytes += size;
            count += 1;
            if seq > cursor.last_seq {
                cursor.last_seq = seq;
                events.push(value);
            }
            if through_locked == Some(seq) {
                heads = [None, None];
                break;
            }
            heads[index] = next(index)?;
        }
        Ok(EventBatch {
            events,
            cursor,
            exhausted: heads.iter().all(Option::is_none),
            recovering_metrics: through_locked == Some(u64::MAX),
        })
    }
}
/// Independent pages keep both discovery paths moving even under index churn.
#[derive(Default)]
pub struct MetricsPendingRuns {
    index: Option<ReadDir>,
    runs: Option<ReadDir>,
    sweep: Option<index::RecoverySweep>,
    found: bool,
    incomplete: bool,
}

impl MetricsPendingRuns {
    pub fn recovery_incomplete(&self) -> bool {
        self.incomplete
    }
}

const METRICS_PENDING_BATCH: usize = 32;

fn run_exists(directory: &Utf8Path) -> Result<bool, ServiceError> {
    match index::require_directory(directory) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

// Keep the store-relative object and typed failure until back on the
// exporter task, before ServiceError is flattened into an API response.
enum MetricsFailure {
    At(&'static str, String, ServiceError),
    AdmissionBusy(String),
}
use MetricsFailure::At;

impl From<ServiceError> for MetricsFailure {
    fn from(error: ServiceError) -> Self {
        At("scan_directory", index::DIRECTORY.into(), error)
    }
}

impl MetricsFailure {
    fn report(self, run: Option<&str>) -> ApiError {
        let (step, object, error, (cause, failure_kind, os_code)) = match self {
            Self::AdmissionBusy(object) => (
                "lock_admission",
                object,
                ServiceError::Invalid("OTLP metrics run admission is busy; retry".into()),
                ("busy", None, None),
            ),
            At(step, object, error) => {
                let fields = match &error {
                    ServiceError::Io(io)
                        if io
                            .get_ref()
                            .is_some_and(|e| e.is::<index::NonPlainDirectory>()) =>
                    {
                        ("not_plain_directory", None, None)
                    }
                    _ => error.diagnostic_fields(),
                };
                (step, object, error, fields)
            }
        };
        let (diagnostic_code, operation) = match run {
            Some(_) => ("otlp_metrics_run_read_error", "read_metrics_events"),
            None => ("otlp_metrics_index_read_error", "read_metrics_index"),
        };
        tracing::warn!(
            diagnostic_code, operation, step,
            run_id = run.map(policy::sanitize_diagnostic_value),
            object = %policy::sanitize_diagnostic_value(&object),
            cause, failure_kind = ?failure_kind, os_code = ?os_code,
            "OTLP metrics read failed; export skipped until retry"
        );
        error.into()
    }
}

type IndexPage = (MetricsPendingRuns, Vec<String>, Vec<String>);

fn scan_page(
    root: &Utf8Path,
    directory: &str,
    cursor: &mut Option<ReadDir>,
    mut visit: impl FnMut(fs::DirEntry) -> Result<(), MetricsFailure>,
) -> Result<(), MetricsFailure> {
    let scan_error = |e: std::io::Error| At("scan_directory", directory.into(), e.into());
    if cursor.is_none() {
        *cursor = Some(fs::read_dir(root.join(directory)).map_err(scan_error)?);
    }
    for _ in 0..METRICS_PENDING_BATCH {
        let Some(entry) = cursor.as_mut().and_then(Iterator::next) else {
            *cursor = None;
            break;
        };
        visit(entry.map_err(scan_error)?)?;
    }
    Ok(())
}

fn scan_index(
    root: &Utf8Path,
    mut prior: MetricsPendingRuns,
    active: Vec<String>,
) -> Result<IndexPage, MetricsFailure> {
    let directory = root.join(index::DIRECTORY);
    index::require_directory(&directory).map_err(ServiceError::from)?;
    let mut pending = std::collections::BTreeSet::new();
    scan_page(root, index::DIRECTORY, &mut prior.index, |entry| {
        let name = entry.file_name();
        let name = name.to_str().ok_or_else(|| {
            At(
                "non_utf8_entry",
                format!("{}/{}", index::DIRECTORY, name.to_string_lossy()),
                ServiceError::Invalid("non-UTF-8 OTLP metrics index entry".into()),
            )
        })?;
        let id = index::entry_id(name).map_err(|error| {
            At(
                "invalid_entry_name",
                format!("{}/{name}", index::DIRECTORY),
                error.into(),
            )
        })?;
        pending.insert(id.to_owned());
        Ok(())
    })?;
    let signal_error =
        |e: std::io::Error| At("check_metrics_recovery", index::RECOVERY.into(), e.into());
    if prior.sweep.is_none() {
        prior.sweep = index::RecoverySweep::begin(root).map_err(signal_error)?;
        prior.found = false;
    }
    prior.incomplete = false;
    if let Some(sweep) = prior.sweep.take() {
        // Probe only metadata. The journal-locked read rechecks the slot and
        // handles concurrent consolidation or deletion exactly like an index hit.
        scan_page(root, ".", &mut prior.runs, |entry| {
            let name = entry.file_name();
            let Some(id) = name.to_str().filter(|id| {
                !crate::run_dirs::is_store_coordination_name(id)
                    && policy::is_safe_path_component(id)
            }) else {
                return Ok(());
            };
            #[cfg(test)]
            tests::LAST_PROBE.set(Some(id.to_owned()));
            let meta = run_meta_dir(&root.join(id));
            let probe = || -> std::io::Result<bool> {
                if !entry.file_type()?.is_dir() || !fs::symlink_metadata(&meta)?.is_dir() {
                    return Ok(false);
                }
                fs::symlink_metadata(meta.join(index::FALLBACK))?;
                Ok(true)
            };
            match probe() {
                Ok(true) => {
                    prior.found = true;
                    pending.insert(id.to_owned());
                }
                Ok(false) => (),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => return Err(At("probe_fallback", id.into(), e.into())),
            }
            Ok(())
        })?;
        if prior.runs.is_some() {
            prior.sweep = Some(sweep);
            prior.incomplete = true;
        } else {
            prior.incomplete = !sweep.finish(root, prior.found).map_err(signal_error)?;
        }
    }
    let mut deleted = Vec::new();
    for id in active {
        if !policy::is_safe_path_component(&id) {
            return Err(At(
                "invalid_active_id",
                index::DIRECTORY.into(),
                ServiceError::Invalid("invalid active metrics run ID".into()),
            ));
        }
        if !run_exists(&root.join(&id))
            .map_err(|error| At("check_active_run", id.clone(), error))?
        {
            deleted.push(id);
        }
    }
    Ok((prior, pending.into_iter().collect(), deleted))
}

fn read_pending(
    root: &Utf8Path,
    id: &str,
    cursor: EventCursor,
    _lease: Arc<index::Lease>,
) -> Result<Option<(EventBatch, u64)>, MetricsFailure> {
    use crate::run_dirs;
    // Detached blocking work must retain the lease through acknowledgement.
    let marker = index::Marker::new(root, id)
        .map_err(|e| At("open_index", index::DIRECTORY.into(), e.into()))?;
    let directory = root.join(id);
    let shard = || {
        format!(
            "{}/{}",
            run_dirs::ADMISSION_SHARDS,
            run_dirs::shard_name(id)
        )
    };
    // Admission/retention share this stable shard. Without it, deletion
    // and recreation could split the journal lock across two inodes.
    let _admission = run_dirs::try_lock_run_admission(&directory)
        .map_err(|e| At("lock_admission", shard(), e))?
        .ok_or_else(|| MetricsFailure::AdmissionBusy(shard()))?;
    let pending = |step, error: std::io::Error| {
        At(
            step,
            format!("{}/{id}.pending", index::DIRECTORY),
            error.into(),
        )
    };
    let meta = run_meta_dir(&directory);
    let read_marker = || {
        marker.clear_staged().map_err(|e| {
            At(
                "clear_staged",
                format!("{}/{id}.staged", index::DIRECTORY),
                e.into(),
            )
        })?;
        marker.recover(&meta).map_err(|e| {
            At(
                "recover_marker",
                format!("{}/{id}.failed", index::DIRECTORY),
                e.into(),
            )
        })?;
        marker.read().map_err(|e| pending("read_marker", e))
    };
    let acknowledge = || marker.acknowledge().map_err(|e| pending("acknowledge", e));
    if !run_exists(&directory).map_err(|e| At("check_run", id.into(), e))? {
        // No writer can publish for this absent run while the shard is held.
        read_marker()?;
        acknowledge()?;
        return Ok(None);
    }
    let journal = meta.join("journal.jsonl");
    let lock = engine::journal_lock_path(&journal);
    let at = |step, path: &Utf8Path, error| {
        At(
            step,
            path.strip_prefix(root).unwrap().as_str().replace('\\', "/"),
            error,
        )
    };
    let invalid_lock =
        || ServiceError::Invalid(format!("invalid journal lock for OTLP metrics run {id}"));
    if run_dirs::fork_admission_pending(&directory)
        .map_err(|e| at("check_fork_admission", &meta, e))?
    {
        return Err(at("fork_admission_pending", &meta, invalid_lock()));
    }
    if !run_dirs::is_regular_file(&lock).map_err(|e| at("check_journal_lock", &lock, e))? {
        return Err(at("invalid_journal_lock", &lock, invalid_lock()));
    }
    let _journal = engine::acquire_journal_read_lock(&journal)
        .map_err(|e| at("lock_journal", &lock, e.into()))?;
    let Some(range) = read_marker()? else {
        return Ok(None);
    };
    if !run_dirs::is_regular_file(&journal).map_err(|e| at("check_journal", &journal, e))? {
        return Err(at(
            "invalid_journal",
            &journal,
            ServiceError::Invalid(format!("invalid journal for OTLP metrics run {id}")),
        ));
    }
    let audit = meta.join("audit.jsonl");
    match fs::symlink_metadata(&audit) {
        Ok(info) if info.is_file() => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(at("check_audit", &audit, error.into())),
        Ok(_) => {
            return Err(at(
                "invalid_audit",
                &audit,
                ServiceError::Invalid(format!("{audit} is not a plain file")),
            ));
        }
    }
    let limits = ReadStore::resolve_bounds(&directory)
        .map_err(|e| at("resolve_journal_limits", &meta, e))?;
    let mut batch = cursor.read_boundary(&directory, limits, Some(*range.end()), at)?;
    batch.events.retain(|event| {
        range.contains(&event["seq"].as_u64().unwrap())
            && index::relevant(event["t"].as_str().unwrap())
    });
    let observed_at =
        index::Lease::now().map_err(|e| At("observation_time", id.into(), e.into()))?;
    // A terminal may end the relevant stream before the last page of
    // unrelated records. Save its sequence while pending still covers it.
    if let Some(event) = batch.events.last()
        && api::is_terminal_event_kind(event["t"].as_str().unwrap())
    {
        marker
            .remember_terminal(&meta, event["seq"].as_u64().unwrap())
            .map_err(|e| at("remember_terminal", &meta, e.into()))?;
    }
    if batch.exhausted {
        // Either reached the high water, or proved the remaining
        // append never committed by reading both streams to their
        // complete-line boundaries while no writer can proceed.
        acknowledge()?;
    }
    Ok(Some((batch, observed_at)))
}

impl LocalService {
    pub async fn pending_metrics_runs(
        &self,
        traversal: &mut MetricsPendingRuns,
        active: Vec<String>,
    ) -> Result<(Vec<String>, Vec<String>), ApiError> {
        let root = self.inner.runs_dir.clone();
        let prior = std::mem::take(traversal);
        let (next, pending, deleted) = self
            .blocking_work(move || Ok(scan_index(&root, prior, active)))
            .await
            .map_err(MetricsFailure::from)
            .flatten()
            .map_err(|failure| failure.report(None))?;
        *traversal = next;
        Ok((pending, deleted))
    }

    pub async fn read_pending_metrics_events(
        &self,
        id: &str,
        cursor: EventCursor,
        lease: Arc<index::Lease>,
    ) -> Result<Option<(EventBatch, u64)>, ApiError> {
        let root = self.inner.runs_dir.clone();
        let run = id.to_owned();
        self.blocking_work(move || Ok(read_pending(&root, &run, cursor, lease)))
            .await
            .map_err(|error| At("blocking_work", id.into(), error))
            .flatten()
            .map_err(|failure| failure.report(Some(id)))
    }

    /// Export enumerates without folding; read_event_batch isolates damaged journals.
    pub async fn observable_run_ids(&self) -> Result<Vec<String>, ApiError> {
        let root = self.inner.runs_dir.clone();
        let cap = self.inner.deployment_policy.max_directory_scan_entries;
        self.blocking_read(move || {
            let mut ids = Vec::new();
            let mut scanned = 0;
            if !root.exists() {
                return Ok(ids);
            }
            for entry in std::fs::read_dir(&root)? {
                let entry = entry?;
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                if crate::run_dirs::is_store_coordination_name(&name) {
                    continue;
                }
                scanned += 1;
                if scanned > cap {
                    return Err(ServiceError::Invalid(
                        "run directory scan limit exceeded".into(),
                    ));
                }
                if entry.file_type()?.is_dir() && policy::is_safe_path_component(&name) {
                    ids.push(name);
                }
            }
            ids.sort();
            Ok(ids)
        })
        .await
    }
    pub(crate) async fn prepare_replay(
        &self,
        directory: camino::Utf8PathBuf,
        after: u64,
    ) -> Result<Option<(u64, u64, bool, engine::RunReadBounds)>, ApiError> {
        let store = self.inner.read_store.clone();
        self.blocking_read(move || {
            // Open before requiring an identity: an absent journal has no
            // tail, whereas an existing pre-sidecar journal is invalid.
            let view = match store.read(&directory) {
                Err(ServiceError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(None);
                }
                result => result?,
            };
            let meta = run_meta_dir(&directory);
            let durable = engine::read_last_seq_from_file_tail(
                &meta.join("journal.jsonl"),
                view.bounds.journal,
            )
            .map_err(ServiceError::invalid)?;
            let audit = engine::read_last_seq_from_file_tail(
                &meta.join("audit.jsonl"),
                view.bounds.audit(),
            )
            .map_err(ServiceError::invalid)?;
            let last = durable.max(audit);
            let cursor = if after > last { 0 } else { after };
            Ok(Some((
                last,
                cursor,
                view.state.terminal.is_some(),
                view.bounds,
            )))
        })
        .await
    }
    /// Bounded history-only replay, including during server drain. No live
    /// poller or background writer is started.
    pub async fn history_events(
        &self,
        id: &str,
        after: u64,
    ) -> Result<
        (
            futures_util::stream::BoxStream<'static, RunEvent>,
            bool,
            u64,
        ),
        ApiError,
    > {
        let directory = self.run_dir_for(id).await?;
        let Some((last, cursor, settled, limits)) =
            self.prepare_replay(directory.clone(), after).await?
        else {
            return Ok((Box::pin(futures_util::stream::empty()), false, 0));
        };
        Ok((
            self.replay_stream(
                directory,
                cursor,
                last,
                limits,
                std::sync::Arc::new(std::sync::atomic::AtomicBool::new(settled)),
            ),
            settled,
            last,
        ))
    }
    pub(crate) fn replay_stream(
        &self,
        directory: camino::Utf8PathBuf,
        after: u64,
        through: u64,
        limits: engine::RunReadBounds,
        settled: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> futures_util::stream::BoxStream<'static, RunEvent> {
        use futures_util::StreamExt;
        let service = self.clone();
        let id = directory.file_name().unwrap_or("unknown").to_string();
        futures_util::stream::unfold(
            (
                EventCursor::default(),
                std::collections::VecDeque::new(),
                false,
                after,
            ),
            move |(mut cursor, mut pending, mut done, mut delivered)| {
                let service = service.clone();
                let directory = directory.clone();
                let id = id.clone();
                let settled = settled.clone();
                async move {
                    loop {
                        if let Some(event) = pending.pop_front() {
                            let event: RunEvent = event;
                            if api::is_terminal_event_kind(&event.kind) {
                                settled.store(true, std::sync::atomic::Ordering::Relaxed);
                            } else if matches!(
                                event.kind.as_str(),
                                "run_queued" | "run_started" | "run_resumed"
                            ) {
                                settled.store(false, std::sync::atomic::Ordering::Relaxed);
                            }
                            delivered = event.seq;
                            return Some((event, (cursor, pending, done, delivered)));
                        }
                        if done {
                            return None;
                        }
                        let current = cursor.clone();
                        let path = directory.clone();
                        match service
                            .blocking_read(move || current.read_with_limits(&path, limits))
                            .await
                        {
                            Ok(batch) => {
                                done = batch.exhausted
                                    || batch.events.iter().any(|event| {
                                        event["seq"].as_u64().is_some_and(|seq| seq > through)
                                    });
                                cursor = batch.cursor;
                                for value in batch.events {
                                    let seq = value["seq"].as_u64().unwrap();
                                    if seq > after && seq <= through {
                                        pending.push_back(
                                            RunEvent::from_flat(&value)
                                                .expect("batch already type-checked"),
                                        );
                                    }
                                }
                            }
                            Err(error) => {
                                done = true;
                                settled.store(true, std::sync::atomic::Ordering::Relaxed);
                                pending.push_back(crate::summaries::stream_error_event(
                                    &id,
                                    delivered,
                                    error.to_string(),
                                ));
                            }
                        }
                    }
                }
            },
        )
        .boxed()
    }

    pub async fn read_event_batch(
        &self,
        id: &str,
        cursor: EventCursor,
    ) -> Result<EventBatch, ApiError> {
        let directory = self.run_dir_for(id).await?;
        self.blocking_read(move || {
            let limits = match ReadStore::resolve_bounds(&directory) {
                Ok(limits) => limits,
                Err(error) => match File::open(run_meta_dir(&directory).join("journal.jsonl")) {
                    Err(io) if io.kind() == std::io::ErrorKind::NotFound => {
                        return Ok(EventBatch {
                            events: Vec::new(),
                            cursor,
                            exhausted: true,
                            recovering_metrics: false,
                        });
                    }
                    Err(io) => return Err(io.into()),
                    Ok(_) => return Err(error),
                },
            };
            cursor.read_with_limits(&directory, limits)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use camino::Utf8PathBuf;
    thread_local! {
        pub(super) static LAST_PROBE: std::cell::Cell<Option<String>> = const { std::cell::Cell::new(None) };
        static CAPTURE_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    }
    pub(super) fn between_boundary_captures() {
        if let Some(hook) = CAPTURE_HOOK.with_borrow_mut(Option::take) {
            hook();
        }
    }

    #[test]
    fn metrics_upgrade_probes_once_then_stays_idle() {
        for legacy in [false, true] {
            let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
                .unwrap()
                .join(format!("qcg-init-{}", uuid::Uuid::now_v7()));
            let meta = run_meta_dir(&root.join("run"));
            fs::create_dir_all(&meta).unwrap();
            let _lease = index::Lease::acquire(&root).unwrap();
            let fallback = meta.join(index::FALLBACK);
            if legacy {
                fs::write(&fallback, format!("1 {}\n", u64::MAX)).unwrap();
            }
            let signal = root.join(index::RECOVERY);
            fs::create_dir(&signal).unwrap();
            let page = || scan_index(&root, MetricsPendingRuns::default(), vec![]);
            assert!(matches!(page(), Err(At("check_metrics_recovery", _, _))));
            fs::remove_dir(&signal).unwrap();
            let staged = root.join(format!("{}.staged", index::RECOVERY));
            fs::write(&staged, []).unwrap(); // Interrupted before raising the slot.
            if legacy {
                assert_eq!(page().ok().unwrap().1, ["run"]);
                fs::remove_file(fallback).unwrap();
                assert_eq!(LAST_PROBE.take().as_deref(), Some("run"));
            }
            assert!(page().ok().unwrap().1.is_empty());
            assert_eq!(LAST_PROBE.take().as_deref(), Some("run"));
            assert!(!staged.exists());
            assert_eq!(fs::metadata(signal).unwrap().len(), 0);
            for _ in 0..3 {
                assert!(page().is_ok());
                assert_eq!(LAST_PROBE.take(), None);
            }
            fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn metrics_retry_sweep_clears_then_returns_to_idle() {
        let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("qcg-retry-page-{}", uuid::Uuid::now_v7()));
        for i in 0..2 * METRICS_PENDING_BATCH {
            fs::create_dir_all(run_meta_dir(&root.join(i.to_string()))).unwrap();
        }
        let _lease = index::Lease::acquire(&root).unwrap();
        fs::write(root.join(index::RECOVERY), []).unwrap();
        fs::write(root.join(index::RECOVERY_RETRY), [1; 16]).unwrap();
        LAST_PROBE.take();

        let page = |state| scan_index(&root, state, vec![]).ok().unwrap();
        let (mut state, _, _) = page(MetricsPendingRuns::default());
        assert!(state.recovery_incomplete());
        assert!(LAST_PROBE.take().is_some());
        while state.runs.is_some() {
            let (next, _, _) = page(state);
            state = next;
            LAST_PROBE.take();
        }
        assert!(!state.recovery_incomplete());
        assert_eq!(fs::metadata(root.join(index::RECOVERY)).unwrap().len(), 0);
        assert_eq!(
            fs::metadata(root.join(index::RECOVERY_RETRY))
                .unwrap()
                .len(),
            0
        );

        let (idle, _, _) = page(state);
        assert!(LAST_PROBE.take().is_none());
        assert!(!idle.recovery_incomplete());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn metrics_fallback_sweep_is_idle_until_signalled_and_rechecks_concurrent_writes() {
        let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("qcg-page-{}", uuid::Uuid::now_v7()));
        for i in 0..4 * METRICS_PENDING_BATCH {
            fs::create_dir_all(run_meta_dir(&root.join(i.to_string()))).unwrap();
        }
        let _lease = index::Lease::acquire(&root).unwrap();
        let page = |state| scan_index(&root, state, vec![]).ok().unwrap();
        // Degrade the index for a run already passed during initialization.
        // The upgrade sweep must not clear this wakeup.
        let signal = root.join(index::RECOVERY);
        let (mut state, _, _) = page(MetricsPendingRuns::default());
        assert!(state.recovery_incomplete());
        let id = LAST_PROBE.take().unwrap();
        let meta = run_meta_dir(&root.join(&id));
        let writer =
            engine::JournalWriter::create(&meta.join("journal.jsonl"), &id, false, None).unwrap();
        fs::remove_dir(root.join(index::DIRECTORY)).unwrap();
        writer
            .event(
                "run_interrupted",
                serde_json::json!({"reason":{"code":"interrupted","message":"test"}}),
            )
            .unwrap();
        fs::create_dir(root.join(index::DIRECTORY)).unwrap();
        for _ in 0..4 {
            let (next, ids, _) = page(state);
            assert!(ids.is_empty());
            assert!(next.recovery_incomplete());
            state = next;
        }
        assert!(state.runs.is_none());
        // Restart mid-recovery. The request survives losing the cursor.
        let (next, _, _) = page(state);
        assert!(next.runs.is_some());
        drop(next);
        state = MetricsPendingRuns::default();
        let mut discovered = vec![];
        for _ in 0..10 {
            let (next, ids, _) = page(state);
            if !ids.is_empty() {
                fs::remove_file(meta.join(index::FALLBACK)).unwrap();
                discovered.extend(ids);
            }
            state = next;
        }
        assert_eq!(discovered, [id]);
        assert!(!state.recovery_incomplete());
        assert_eq!(fs::metadata(signal).unwrap().len(), 0);
        LAST_PROBE.take();
        for _ in 0..3 {
            state = page(state).0;
            assert_eq!(LAST_PROBE.take(), None);
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn writer_cannot_split_cursor_snapshot() {
        // Cover both an absent audit file and an existing stream at capture time.
        for seed_audit in [false, true] {
            let directory = Utf8PathBuf::from_path_buf(std::env::temp_dir())
                .unwrap()
                .join(format!("qcg-cut-{}", uuid::Uuid::now_v7()));
            let path = run_meta_dir(&directory).join("journal.jsonl");
            let writer = engine::JournalWriter::create(&path, "test", false, None).unwrap();
            writer
                .event("audit_degraded", serde_json::json!({}))
                .unwrap();
            if seed_audit {
                writer
                    .event("llm_delta", serde_json::json!({"provider":"test", "model":"test", "index":0, "text":"seed"}))
                    .unwrap();
            }
            let initial_count = if seed_audit { 2 } else { 1 };
            let (start_tx, start_rx) = std::sync::mpsc::channel();
            let (blocked_tx, blocked_rx) = std::sync::mpsc::channel();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let append = std::thread::spawn(move || {
                start_rx.recv().unwrap();
                // An independent descriptor observes the same OS lock as the real writer.
                let lock = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(engine::journal_lock_path(&path))
                    .unwrap();
                let blocked = match lock.try_lock() {
                    Err(std::fs::TryLockError::WouldBlock) => true,
                    Ok(()) => {
                        lock.unlock().unwrap();
                        false
                    }
                    Err(error) => panic!("lock probe failed: {error}"),
                };
                blocked_tx.send(blocked).unwrap();
                writer
                    .event("audit_degraded", serde_json::json!({}))
                    .unwrap();
                writer
                    .event("llm_delta", serde_json::json!({"provider":"test", "model":"test", "index":1, "text":"new"}))
                    .unwrap();
                let _ = done_tx.send(());
            });
            let contended = std::rc::Rc::new(std::cell::Cell::new(false));
            let observed = contended.clone();
            CAPTURE_HOOK.with_borrow_mut(|hook| {
                *hook = Some(Box::new(move || {
                    start_tx.send(()).unwrap();
                    let blocked = blocked_rx.recv().unwrap();
                    observed.set(blocked);
                    // With the old unlocked reader, deterministically put both appends
                    // between captures: the audit seq then hides the missing durable seq.
                    if !blocked {
                        done_rx.recv().unwrap();
                    }
                }))
            });
            let first = EventCursor::default().read(&directory).unwrap();
            append.join().unwrap();
            let mut seen = first.events;
            let first_count = seen.len();
            let mut cursor = first.cursor;
            // A fixed bound suffices for these tiny streams; include repeated empty polls.
            for _ in 0..3 {
                let batch = cursor.read(&directory).unwrap();
                assert!(batch.exhausted);
                seen.extend(batch.events);
                cursor = batch.cursor;
            }
            assert_eq!(
                seen.iter()
                    .map(|e| e["seq"].as_u64().unwrap())
                    .collect::<Vec<_>>(),
                (1..=initial_count + 2).collect::<Vec<_>>()
            );
            assert_eq!(first_count, initial_count as usize);
            assert!(contended.get(), "writer must be excluded between captures");
            std::fs::remove_dir_all(directory).unwrap();
        }
    }
    fn record(seq: usize) -> Value {
        serde_json::json!({"t":"run_started","seq":seq,"ts":"2026-10-02T00:00:00Z","run_id":"test","trace_id":api::trace_id_for_run("test"),"span_id":api::span_id_for_seq(seq as u64),"generator":"test","generator_path":"test","contract_sha256":"abc","inputs":{},"resource_hashes":[],"step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version":api::JOURNAL_SCHEMA_VERSION, "elapsed_budget_mode":"wall_clock"})
    }
    #[test]
    fn metrics_validation_ignores_only_route_timing() {
        use serde_json::json;
        let valid = json!({
            "t": "llm_route_failed", "seq": 1, "ts": "2026-01-01T00:00:01Z",
            "run_id": "test", "trace_id": "ab".repeat(16), "span_id": api::span_id_for_seq(1),
            "provider": "alias", "model": "test", "attempt": 1, "kind": "timed_out",
            "inference": {"operation": "chat", "started_at": "2026-01-01T00:00:00Z", "duration_ns": 50},
        });
        assert!(RunEvent::from_flat(&valid).is_ok());
        let mut untimed = valid;
        untimed["inference"]["started_at"] = json!(false);
        untimed["inference"]["duration_ns"] = json!(-50);
        assert!(RunEvent::from_flat(&untimed).is_err());
        let mut event = untimed.clone();
        validate_metrics_event(&mut event).unwrap();
        assert_eq!(event, untimed, "the original timing stays unmodified");

        for (path, bad_value) in [
            ("/seq", json!("1")),
            ("/provider", Value::Null),
            ("/kind", json!("invalid")),
            ("/inference", json!([])),
            ("/inference/operation", json!("invalid")),
        ] {
            let mut event = untimed.clone();
            *event.pointer_mut(path).unwrap() = bad_value;
            assert!(
                validate_metrics_event(&mut event).is_err(),
                "invalid {path}"
            );
        }
        untimed["inference"]["extra"] = json!(true);
        assert!(validate_metrics_event(&mut untimed).is_err());
    }

    #[test]
    fn merged_batches_are_bounded_and_incomplete_lines_wait() {
        let directory = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("qcg-batch-{}", uuid::Uuid::now_v7()));
        let meta = run_meta_dir(&directory);
        std::fs::create_dir_all(&meta).unwrap();
        File::create(engine::journal_lock_path(&meta.join("journal.jsonl"))).unwrap();
        let identity = serde_json::json!({
            "generator_path": "test",
            "contract_sha256": "abc",
            "package_sha256": null,
            "read_bounds": engine::RunReadBounds::from(engine::JournalLimits::default()),
        });
        std::fs::write(
            meta.join(engine::JOURNAL_IDENTITY_FILE),
            serde_json::to_vec(&identity).unwrap(),
        )
        .unwrap();
        let mut durable = String::new();
        let mut audit = String::new();
        for seq in 1..=600 {
            let line = format!("{}\n", record(seq));
            if seq % 2 == 0 {
                audit.push_str(&line);
            } else {
                durable.push_str(&line);
            }
        }
        std::fs::write(meta.join("journal.jsonl"), durable).unwrap();
        std::fs::write(meta.join("audit.jsonl"), audit).unwrap();
        let mut cursor = EventCursor::default();
        let mut seen = Vec::new();
        loop {
            let batch = cursor.read(&directory).unwrap();
            assert!(batch.events.len() <= EVENT_BATCH_COUNT);
            seen.extend(batch.events.iter().map(|e| e["seq"].as_u64().unwrap()));
            cursor = batch.cursor;
            if batch.exhausted {
                break;
            }
        }
        assert_eq!(seen, (1..=600).collect::<Vec<_>>());
        assert!(cursor.read(&directory).unwrap().events.is_empty());
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(meta.join("journal.jsonl"))
            .unwrap();
        // A legitimate sequence gap must not delay the next complete event.
        write!(file, "{}", record(602)).unwrap();
        assert!(cursor.read(&directory).unwrap().events.is_empty());
        writeln!(file).unwrap();
        assert_eq!(cursor.read(&directory).unwrap().events[0]["seq"], 602);
        let merged = crate::summaries::read_events_with_audit(&directory).unwrap();
        assert_eq!(merged.last().unwrap()["seq"], 602);
        for (durable, audit) in [
            (format!("{}\n{}\n", record(2), record(1)), String::new()),
            (format!("{}\n", record(1)), format!("{}\n", record(1))),
        ] {
            std::fs::write(meta.join("journal.jsonl"), durable).unwrap();
            std::fs::write(meta.join("audit.jsonl"), audit).unwrap();
            assert!(EventCursor::default().read(&directory).is_err());
            assert!(crate::summaries::read_events_with_audit(&directory).is_err());
        }
        std::fs::write(
            meta.join("audit.jsonl"),
            vec![b'x'; policy::DEFAULT_MAX_JOURNAL_EVENT_BYTES + 2],
        )
        .unwrap();
        assert!(EventCursor::default().read(&directory).is_err());
        std::fs::remove_dir_all(directory).unwrap();
    }
}
