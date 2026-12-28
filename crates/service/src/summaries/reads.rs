use super::super::run_dirs::is_regular_file;
use super::super::types::ServiceError;
use api::RunEvent;
use camino::{Utf8Path, Utf8PathBuf};
use engine::{JournalLimits, read_journal_values};
use policy::is_safe_path_component;
use serde_json::Value;

use super::summary::run_meta_dir;

pub fn resolve_run_dir(runs_dir: &Utf8Path, id: &str) -> Result<Utf8PathBuf, ServiceError> {
    if !is_safe_path_component(id) {
        return Err(ServiceError::Invalid(format!(
            "run id `{id}` is not allowed"
        )));
    }
    let run_dir = runs_dir.join(id);
    if !is_regular_file(&run_meta_dir(&run_dir).join("journal.jsonl"))? {
        return Err(ServiceError::Invalid(format!(
            "run `{id}` was not found under `{runs_dir}`"
        )));
    }
    Ok(run_dir)
}

/// Bounded journal limits for one run, resolved through the admission
/// sidecar without folding the journal. Offline conversions
/// use this so reads and rewrites observe identical bounds.
pub fn run_journal_limits(run_dir: &Utf8Path) -> Result<engine::JournalLimits, ServiceError> {
    crate::read_store::ReadStore::resolve_journal_limits(run_dir)
}

/// Offline migration under the run's stored bounds. Forked runs additionally
/// preserve their committed journal prefix or are refused before replacement.
pub fn migrate_run_step_budget_baselines(run_dir: &Utf8Path) -> Result<bool, ServiceError> {
    let limits = run_journal_limits(run_dir)?;
    let journal = run_meta_dir(run_dir).join("journal.jsonl");
    engine::migrate_step_budget_baselines(&journal, limits, |events, rewritten| {
        crate::fork_commit::validate_migration_rewrite(run_dir, events, rewritten)
            .map_err(|error| error.to_string())
    })
    .map_err(ServiceError::journal)
}

pub fn read_journal_events(run_dir: &Utf8Path) -> Result<Vec<Value>, ServiceError> {
    read_events_from_meta(&run_meta_dir(run_dir))
}

/// Probe and cut only a trailing run_canceled suffix. The caller must hold
/// the execution lease and journal lock through the subsequent state refresh.
pub(crate) fn truncate_canceled_tail_locked(
    path: &Utf8Path,
    limits: JournalLimits,
) -> Result<bool, ServiceError> {
    // Bounded tail probe first: read only the final 64 KiB to decide whether
    // a full rewrite is needed (C05).
    let needs_rewrite = {
        let metadata = std::fs::metadata(path)?;
        let len = metadata.len();
        if len == 0 {
            return Ok(false);
        }
        const PROBE: u64 = 64 * 1024;
        let start = len.saturating_sub(PROBE);
        let mut file = std::fs::File::open(path)?;
        use std::io::{Read as _, Seek as _};
        file.seek(std::io::SeekFrom::Start(start))?;
        let mut buf = Vec::with_capacity(PROBE.min(len) as usize);
        file.take(PROBE).read_to_end(&mut buf)?;
        let mut slice = buf.as_slice();
        if start > 0 {
            match slice.iter().position(|b| *b == b'\n') {
                Some(pos) => slice = &slice[pos + 1..],
                None => slice = &[],
            }
        }
        let mut lines: Vec<&[u8]> = slice.split(|b| *b == b'\n').collect();
        // Drop the torn tail fragment (no trailing newline in file).
        if !buf.last().is_some_and(|b| *b == b'\n') {
            lines.pop();
        }
        let mut found = false;
        for line in lines.iter().rev() {
            if line.is_empty() {
                continue;
            }
            // Unparseable lines count as not-canceled: the probe must never
            // cut past unknown bytes, and the fold fails closed on them.
            let canceled = model::parse_json_guarded::<Value>(line)
                .map(|event| event.get("t").and_then(Value::as_str) == Some("run_canceled"))
                .unwrap_or(false);
            if !canceled {
                break;
            }
            found = true;
        }
        // Ambiguous truncation (no newline in probe) falls through to a full
        // scan below; otherwise the probe decides.
        if slice.is_empty() && start > 0 {
            true
        } else {
            found
        }
    };
    if !needs_rewrite {
        return Ok(false);
    }
    // Rewrite by truncation offset, never by loading the whole journal:
    // walk backward to the end of the last non-canceled line and cut there.
    // Memory stays bounded by the scan window regardless of journal size.
    truncate_to_last_non_canceled(path, limits)
}

/// Finds the cut offset just past the last newline-terminated line that is
/// not a `run_canceled` event, scanning backward in bounded windows. The
/// caller must hold the journal lock with no live writer; a torn tail
/// fragment is repaired first so every scanned line is complete.
fn truncate_to_last_non_canceled(
    path: &Utf8Path,
    limits: JournalLimits,
) -> Result<bool, ServiceError> {
    engine::repair_truncated_tail_locked(path, limits).map_err(ServiceError::journal)?;
    let len = std::fs::metadata(path)?.len();
    if len == 0 {
        return Ok(false);
    }
    const WINDOW: u64 = 64 * 1024;
    let mut cut = len;
    let mut offset = len;
    let mut first_window = true;
    loop {
        let start = offset.saturating_sub(WINDOW);
        let mut file = std::fs::File::open(path)?;
        use std::io::{Read as _, Seek as _};
        file.seek(std::io::SeekFrom::Start(start))?;
        let mut buf = Vec::with_capacity((offset - start) as usize);
        file.take(offset - start).read_to_end(&mut buf)?;
        let mut lines: Vec<(u64, &[u8])> = Vec::new();
        let mut line_start = 0_usize;
        for (index, byte) in buf.iter().enumerate() {
            if *byte == b'\n' {
                lines.push((start + line_start as u64, &buf[line_start..index]));
                line_start = index + 1;
            }
        }
        // After repair every line is newline-terminated; a trailing partial
        // line here means concurrent modification, which the lease forbids.
        if first_window && line_start < buf.len() {
            return Err(ServiceError::Invalid(
                "journal tail changed during locked truncation".into(),
            ));
        }
        first_window = false;
        for (line_offset, line) in lines.iter().rev() {
            if line.is_empty() {
                continue;
            }
            let canceled = model::parse_json_guarded::<Value>(line)
                .map(|event| event.get("t").and_then(Value::as_str) == Some("run_canceled"))
                .unwrap_or(false);
            if !canceled {
                cut = line_offset + line.len() as u64 + 1;
                break;
            }
        }
        if cut != len {
            break;
        }
        // Every complete line in this window was canceled; continue before
        // it unless the whole file was scanned.
        if start == 0 {
            // A valid journal always starts with run_queued; an all-canceled
            // file is corruption, and truncating to zero would destroy it.
            return Err(ServiceError::Invalid(
                "journal holds only run_canceled events; refusing truncation".into(),
            ));
        }
        // Skip the first (possibly partial) line of the next window by
        // resuming before the earliest complete line start in this window.
        offset = lines
            .iter()
            .find(|(_, line)| !line.is_empty())
            .map(|(line_offset, _)| *line_offset)
            .unwrap_or(start);
        if offset == 0 {
            return Err(ServiceError::Invalid(
                "journal holds only run_canceled events; refusing truncation".into(),
            ));
        }
    }
    if cut == len {
        return Ok(false);
    }
    let file = std::fs::OpenOptions::new().write(true).open(path)?;
    file.set_len(cut)?;
    file.sync_data()?;
    Ok(true)
}

/// Latest scheduling identity from the trailing `run_queued` event:
/// priority and fork parent. Journals written before these fields existed
/// read as zero priority with no parent.
/// Priority and parent from already-read journal values. Pure scan over
/// memory: infallible by construction, so no Result to swallow.
/// Whether the shared journal holds a peer cancel request for this run.
/// Control mailbox files count as pending requests so an owner running an
/// engine task observes peer cancellation even before the journal event
/// is converted by the owner (A02). Sticky journal events remain visible
/// after conversion for non-owning peers.
pub(crate) fn has_remote_cancel_request(run_dir: &Utf8Path) -> Result<bool, ServiceError> {
    #[cfg(test)]
    crate::tests::cancel_observation::fail_observation(run_dir, "remote")?;
    for event in read_journal_events(run_dir)? {
        if event.get("t").and_then(Value::as_str) == Some("user_cancel_requested") {
            return Ok(true);
        }
    }
    Ok(crate::run_dirs::has_pending_cancel_control(run_dir))
}

/// Durable records only. Status, HITL, queue order, and folding never need
/// observation records, so they read one stream (ADR 0001).
pub(crate) fn read_events_from_meta(meta_dir: &Utf8Path) -> Result<Vec<Value>, ServiceError> {
    journal_values(meta_dir).map_err(ServiceError::invalid)
}

pub(crate) fn journal_values(meta_dir: &Utf8Path) -> Result<Vec<Value>, engine::JournalError> {
    journal_with_bounds(meta_dir).map(|scan| scan.map_or_else(Vec::new, |(values, _)| values))
}

pub(super) fn journal_with_bounds(
    meta_dir: &Utf8Path,
) -> Result<Option<(Vec<Value>, engine::RunReadBounds)>, engine::JournalError> {
    let run_dir = meta_dir.parent().ok_or_else(|| {
        engine::JournalError::InvalidEvent(crate::run_dirs::JOURNAL_IDENTITY_REFUSAL.into())
    })?;
    let path = meta_dir.join("journal.jsonl");
    let Some(bounds) = journal_bounds(run_dir, &path)? else {
        return Ok(None);
    };
    read_journal_values(&path, bounds.journal).map(|scan| Some((scan.events, bounds)))
}

pub(super) fn journal_bounds(
    run_dir: &Utf8Path,
    path: &Utf8Path,
) -> Result<Option<engine::RunReadBounds>, engine::JournalError> {
    match crate::read_store::ReadStore::resolve_bounds(run_dir) {
        Ok(bounds) => Ok(Some(bounds)),
        // Only an openable journal can be pre-sidecar. Preserve optional-file
        // semantics and typed open errors without reading unbounded data.
        Err(error) => match std::fs::File::open(path) {
            Err(io) if io.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(io) => Err(io.into()),
            Ok(_) => Err(engine::JournalError::InvalidEvent(error.to_string())),
        },
    }
}

pub(crate) fn journal_event_seq(event: &Value) -> Result<u64, ServiceError> {
    event
        .get("seq")
        .and_then(Value::as_u64)
        .ok_or_else(|| ServiceError::Invalid("journal event has invalid seq".into()))
}

pub(crate) fn validate_journal_sequence_stream(events: &[Value]) -> Result<(), ServiceError> {
    let mut last_seq = 0;
    for event in events {
        let seq = journal_event_seq(event)?;
        if seq <= last_seq {
            return Err(ServiceError::Invalid(
                "journal seq is not strictly increasing".into(),
            ));
        }
        last_seq = seq;
    }
    Ok(())
}

/// Merge the append-ordered journal streams without normalizing corruption
/// into a plausible history. A sequence can appear only once across both
/// streams, and the merged order must be strictly increasing.
pub(crate) fn merge_journal_events(
    durable: Vec<Value>,
    observed: Vec<Value>,
) -> Result<Vec<(u64, bool, Value)>, ServiceError> {
    validate_journal_sequence_stream(&durable)?;
    validate_journal_sequence_stream(&observed)?;
    let mut durable = durable.into_iter().peekable();
    let mut observed = observed.into_iter().peekable();
    let mut merged = Vec::with_capacity(durable.len() + observed.len());

    while durable.peek().is_some() || observed.peek().is_some() {
        let durable_seq = durable.peek().map(journal_event_seq).transpose()?;
        let observed_seq = observed.peek().map(journal_event_seq).transpose()?;
        let (seq, is_audit, event) = match (durable_seq, observed_seq) {
            (Some(left), Some(right)) if left == right => {
                return Err(ServiceError::Invalid(
                    "durable and audit events have duplicate seq".into(),
                ));
            }
            (Some(left), Some(right)) if left < right => {
                (left, false, durable.next().expect("peeked durable event"))
            }
            (Some(_), Some(right)) => (right, true, observed.next().expect("peeked audit event")),
            (Some(seq), None) => (seq, false, durable.next().expect("peeked durable event")),
            (None, Some(seq)) => (seq, true, observed.next().expect("peeked audit event")),
            (None, None) => unreachable!("at least one stream has an event"),
        };
        merged.push((seq, is_audit, event));
    }
    Ok(merged)
}

/// Merged public record view: durable and observation records share one seq
/// space but live in sibling files. Used by the event stream and history.
pub(crate) fn read_merged_events_from_meta(
    meta_dir: &Utf8Path,
) -> Result<Vec<Value>, ServiceError> {
    let Some((events, bounds)) = journal_with_bounds(meta_dir).map_err(ServiceError::invalid)?
    else {
        return Ok(Vec::new());
    };
    let audit_path = meta_dir.join("audit.jsonl");
    let observed = read_journal_values(&audit_path, bounds.audit())
        .map(|scan| scan.events)
        .map_err(ServiceError::invalid)?;
    let mut events = merge_journal_events(events, observed)?
        .into_iter()
        .map(|(_, _, event)| event)
        .collect::<Vec<_>>();
    events.retain(|event| event["t"] != "child_reset_overlay");
    Ok(events)
}

/// Merged public record values for one run: durable plus observation.
pub fn read_events_with_audit(run_dir: &Utf8Path) -> Result<Vec<Value>, ServiceError> {
    read_merged_events_from_meta(&run_meta_dir(run_dir))
}

/// Durable records as typed events for summary and metric reads.
pub(crate) fn read_durable_run_events(run_dir: &Utf8Path) -> Result<Vec<RunEvent>, ServiceError> {
    read_journal_events(run_dir)?
        .into_iter()
        .filter(|event| event["t"] != "child_reset_overlay")
        .map(|event| RunEvent::from_flat(&event).map_err(ServiceError::Invalid))
        .collect()
}

pub fn read_run_events(run_dir: &Utf8Path) -> Result<Vec<RunEvent>, ServiceError> {
    read_merged_events_from_meta(&run_meta_dir(run_dir))?
        .into_iter()
        .map(|event| RunEvent::from_flat(&event).map_err(ServiceError::Invalid))
        .collect()
}
