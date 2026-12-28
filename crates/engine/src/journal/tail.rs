use camino::Utf8Path;
use serde_json::Value;
use std::fs::{File, OpenOptions};

use super::read::{open_optional, read_journal_values};
use super::types::{JournalError, JournalLimits, WriterResult};
use super::writer::{clean_shutdown_marker_is_valid, read_state_file};

/// Latest durable seq without folding the whole journal: scan the tail
/// backwards for the last newline-terminated JSON line carrying `seq`.
/// Bounded to the final 64 KiB plus one over-long line so a huge journal
/// never forces a full read before the configured limits are checked.
/// `limits` bounds every fallback read: a fixed default would fail closed
/// on journals that are legal under the caller's configured limits (B09).
pub fn read_last_seq_from_tail(
    journal_path: &Utf8Path,
    limits: JournalLimits,
) -> Result<u64, JournalError> {
    Ok(read_last_seq_from_file_tail(journal_path, limits)?
        .max(state_json_seq_floor(journal_path, limits.max_state_bytes)?))
}

/// Tail seq of one JSONL file without the state.json floor. Used for the
/// audit stream, whose seq space is independent of `state.last_seq`.
pub fn read_last_seq_from_file_tail(
    journal_path: &Utf8Path,
    limits: JournalLimits,
) -> Result<u64, JournalError> {
    read_tail(journal_path, limits).at("read_tail", journal_path)
}

fn read_tail(journal_path: &Utf8Path, limits: JournalLimits) -> Result<u64, JournalError> {
    let Some(mut file) = open_optional(journal_path)? else {
        return Ok(0);
    };
    let len = file.metadata()?.len();
    if len == 0 {
        return Ok(0);
    }
    let tail_window = limits
        .scan_window_bytes
        .map(|value| value as u64)
        .unwrap_or(64 * 1024)
        .max(4 * 1024);
    const MAX_LINE: u64 = 1024 * 1024;
    let window = len.min(tail_window + MAX_LINE);
    let start = len.saturating_sub(window);
    use std::io::{Read as _, Seek as _};
    file.seek(std::io::SeekFrom::Start(start))?;
    let mut bytes = Vec::with_capacity(window as usize);
    (&mut file).take(window).read_to_end(&mut bytes)?;
    // Skip a possibly partial first line when the window is truncated.
    let mut slice = bytes.as_slice();
    if start > 0 {
        match slice.iter().position(|byte| *byte == b'\n') {
            Some(pos) => slice = &slice[pos + 1..],
            // The whole window is one partial line: resolve it below.
            None => slice = &[][..],
        }
    }
    let has_torn_tail = slice.last() != Some(&b'\n');
    let mut lines = slice.split(|byte| *byte == b'\n').peekable();
    let mut last_seq = 0_u64;
    while let Some(line) = lines.next() {
        if line.is_empty() {
            continue;
        }
        // Ignore only the unterminated final fragment. Complete records must
        // keep exact numeric values and carry a usable sequence, or tail-based
        // seq assignment could silently reuse durable history.
        if has_torn_tail && lines.peek().is_none() {
            continue;
        }
        let value = model::parse_json_guarded::<Value>(line).map_err(|error| {
            JournalError::InvalidEvent(format!("journal tail contains invalid event JSON: {error}"))
        })?;
        let seq = value.get("seq").and_then(Value::as_u64).ok_or_else(|| {
            JournalError::InvalidEvent("journal tail event has no usable seq".into())
        })?;
        last_seq = last_seq.max(seq);
    }
    if start > 0 && last_seq == 0 {
        // The truncated window yielded no seq: either the final line
        // alone exceeds the window (B09) or the tail is corrupt. A stale
        // state.json must not stand in here: the persisted state may lag
        // a crashed peer's append, so resolve the final line with a
        // bounded backward scan, then with a full scan bounded by the
        // caller's limits when the bounded scan cannot resolve it. Limit
        // violations propagate: guessing a seq here would risk duplicates,
        // so resync fails closed instead.
        // Seq values grow with file order, so any complete line the
        // window scan above found would already be the global max; only
        // the found-nothing case needs this resolution.
        let huge = match read_huge_tail_seq(file, len, limits) {
            Ok(seq) => seq,
            Err(first) => {
                let scan = read_journal_values(journal_path, limits).map_err(|second| {
                    // Both resolution paths failed: report both so the
                    // bounded-scan detail is not lost behind the full-scan
                    // failure.
                    JournalError::InvalidEvent(format!(
                        "journal tail seq resolution failed (bounded scan: {first}; full scan: {second})"
                    ))
                })?;
                // Explicit, not defaulted (Q2): an empty journal resolves to
                // 0, but a non-empty journal with no seq is corruption and
                // fails closed instead of silently restarting at 0.
                if scan.events.is_empty() {
                    0
                } else {
                    scan.events
                        .iter()
                        .filter_map(|event| event.get("seq").and_then(Value::as_u64))
                        .max()
                        .ok_or_else(|| {
                            JournalError::InvalidEvent(
                                "journal tail holds events without seq; refusing to guess".into(),
                            )
                        })?
                }
            }
        };
        last_seq = huge;
    }
    Ok(last_seq)
}

/// Seq of a final line larger than the tail window, found by scanning
/// backwards in bounded chunks. The scan never reads more than one event:
/// `max_event_bytes` caps it when configured (append enforces the same
/// cap, so a longer line is corruption or a narrowed limit and fails
/// closed); without a configured cap the scan stops at the file start.
/// Returns an error when no complete line exists or the line carries no
/// seq; the caller falls back to a bounded full scan.
fn read_huge_tail_seq(
    mut file: File,
    len: u64,
    limits: JournalLimits,
) -> Result<u64, JournalError> {
    use std::io::{Read as _, Seek as _};
    const CHUNK: u64 = 64 * 1024;
    // No configured bound means the whole tail scans: the cap stays
    // `None` instead of a fake numeric ceiling.
    let cap = limits.max_event_bytes.map(|cap| cap as u64);
    // Locate the start of the last complete line by walking backwards;
    // then read that one line forward in a single bounded read.
    let mut cursor = len;
    let mut scanned = 0_u64;
    // End offset of the final complete line, fixed on the first
    // iteration: trailing newlines terminate lines instead of starting
    // an empty one. The caller repairs a torn (unterminated) tail before
    // resync, so anything else at the end is durable.
    let mut line_end: Option<u64> = None;
    loop {
        if cursor == 0 {
            // No newline in the whole file: it is a single line.
            return read_single_line_seq(&mut file, 0, line_end.unwrap_or(0), cap);
        }
        let take = cursor.min(CHUNK);
        file.seek(std::io::SeekFrom::Start(cursor - take))?;
        let mut chunk = vec![0_u8; take as usize];
        file.read_exact(&mut chunk)?;
        let mut effective = chunk.as_slice();
        if line_end.is_none() {
            let stripped = effective
                .iter()
                .rev()
                .take_while(|byte| **byte == b'\n')
                .count();
            line_end = Some(cursor - stripped as u64);
            effective = &effective[..effective.len() - stripped];
        }
        if let Some(pos) = effective.iter().rposition(|byte| *byte == b'\n') {
            // Scanning newest-first, the first newline found starts the
            // final complete line.
            let line_start = cursor - take + pos as u64 + 1;
            return read_single_line_seq(&mut file, line_start, line_end.unwrap_or(cursor), cap);
        }
        // No newline in this chunk: the line extends further back.
        // Fail as soon as the line provably exceeds the cap instead of
        // reading it to the file start. Counter overflow fails closed
        // instead of saturating past the cap check (E13).
        scanned = scanned.checked_add(take).ok_or_else(|| {
            JournalError::InvalidEvent("journal tail scan offset overflowed".into())
        })?;
        if cap.is_some_and(|cap| scanned > cap) {
            return Err(JournalError::InvalidEvent(
                "journal final line exceeds the event size limit".into(),
            ));
        }
        cursor -= take;
    }
}

/// Reads `[start, end)` as one journal line and returns its `seq`.
/// Length is enforced against `cap` before any allocation.
fn read_single_line_seq(
    file: &mut File,
    start: u64,
    end: u64,
    cap: Option<u64>,
) -> Result<u64, JournalError> {
    use std::io::{Read as _, Seek as _};
    // `end` always bounds `start` at every call site (file length or a
    // located line end); a violation fails closed instead of clamping to an
    // empty line (E13).
    let line_len = end.checked_sub(start).ok_or_else(|| {
        JournalError::InvalidEvent("journal tail offsets are inconsistent".into())
    })?;
    if line_len == 0 {
        return Err(JournalError::InvalidEvent(
            "journal tail holds no complete line".into(),
        ));
    }
    if cap.is_some_and(|cap| line_len > cap) {
        return Err(JournalError::InvalidEvent(
            "journal final line exceeds the event size limit".into(),
        ));
    }
    file.seek(std::io::SeekFrom::Start(start))?;
    let mut line = vec![0_u8; line_len as usize];
    file.read_exact(&mut line)?;
    let value: Value = model::parse_json_guarded(&line)
        .map_err(|_| JournalError::InvalidEvent("journal final line is not JSON".into()))?;
    value
        .get("seq")
        .and_then(Value::as_u64)
        .ok_or_else(|| JournalError::InvalidEvent("journal final line carries no seq".into()))
}

/// state.json as a seq lower bound only, combined with the window scan
/// via max. The persisted state is written after its journal append, so it
/// is never newer than the journal: staleness only lowers it, which max
/// absorbs. Conversion failures propagate (Q2): an unreadable or corrupt
/// state file fails closed instead of silently equating with a zero bound.
/// Absence (no state file yet) is the only case that resolves to 0.
fn state_json_seq_floor(
    journal_path: &Utf8Path,
    max_state_bytes: Option<usize>,
) -> Result<u64, JournalError> {
    let state_path = journal_path.with_file_name("state.json");
    match read_state_file(&state_path, max_state_bytes).at("read_state", &state_path) {
        Ok(bytes) => {
            let value: Value = model::parse_json_guarded(&bytes).map_err(|error| {
                JournalError::InvalidEvent(format!(
                    "state.json is corrupt and cannot bound the journal tail: {error}"
                ))
            })?;
            value
                .get("last_seq")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    JournalError::InvalidEvent(
                        "state.json has no usable last_seq; refusing to guess the tail seq".into(),
                    )
                })
        }
        Err(JournalError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error),
    }
}

/// Repair a torn trailing line before appending. Callers must hold the
/// cross-process journal lock: repairing while a peer writer is appending
/// would mistake a live partial write for crash residue and truncate it.
///
/// The reader ignores an incomplete final line without a newline, but
/// appending after it would fuse two JSON objects into one invalid line.
/// Only newline-terminated lines are durable: a trailing fragment without
/// a newline is either committed (valid complete JSON gains its newline)
/// or truncated to the last newline boundary. Middle-line corruption is
/// never silently dropped and still surfaces as `InvalidLine` on read.
/// Bounded torn-tail repair for maintenance paths that already hold the
/// journal lock and the run execution lease with no live writer.
pub fn repair_truncated_tail_locked(
    path: &Utf8Path,
    limits: JournalLimits,
) -> Result<(), JournalError> {
    repair_tail(path, limits).at("repair_tail", path)
}

fn repair_tail(path: &Utf8Path, limits: JournalLimits) -> Result<(), JournalError> {
    let Some(mut file) = open_optional(path)? else {
        return Ok(());
    };
    // Bounded tail inspection: only the configured scan window plus one
    // line is read before the configured limits are enforced, so a huge
    // journal never forces a full read here (C05).
    let scan_window = limits
        .scan_window_bytes
        .map(|value| value as u64)
        .unwrap_or(1024 * 1024)
        .max(4 * 1024);
    let len = file.metadata()?.len();
    let start = len.saturating_sub(scan_window);
    use std::io::{Read as _, Seek as _};
    if start > 0 {
        file.seek(std::io::SeekFrom::Start(start))?;
    }
    let mut bytes = Vec::with_capacity((len - start) as usize);
    (&mut file).take(scan_window).read_to_end(&mut bytes)?;
    if bytes.is_empty() || bytes.last() == Some(&b'\n') {
        return Ok(());
    }
    if start == 0 {
        return repair_tail_bytes(path, &bytes, 0);
    }
    // When truncated, the last newline in the window bounds the torn tail.
    // Without any newline the tail may extend before the window; backscan
    // in bounded windows instead of loading the whole journal (C05).
    match bytes.iter().rposition(|byte| *byte == b'\n') {
        Some(pos) => {
            let tail = bytes[pos + 1..].to_vec();
            let tail_start = start + pos as u64 + 1;
            repair_tail_at(path, &tail, tail_start)
        }
        None => repair_tail_backscan(path, file, start, bytes, scan_window),
    }
}

/// Extends a newline-free tail scan towards the file start in bounded
/// windows. Memory stays flat: one window buffer plus a capped tail. A tail
/// that outgrows the cap is corruption too large to repair blindly and
/// fails closed instead of loading an unbounded journal into memory.
fn repair_tail_backscan(
    path: &Utf8Path,
    mut file: File,
    mut scan_end: u64,
    mut tail: Vec<u8>,
    scan_window: u64,
) -> Result<(), JournalError> {
    // The backscan bound scales with the configured window so repair memory
    // stays flat and proportional to one explicit contract bound.
    let max_backscan = scan_window.saturating_mul(16);
    use std::io::{Read as _, Seek as _};
    loop {
        let scan_start = scan_end.saturating_sub(scan_window);
        file.seek(std::io::SeekFrom::Start(scan_start))?;
        let mut chunk = vec![0u8; (scan_end - scan_start) as usize];
        file.read_exact(&mut chunk)?;
        if let Some(pos) = chunk.iter().rposition(|byte| *byte == b'\n') {
            let mut full_tail = chunk[pos + 1..].to_vec();
            full_tail.extend_from_slice(&tail);
            let tail_start = scan_start + pos as u64 + 1;
            return repair_tail_at(path, &full_tail, tail_start);
        }
        if tail.len() + chunk.len() > max_backscan as usize {
            return Err(JournalError::InvalidEvent(format!(
                "journal tail exceeds {max_backscan} bytes without a line boundary; refusing unbounded repair"
            )));
        }
        chunk.extend_from_slice(&tail);
        tail = chunk;
        if scan_start == 0 {
            return repair_tail_bytes(path, &tail, 0);
        }
        scan_end = scan_start;
    }
}

fn repair_tail_bytes(path: &Utf8Path, bytes: &[u8], base: u64) -> Result<(), JournalError> {
    let last_newline = bytes.iter().rposition(|byte| *byte == b'\n');
    let tail_start = last_newline.map(|pos| pos + 1).unwrap_or(0);
    repair_tail_at(path, &bytes[tail_start..], base + tail_start as u64)
}

fn repair_tail_at(path: &Utf8Path, tail: &[u8], tail_start: u64) -> Result<(), JournalError> {
    // Tamper gate (Sensitive-8): a torn tail on a journal that shut down
    // cleanly is damage to durable history, not a crash remnant. The marker
    // must read as a non-symlink regular file with the exact magic content
    // below; absence reads as no marker, while any other inspection failure
    // propagates so a possibly tampered journal never repairs on an
    // unreadable marker (fail closed). Coupling note (Q2): the marker
    // write itself fails the operation on failure (see `JournalWriter::event`
    // and `append_events_if`), so a missing marker at repair time means the
    // terminal event never reported success — either no terminal event ran
    // or its failure already surfaced. The truncated tail still repairs
    // conservatively (prior events survive, the fragment is dropped), never
    // by inventing events.
    let clean_shutdown = clean_shutdown_marker_is_valid(path)?;
    if clean_shutdown {
        return Err(JournalError::InvalidEvent(
            "journal tail is truncated but a clean-shutdown marker is present; refusing repair as possible tampering".into(),
        ));
    }
    if tail.iter().all(u8::is_ascii_whitespace) {
        // Trailing whitespace without a newline carries no event; truncate
        // it so the next append starts on a clean line.
        truncate_to(path, tail_start)?;
        return Ok(());
    }
    match model::parse_json_guarded::<serde_json::Value>(tail) {
        Ok(_) => {
            // Complete supported JSON without its newline: commit it so the
            // event is preserved with the same semantics as a clean shutdown.
            let file = OpenOptions::new().append(true).open(path)?;
            use std::io::Write as _;
            let mut file = file;
            file.write_all(b"\n")?;
            file.sync_data()?;
            Ok(())
        }
        Err(error) if error.is_syntax() || error.is_eof() => {
            // Torn JSON or partial UTF-8: drop only the trailing fragment so
            // prior newline-terminated events survive and the next append
            // does not fuse lines. Other errors (including unsupported JSON
            // numbers) fail closed without changing durable bytes.
            truncate_to(path, tail_start)?;
            Ok(())
        }
        Err(error) => Err(JournalError::InvalidEvent(format!(
            "journal tail contains unsupported JSON: {error}"
        ))),
    }
}

fn truncate_to(path: &Utf8Path, len: u64) -> Result<(), JournalError> {
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    file.sync_data()?;
    Ok(())
}
