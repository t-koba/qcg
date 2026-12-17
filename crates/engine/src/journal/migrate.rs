//! Offline conversion of old run-entry schemas and missing step-budget baselines.
//!
//! The strict reader accepts only the current owned format: this converter runs
//! offline (no writers), holds the exclusive journal lock, makes historical
//! wall-clock semantics explicit, upgrades run entries and fills provable
//! baselines. It validates the complete transformed journal through the typed
//! [`crate::RunState::fold_values`] before any write, then uses the existing
//! atomic file writer. Validation and refusal errors leave the source
//! byte-for-byte unchanged.

use camino::Utf8Path;
use serde_json::{Value, json};

use super::read::read_journal_values;
use super::serialize::{append_serialized_json_line, serialize_bounded};
use super::types::WriterResult;
use super::types::{JournalError, JournalLimits};

/// Converts one journal file in place to the current run-entry schema and
/// adds any provable missing `step_budget_baseline` records. Returns `true`
/// when the file was rewritten, `false` when it already had the current form.
///
/// Fails closed on ambiguity: the legacy prefix (before the first baseline
/// already present in the input) must contain no `step_retry` or
/// `foreach_iteration` record, and every run-entry interval there must prove
/// an exact ledger with `budget_charged` amount equal to `step_started`
/// count. Refused journals must be retained and handled manually outside the
/// new reader; conversion never reconstructs retry/foreach charges.
/// Runs a caller-owned validation under the exclusive journal lock after the
/// converted bytes have passed the typed fold, but before any replacement.
/// The guard receives the original parsed events and complete replacement
/// bytes; an error leaves the journal unchanged.
pub fn migrate_step_budget_baselines(
    journal_path: &Utf8Path,
    limits: JournalLimits,
    guard: impl FnOnce(&[Value], &[u8]) -> Result<(), String>,
) -> Result<bool, JournalError> {
    // Serialize all writers out before reading or writing: the same
    // exclusive lock every journal append holds.
    let _guard = super::writer::acquire_journal_lock(journal_path)?;
    let scan = read_journal_values(journal_path, limits)?;
    refuse_torn_tail(journal_path)?;
    let Some(converted) = convert_step_budget_values(&scan.events)? else {
        // Nothing to add, but still validate the present baselines and the
        // complete history through the typed fold before reporting no-op.
        crate::RunState::fold_values(&scan.events)?;
        return Ok(false);
    };
    // Validate the complete transformed history before any write; a failure
    // here leaves the source byte-for-byte unchanged.
    crate::RunState::fold_values(&converted)?;
    let mut bytes = Vec::new();
    let mut stats = super::types::JournalStats::default();
    for event in &converted {
        let event_bytes = serialize_bounded(event, limits.max_event_bytes, "event")?;
        append_serialized_json_line(&mut bytes, event_bytes, &mut stats, limits)?;
    }
    guard(&scan.events, &bytes).map_err(JournalError::InvalidEvent)?;
    files::write_file_atomic(journal_path, |file| {
        use std::io::Write as _;
        file.write_all(&bytes)
    })
    .at("migrate_journal", journal_path)?;
    Ok(true)
}

/// Refuses a torn trailing line without a terminator: the bounded reader
/// silently drops it, so converting without this check would lose bytes.
fn refuse_torn_tail(journal_path: &Utf8Path) -> Result<(), JournalError> {
    let metadata = std::fs::metadata(journal_path).at("read_journal", journal_path)?;
    if metadata.len() == 0 {
        return Ok(());
    }
    use std::io::{Read as _, Seek as _};
    let mut file = std::fs::File::open(journal_path).at("read_journal", journal_path)?;
    file.seek(std::io::SeekFrom::End(-1))
        .at("read_journal", journal_path)?;
    let mut last = [0_u8; 1];
    file.read_exact(&mut last)
        .at("read_journal", journal_path)?;
    if last != *b"\n" {
        return Err(JournalError::InvalidEvent(
            "journal has a torn trailing line without a newline terminator; refusing offline conversion (retry after a clean shutdown or crash repair)".into(),
        ));
    }
    Ok(())
}

fn invalid(message: String) -> JournalError {
    JournalError::InvalidEvent(message)
}

/// Makes a supported historical run identity explicit in the current form.
/// Schema 1 had only wall-clock accounting; schema 2 pinned the mode but used
/// an older event shape. Unknown versions and missing schema-2 modes are not
/// inferable and must be handled outside this converter.
fn normalize_run_identity(event: &mut Value) -> Result<bool, JournalError> {
    let version = match event.get("schema_version") {
        Some(value) => value.as_u64().ok_or_else(|| {
            invalid("invalid journal schema_version; refusing offline conversion".into())
        })?,
        None => 1,
    };
    let current = u64::from(api::JOURNAL_SCHEMA_VERSION);
    if !matches!(version, 1 | 2) && version != current {
        return Err(invalid(format!(
            "unsupported journal schema_version {version}; refusing offline conversion"
        )));
    }
    let mode = match event.get("elapsed_budget_mode") {
        Some(value) => {
            serde_json::from_value::<policy::ElapsedBudgetMode>(value.clone()).map_err(|error| {
                invalid(format!(
                    "invalid elapsed_budget_mode: {error}; refusing offline conversion"
                ))
            })?
        }
        None if version == 1 => policy::ElapsedBudgetMode::WallClock,
        None => {
            return Err(invalid(
                "missing elapsed_budget_mode in schema 2 or later; refusing offline conversion"
                    .into(),
            ));
        }
    };
    if version == 1 && mode != policy::ElapsedBudgetMode::WallClock {
        return Err(invalid(
            "schema 1 has only wall-clock accounting; refusing offline conversion".into(),
        ));
    }
    let changed = version != current || event.get("elapsed_budget_mode").is_none();
    if changed {
        let object = event.as_object_mut().ok_or_else(|| {
            invalid("run identity is not an object; refusing offline conversion".into())
        })?;
        object.insert("schema_version".into(), json!(current));
        object.insert("elapsed_budget_mode".into(), json!(mode));
    }
    Ok(changed)
}

/// Pure conversion over already-read values. Returns `None` when every run
/// identity and budget entry already uses the current form.
pub(crate) fn convert_step_budget_values(
    events: &[Value],
) -> Result<Option<Vec<Value>>, JournalError> {
    let is_budget_entry = |event: &Value| {
        matches!(
            event.get("t").and_then(Value::as_str),
            Some("run_started" | "run_resumed")
        )
    };
    let is_identity = |event: &Value| {
        matches!(
            event.get("t").and_then(Value::as_str),
            Some("run_queued" | "run_started")
        )
    };
    let entries: Vec<usize> = events
        .iter()
        .enumerate()
        .filter(|(_, event)| is_budget_entry(event))
        .map(|(index, _)| index)
        .collect();
    if !events.iter().any(is_identity) && entries.is_empty() {
        return Err(invalid(
            "journal has no run identity or budget entry; refusing offline conversion".into(),
        ));
    }
    let mut converted = events.to_vec();
    let mut schema_changed = false;
    for event in &mut converted {
        if is_identity(event) {
            schema_changed |= normalize_run_identity(event)?;
        }
    }
    let needs_baseline = entries
        .iter()
        .any(|index| events[*index].get("step_budget_baseline").is_none());
    if !needs_baseline {
        return if schema_changed {
            Ok(Some(converted))
        } else {
            Ok(None)
        };
    }
    let first_present = entries
        .iter()
        .find(|index| events[**index].get("step_budget_baseline").is_some())
        .copied();
    let prefix_end = first_present.unwrap_or(events.len());
    // The legacy prefix must prove an exact ledger without inference:
    // retries and foreach iterations carry charges the step count cannot show.
    for event in &events[..prefix_end] {
        let kind = event.get("t").and_then(Value::as_str).unwrap_or("");
        if matches!(kind, "step_retry" | "foreach_iteration") {
            return Err(invalid(format!(
                "refuses to convert: `{kind}` precedes the first step_budget_baseline; missing charge records are not proof and the runtime reader must not infer them — retain the original journal and handle it manually outside the new reader"
            )));
        }
    }
    // Steps and charges before the first run entry can only be zero: the
    // first baseline of a fresh run is the zero ledger.
    let (leading_steps, leading_charges) = interval_totals(&events[..entries[0]])?;
    if leading_steps != 0 || leading_charges != 0 {
        return Err(invalid(format!(
            "refuses to convert: {leading_steps} step_started events and {leading_charges} in budget_charged amount precede the first run entry; missing charge records are not proof — retain the original journal and handle it manually outside the new reader"
        )));
    }
    // Every legacy run-entry interval must prove total budget_charged amount
    // equal to step_started count (both zero allowed).
    let prefix_entries: Vec<usize> = entries
        .iter()
        .copied()
        .take_while(|index| *index < prefix_end)
        .collect();
    for (position, window) in prefix_entries.iter().enumerate() {
        let next = prefix_entries
            .get(position + 1)
            .copied()
            .unwrap_or(prefix_end);
        let (steps, charges) = interval_totals(&events[window.saturating_add(1)..next])?;
        if steps != charges {
            return Err(invalid(format!(
                "refuses to convert: run-entry interval {} has {steps} step_started events but {charges} in budget_charged amount; missing charge records are not proof — retain the original journal and handle it manually outside the new reader",
                position.saturating_add(1)
            )));
        }
    }
    // Fill missing baselines in journal order with overflow-safe counters.
    let mut steps: u64 = 0;
    let mut charges: u64 = 0;
    // Ledger anchor from the most recent baseline (inserted or already present).
    let mut seed: Option<(u64, u64)> = None;
    for (index, event) in events.iter().enumerate() {
        let kind = event.get("t").and_then(Value::as_str).unwrap_or("");
        match kind {
            "run_started" | "run_resumed" => {
                if event.get("step_budget_baseline").is_none() {
                    if kind == "run_resumed" && seed.is_none() {
                        return Err(invalid(
                            "cannot resume without a prior step_budget_baseline; refusing offline conversion — retain the original journal and handle it manually outside the new reader".into(),
                        ));
                    }
                    let (used, charged) = match seed {
                        // Prefix entries share one cumulative ledger: the
                        // interval equality above proves steps == charges.
                        None => (steps, charges),
                        // After a present baseline, only the explicit ledger
                        // moves `used`; never the step count.
                        Some((seed_used, seed_charged)) => {
                            let delta = charges.checked_sub(seed_charged).ok_or_else(|| {
                                invalid("budget charge count precedes its step-budget baseline; refusing offline conversion".into())
                            })?;
                            let used = seed_used.checked_add(delta).ok_or_else(|| {
                                invalid("step-budget consumption overflowed; refusing offline conversion".into())
                            })?;
                            (used, charges)
                        }
                    };
                    let mut rewritten = converted[index].clone();
                    rewritten["step_budget_baseline"] = json!({
                        "version": api::STEP_BUDGET_BASELINE_VERSION,
                        "used": used,
                        "charged": charged,
                    });
                    converted[index] = rewritten;
                    seed = Some((used, charged));
                } else {
                    let baseline = event.get("step_budget_baseline").unwrap_or(&Value::Null);
                    let version = baseline.get("version").and_then(Value::as_u64);
                    if version != Some(u64::from(api::STEP_BUDGET_BASELINE_VERSION)) {
                        return Err(invalid(
                            "invalid step_budget_baseline: unsupported version; refusing offline conversion".into(),
                        ));
                    }
                    let used = baseline.get("used").and_then(Value::as_u64).ok_or_else(|| {
                        invalid(
                            "invalid step_budget_baseline: `used` must be a non-negative integer; refusing offline conversion".into(),
                        )
                    })?;
                    let charged =
                        baseline.get("charged").and_then(Value::as_u64).ok_or_else(|| {
                            invalid(
                                "invalid step_budget_baseline: `charged` must be a non-negative integer; refusing offline conversion".into(),
                            )
                        })?;
                    seed = Some((used, charged));
                }
            }
            "step_started" => {
                steps = steps.checked_add(1).ok_or_else(|| {
                    invalid("executed step count overflowed; refusing offline conversion".into())
                })?;
            }
            "budget_charged" => {
                let amount = charge_amount(event)?;
                charges = charges.checked_add(amount).ok_or_else(|| {
                    invalid("budget charge count overflowed; refusing offline conversion".into())
                })?;
            }
            _ => {}
        }
    }
    Ok(Some(converted))
}

/// Counts `step_started` events and sums `budget_charged` amounts in one slice.
fn interval_totals(events: &[Value]) -> Result<(u64, u64), JournalError> {
    let mut steps: u64 = 0;
    let mut charges: u64 = 0;
    for event in events {
        match event.get("t").and_then(Value::as_str) {
            Some("step_started") => {
                steps = steps.checked_add(1).ok_or_else(|| {
                    invalid("executed step count overflowed; refusing offline conversion".into())
                })?;
            }
            Some("budget_charged") => {
                let amount = charge_amount(event)?;
                charges = charges.checked_add(amount).ok_or_else(|| {
                    invalid("budget charge count overflowed; refusing offline conversion".into())
                })?;
            }
            _ => {}
        }
    }
    Ok((steps, charges))
}

/// A missing amount charges one step; a present amount must be a
/// non-negative integer, matching the fold.
fn charge_amount(event: &Value) -> Result<u64, JournalError> {
    match event.get("amount") {
        None => Ok(1),
        Some(value) => value.as_u64().ok_or_else(|| {
            invalid(
                "budget_charged amount must be a non-negative integer; refusing offline conversion"
                    .into(),
            )
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn test_limits() -> JournalLimits {
        JournalLimits {
            max_event_bytes: Some(1024 * 1024),
            max_total_bytes: Some(16 * 1024 * 1024),
            max_event_count: Some(1024),
            max_state_bytes: Some(16 * 1024 * 1024),
            scan_window_bytes: None,
        }
    }

    fn envelope(seq: u64, kind: &str, run_id: &str) -> Value {
        json!({
            "t": kind, "seq": seq, "ts": "2026-01-01T00:00:00Z", "run_id": run_id,
            "trace_id": "trace", "span_id": "span",
        })
    }

    fn legacy_started(seq: u64, run_id: &str) -> Value {
        let mut event = envelope(seq, "run_started", run_id);
        event["generator"] = json!("test@1");
        event["generator_path"] = json!("test");
        event["contract_sha256"] = json!("manifest");
        event["inputs"] = json!({});
        event["schema_version"] = json!(1);
        event
    }

    fn legacy_queued(seq: u64, run_id: &str) -> Value {
        let mut event = envelope(seq, "run_queued", run_id);
        event["generator"] = json!("test@1");
        event["generator_path"] = json!("test");
        event["contract_sha256"] = json!("manifest");
        event["inputs"] = json!({});
        event["schema_version"] = json!(1);
        event
    }

    fn legacy_resumed(seq: u64, run_id: &str) -> Value {
        envelope(seq, "run_resumed", run_id)
    }

    fn step(seq: u64, node: &str) -> Value {
        let mut event = envelope(seq, "step_started", "run");
        event["node"] = json!(node);
        event["type"] = json!("test");
        event["attempt"] = json!(1);
        event
    }

    fn charge(seq: u64, node: &str, amount: u64) -> Value {
        let mut event = envelope(seq, "budget_charged", "run");
        event["node"] = json!(node);
        event["amount"] = json!(amount);
        event
    }

    fn finished(seq: u64) -> Value {
        let mut event = envelope(seq, "run_finished", "run");
        event["status"] = json!("success");
        event
    }

    fn write_journal(dir: &std::path::Path, events: &[Value]) -> camino::Utf8PathBuf {
        let path = camino::Utf8PathBuf::from_path_buf(dir.join("journal.jsonl")).unwrap();
        let mut bytes = Vec::new();
        for event in events {
            bytes.extend_from_slice(&serde_json::to_vec(event).unwrap());
            bytes.push(b'\n');
        }
        std::fs::write(&path, &bytes).unwrap();
        path
    }

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "migrate-{label}-{}-{}",
            std::process::id(),
            uuid::Uuid::now_v7()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn converts_exact_ledger_with_resume() {
        for initial_baseline_present in [false, true] {
            let dir = temp_dir(if initial_baseline_present {
                "partial-resume"
            } else {
                "resume"
            });
            let mut started = legacy_started(1, "run");
            if initial_baseline_present {
                started["step_budget_baseline"] = json!({"version": 1, "used": 0, "charged": 0});
            }
            let events = vec![
                started,
                step(2, "a"),
                charge(3, "a", 1),
                step(4, "b"),
                charge(5, "b", 1),
                legacy_resumed(6, "run"),
                step(7, "c"),
                charge(8, "c", 1),
                finished(9),
            ];
            let path = write_journal(&dir, &events);
            let before = std::fs::read(&path).unwrap();
            assert!(migrate_step_budget_baselines(&path, test_limits(), |_, _| Ok(())).unwrap());
            let scan = read_journal_values(&path, test_limits()).unwrap();
            assert_eq!(
                scan.events[0]["schema_version"],
                api::JOURNAL_SCHEMA_VERSION
            );
            assert_eq!(scan.events[0]["elapsed_budget_mode"], "wall_clock");
            assert_eq!(scan.events[0]["step_budget_baseline"]["used"], 0);
            assert_eq!(scan.events[0]["step_budget_baseline"]["charged"], 0);
            assert_eq!(scan.events[5]["step_budget_baseline"]["used"], 2);
            assert_eq!(scan.events[5]["step_budget_baseline"]["charged"], 2);
            crate::RunState::fold_values(&scan.events).unwrap();
            // A second run is a no-op and leaves bytes untouched.
            let after_first = std::fs::read(&path).unwrap();
            assert_ne!(before, after_first);
            assert!(!migrate_step_budget_baselines(&path, test_limits(), |_, _| Ok(())).unwrap());
            assert_eq!(std::fs::read(&path).unwrap(), after_first);
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[test]
    fn refuses_mismatched_interval_without_modifying_the_journal() {
        let dir = temp_dir("mismatch");
        let events = vec![
            legacy_started(1, "run"),
            step(2, "a"),
            // No charge record: the ledger cannot be proved exactly.
            finished(3),
        ];
        let path = write_journal(&dir, &events);
        let before = std::fs::read(&path).unwrap();
        assert!(migrate_step_budget_baselines(&path, test_limits(), |_, _| Ok(())).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn refuses_retry_and_foreach_in_the_legacy_prefix_without_modifying_the_journal() {
        for kind in ["step_retry", "foreach_iteration"] {
            let dir = temp_dir(kind);
            let events = vec![
                legacy_started(1, "run"),
                step(2, "a"),
                charge(3, "a", 1),
                envelope(4, kind, "run"),
                charge(5, "a", 1),
                finished(6),
            ];
            let path = write_journal(&dir, &events);
            let before = std::fs::read(&path).unwrap();
            assert!(migrate_step_budget_baselines(&path, test_limits(), |_, _| Ok(())).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), before);
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[test]
    fn converts_legacy_queued_identity_without_a_started_entry() {
        let dir = temp_dir("queued-only");
        let path = write_journal(&dir, &[legacy_queued(1, "run")]);
        assert!(migrate_step_budget_baselines(&path, test_limits(), |_, _| Ok(())).unwrap());
        let scan = read_journal_values(&path, test_limits()).unwrap();
        assert_eq!(
            scan.events[0]["schema_version"],
            api::JOURNAL_SCHEMA_VERSION
        );
        assert_eq!(scan.events[0]["elapsed_budget_mode"], "wall_clock");
        crate::RunState::fold_values(&scan.events).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn refuses_unprovable_identity_versions_without_modifying_the_journal() {
        let mut schema_two_without_mode = legacy_started(1, "run");
        schema_two_without_mode["schema_version"] = json!(2);
        let mut schema_one_with_active_mode = legacy_started(1, "run");
        schema_one_with_active_mode["elapsed_budget_mode"] = json!("active_execution");
        for (label, event) in [
            ("schema-two-missing-mode", schema_two_without_mode),
            ("schema-one-active-mode", schema_one_with_active_mode),
        ] {
            let dir = temp_dir(label);
            let path = write_journal(&dir, &[event]);
            let before = std::fs::read(&path).unwrap();
            assert!(migrate_step_budget_baselines(&path, test_limits(), |_, _| Ok(())).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), before);
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[test]
    fn current_journal_is_a_no_op() {
        let dir = temp_dir("current");
        let events = vec![
            {
                let mut event = legacy_started(1, "run");
                event["schema_version"] = json!(api::JOURNAL_SCHEMA_VERSION);
                event["elapsed_budget_mode"] = json!("wall_clock");
                event["step_budget_baseline"] = json!({"version": 1, "used": 0, "charged": 0});
                event
            },
            step(2, "a"),
            charge(3, "a", 1),
            finished(4),
        ];
        let path = write_journal(&dir, &events);
        let before = std::fs::read(&path).unwrap();
        assert!(!migrate_step_budget_baselines(&path, test_limits(), |_, _| Ok(())).unwrap());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
