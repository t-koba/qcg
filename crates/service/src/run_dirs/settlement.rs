use crate::read_store::ReadStore;
use crate::summaries::run_meta_dir;
use crate::types::ServiceError;
use camino::{Utf8Path, Utf8PathBuf};
use engine::{JournalError, JournalWriter, RunState};
use serde_json::{Value, json};

use super::{control_dir, list_pending_cancel_controls_quiet};

pub(super) const UNRESOLVED_EFFECT_DETAIL: &str = "qcg has not proved that the effect stopped; unresolved external state remains journaled for manual reconciliation";

/// The run identity and journal path every settlement writes through.
fn journal_target(run_dir: &Utf8Path) -> Result<(&str, Utf8PathBuf), ServiceError> {
    let run_id = run_dir
        .file_name()
        .ok_or_else(|| ServiceError::invalid("run directory has no file name"))?;
    Ok((run_id, run_meta_dir(run_dir).join("journal.jsonl")))
}

/// Record a permanent fail-closed refusal for an unresolved container effect.
/// The caller holds the execution lease. A nonterminal run is settled with the
/// state-free `effect_unresolved` diagnostic first, then a failed `run_finished`,
/// in the same locked batch; a run that already has a terminal outcome keeps that
/// result byte-for-byte and gets only the `effect_unresolved` diagnostic.
/// The batch is selected under the journal lock so a terminal event is never
/// overwritten or duplicated. Only a static detail is written to the journal.
pub(crate) fn settle_unresolved_effect(run_dir: &Utf8Path) -> Result<(), ServiceError> {
    let (run_id, journal) = journal_target(run_dir)?;
    let bounds = ReadStore::resolve_bounds(run_dir)?;
    JournalWriter::append_events_with(&journal, run_id, bounds, None, |state| {
        Ok(if state.terminal.is_none() {
            // The diagnostic leads the batch so every durable prefix already
            // exposes the derived `unresolved_effect` flag
            // (`has_unresolved_effect_diagnostic() && !effects.is_empty()`):
            // a torn batch that stops after the first line still folds as
            // unresolved instead of as a clean terminal outcome. A prefix that
            // already carries the diagnostic (interrupted prior attempt) only
            // needs the terminal event; the diagnostic is never duplicated.
            let finished = (
                "run_finished",
                json!({
                    "status": "failed",
                    "metrics": {},
                    "reason": model::FailureDetail::new(
                        model::FailureCode::ExecutionFailed,
                        UNRESOLVED_EFFECT_DETAIL,
                    ),
                }),
            );
            if state.has_unresolved_effect_diagnostic() {
                vec![finished]
            } else {
                vec![
                    (
                        "effect_unresolved",
                        json!({ "detail": UNRESOLVED_EFFECT_DETAIL }),
                    ),
                    finished,
                ]
            }
        } else if state.has_unresolved_effect_diagnostic() {
            // An unresolved name-keyed effect is never closed, so every rescan
            // rediscovers this run. One durable diagnostic is enough; an empty
            // batch is a true no-op under the journal lock and stops unbounded
            // growth and repeated O(n) refolds.
            Vec::new()
        } else {
            // The existing terminal result stays authoritative; expose only
            // the same static diagnostic used for nonterminal refusal.
            vec![(
                "effect_unresolved",
                json!({ "detail": UNRESOLVED_EFFECT_DETAIL }),
            )]
        })
    })
    .map_err(ServiceError::journal)?;
    Ok(())
}

/// Preserve a cancel-mailbox scan failure inside journal-locked closures
/// without stringification: I/O (OS kind/code) stays `Io`, JSON stays `Json`,
/// and the string-carrying rejections keep their details in their typed
/// variants instead of collapsing to `InvalidEvent` text.
pub(crate) fn cancel_scan_as_journal(error: ServiceError) -> JournalError {
    match error {
        ServiceError::Io(io) => JournalError::Io(io),
        ServiceError::Json(json) => JournalError::Json(json),
        ServiceError::Invalid(detail) => JournalError::InvalidEvent(detail),
        ServiceError::PreconditionFailed(detail) => JournalError::PreconditionFailed(detail),
        ServiceError::InvalidAnswer(detail) => JournalError::InvalidAnswer(detail),
        other => JournalError::InvalidEvent(other.diagnostic_fields().0.into()),
    }
}

/// Attach the true scan operation/path to a mailbox I/O failure without
/// stringification: the `JournalIo` context survives
/// `cancel_scan_as_journal`/`map_settle_denial_error` so the settlement
/// owner can log the actual fault object instead of the journal path.
/// Display text, cause, kind and OS code are unchanged, so the public
/// `ApiError` mapping is unchanged.
pub(crate) fn cancel_scan_io(
    operation: &'static str,
    path: &Utf8Path,
    error: std::io::Error,
) -> ServiceError {
    let kind = error.kind();
    ServiceError::Io(std::io::Error::new(
        kind,
        engine::JournalIo {
            operation,
            path: path.to_owned(),
            source: error,
        },
    ))
}

/// Attribute a structural cancel-scan refusal to the mailbox inside the quiet
/// denial-settlement scan: the refusal carries no OS error, so the settle
/// site attaches the `JournalIo` context here (typed operation/path, never
/// string-inferred) so the settlement owner logs the controls path exactly
/// like an I/O scan fault. Display text is unchanged (the detail survives as
/// the I/O source message), so the public `ApiError` mapping is unchanged.
fn cancel_scan_refusal_as_journal(detail: String, dir: &Utf8Path) -> JournalError {
    let source = std::io::Error::other(detail);
    let kind = source.kind();
    JournalError::Io(std::io::Error::new(
        kind,
        engine::JournalIo {
            operation: "cancel_scan_directory",
            path: dir.to_owned(),
            source,
        },
    ))
}

/// Native control path for a scan I/O context: the probed file when it is
/// representable, otherwise the mailbox directory it was probed under.
pub(crate) fn cancel_scan_path(path: &std::path::Path, dir: &Utf8Path) -> Utf8PathBuf {
    Utf8PathBuf::from_path_buf(path.to_path_buf()).unwrap_or_else(|_| dir.to_owned())
}

/// Preserve a denial-settlement journal failure without stringification: the
/// ambiguous-settlement race stays `PreconditionFailed`, an invalid answer
/// stays `InvalidAnswer`, and I/O/JSON keep their typed sources through
/// `ServiceError::journal` instead of collapsing to `Invalid` text. Display
/// text is unchanged, so the public `ApiError` mapping is unchanged.
pub(super) fn map_settle_denial_error(error: JournalError) -> ServiceError {
    match error {
        JournalError::PreconditionFailed(detail) => ServiceError::PreconditionFailed(detail),
        JournalError::InvalidAnswer(detail) => ServiceError::InvalidAnswer(detail),
        error => ServiceError::journal(error),
    }
}

/// Complete only an unambiguous accepted denial. Selection and both appends
/// share the journal lock; every surviving prefix is retryable. This is process
/// crash reconciliation, not a power-loss transaction.
pub(crate) fn settle_confirmed_denial(
    run_dir: &Utf8Path,
    confirmation_id: &str,
    bounds: impl Into<engine::RunReadBounds>,
    event_sender: Option<tokio::sync::broadcast::Sender<api::RunEvent>>,
) -> Result<(), ServiceError> {
    let (run_id, path) = journal_target(run_dir)?;
    let bounds = bounds.into();
    JournalWriter::append_events_with(&path, run_id, bounds, event_sender, |state| {
        let ambiguous = || {
            JournalError::PreconditionFailed(
                "accepted denial identity or settlement is ambiguous".into(),
            )
        };
        // Quiet scan: a mailbox fault is the settlement owner's single
        // diagnostic (with the typed scan target below), never a second
        // scan warn misattributed to the journal. Structural refusals carry
        // no OS error, so the settle site attaches the mailbox operation/path
        // here (typed, never string-inferred) to match I/O faults; genuine
        // journal failures keep the journal path.
        if !list_pending_cancel_controls_quiet(run_dir)
            .map_err(|error| match error {
                ServiceError::Invalid(detail) => {
                    cancel_scan_refusal_as_journal(detail, &control_dir(run_dir))
                }
                error => cancel_scan_as_journal(error),
            })?
            .is_empty()
            || state.confirmations.get(confirmation_id) != Some(&false)
        {
            return Err(ambiguous());
        }
        // Reconstruct the exact prompt at acceptance, not a current generator
        // or an id-only guess. The extra bounded scan is only for denial
        // settlement; ordinary reads and approvals do not retain this history.
        let values = engine::read_journal_values(&path, bounds.journal)?.events;
        let mut prefix = RunState::default();
        let mut accepted = None;
        for (index, value) in values.iter().enumerate() {
            if value.get("t").and_then(Value::as_str) == Some("user_confirmed")
                && value.get("confirmation_id").and_then(Value::as_str) == Some(confirmation_id)
                && value.get("approved").and_then(Value::as_bool) == Some(false)
            {
                let Some(engine::Interaction::Confirmation { confirm }) = prefix.settled_pending()
                else {
                    return Err(ambiguous());
                };
                if confirm.id != confirmation_id
                    || prefix.terminal.is_some()
                    || prefix.cancel_requested
                    || prefix.confirmations.contains_key(confirmation_id)
                {
                    return Err(ambiguous());
                }
                accepted = Some((index, confirm.clone()));
                break;
            }
            prefix.apply(value)?;
        }
        let (index, confirm) = accepted.ok_or_else(ambiguous)?;
        let side_effect = json!({
            "kind": confirm.kind,
            "target": confirm.target,
            "decision": "denied_by_user",
        });
        let finished = json!({
            "status": "failed",
            "metrics": {},
            "reason": model::FailureDetail::new(
                model::FailureCode::ExecutionFailed, "side effect denied by user",
            ),
        });
        let settlement = [("side_effect", side_effect), ("run_finished", finished)];
        let suffix = &values[index + 1..];
        if suffix.len() > settlement.len() {
            return Err(ambiguous());
        }
        for (value, (kind, payload)) in suffix.iter().zip(&settlement) {
            if value.get("t").and_then(Value::as_str) != Some(*kind)
                || !payload
                    .as_object()
                    .ok_or_else(ambiguous)?
                    .iter()
                    // Terminal metrics are stamped by the writer, not part of
                    // the denial identity. Duration cannot be replayed later.
                    .all(|(key, expected)| key == "metrics" || value.get(key) == Some(expected))
                || !value.as_object().ok_or_else(ambiguous)?.keys().all(|key| {
                    payload.get(key).is_some()
                        || matches!(
                            key.as_str(),
                            "t" | "ts" | "seq" | "run_id" | "trace_id" | "span_id"
                        )
                })
            {
                return Err(ambiguous());
            }
        }
        Ok(settlement.into_iter().skip(suffix.len()).collect())
    })
    .map_err(map_settle_denial_error)?;
    Ok(())
}
