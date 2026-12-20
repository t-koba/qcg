use super::{ApiHttpError, AppState, ReadContext};
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::IntoResponse as _;
use axum::response::Response;
use axum::response::sse::{Event, KeepAlive, Sse};
use futures_util::StreamExt as FuturesStreamExt;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Serialize a run event for SSE. Only durable run events establish a
/// browser reconnection cursor: transport markers can have a diagnostic seq
/// from a different producer/cursor and must never rewrite Last-Event-ID.
pub(super) fn sse_event_for_run_event(run_id: &str, event: &api::RunEvent) -> (Event, bool) {
    let seq = event.seq;
    let is_marker = matches!(
        event.kind.as_str(),
        "lagged" | api::STREAM_ERROR_KIND | api::SHUTDOWN_KIND
    );
    match serde_json::to_string(event) {
        Ok(data) => {
            let frame = Event::default().data(data);
            (
                if is_marker {
                    frame
                } else {
                    frame.id(seq.to_string())
                },
                false,
            )
        }
        Err(error) => {
            tracing::error!(
                diagnostic_code = "sse_event_serialization_failed",
                operation = "serialize_event",
                run_id, seq,
                cause = ?error.classify(),
                "closing SSE stream after an unserializable event"
            );
            let marker = serde_json::json!({
                "seq": seq,
                "kind": api::STREAM_ERROR_KIND,
                "data": {"reason": "unserializable event"},
            });
            let data = serde_json::to_string(&marker)
                .unwrap_or_else(|_| r#"{"kind":"stream_error"}"#.to_string());
            (
                Event::default().event(api::STREAM_ERROR_KIND).data(data),
                true,
            )
        }
    }
}

/// Tracks whether the stream is already terminated: queue lifecycle events
/// reopen it, terminal and failure events close it. Shared by the history
/// drain and the live scan so shutdown-marker suppression agrees on both.
fn note_terminal_kind(kind: &str, terminal: &AtomicBool) {
    if api::is_terminal_event_kind(kind) || kind == api::STREAM_ERROR_KIND {
        terminal.store(true, Ordering::SeqCst);
    } else if matches!(kind, "run_queued" | "run_started" | "run_resumed") {
        terminal.store(false, Ordering::SeqCst);
    }
}

pub(crate) async fn run_events(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(run_events_response(state, id, headers))
        .await
}

async fn run_events_response(
    state: Arc<AppState>,
    id: String,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    let read = ReadContext::current();
    // `Last-Event-ID` is a plain unsigned journal seq. Surrounding
    // whitespace is trimmed for robustness; multi-value, weak-validator,
    // and `*` forms are not cursors and are rejected (E12).
    let mut cursor_values = headers.get_all("last-event-id").iter();
    let cursor_value = cursor_values.next();
    if cursor_values.next().is_some() {
        return Err(ApiHttpError::bad_request(
            "Last-Event-ID must be a single value",
        ));
    }
    let after_seq = cursor_value
        .map(|value| value.to_str())
        .transpose()
        .map_err(|_| ApiHttpError::bad_request("Last-Event-ID must be valid ASCII"))?
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::parse::<u64>)
        .transpose()
        .map_err(|_| ApiHttpError::bad_request("Last-Event-ID must be an unsigned integer"))?
        .unwrap_or(0);
    let shutdown = state.shutdown.clone();
    // Drain path (E05): when shutdown already started, do NOT create a new
    // shared poller via `subscribe_with_cursor`. Serve history-then-close
    // from the journal file directly (no poller, no live tail) plus the
    // shutdown marker, so draining never spawns work that outlives the
    // drain. Cursor filtering and future-cursor clamping mirror the live
    // path so resume semantics stay identical.
    if shutdown.is_cancelled() {
        let (history, terminal_seen, last_delivered) = state
            .service
            .history_events(&id, after_seq)
            .await
            .map_err(|e| ApiHttpError::from_api("run_events", e))?;
        let terminal_flag = Arc::new(AtomicBool::new(terminal_seen));
        let terminal_for_history = terminal_flag.clone();
        let history_stream = history.map(move |event| {
            note_terminal_kind(&event.kind, &terminal_for_history);
            let (frame, serialization_failed) = sse_event_for_run_event(&read.run_id, &event);
            if serialization_failed {
                terminal_for_history.store(true, Ordering::SeqCst);
            }
            Ok(frame)
        });
        // The history is final, so the marker's next seq is fixed.
        let marker = shutdown_marker_stream_dynamic(
            shutdown.clone(),
            Arc::new(AtomicU64::new(last_delivered)),
            terminal_flag,
        );
        return Ok(Sse::new(history_stream.chain(marker))
            .keep_alive(KeepAlive::default())
            .into_response());
    }
    // Cursor filtering and future-cursor clamping happen inside
    // subscribe_with_cursor; every event below is unseen (E12). A drain
    // close ends the stream with an explicit `shutdown` marker event so
    // clients distinguish shutdown from truncation: a terminal close is
    // always preceded by its terminal event, a shutdown close by the marker,
    // and a truncation by neither (E05).
    let shutdown_for_stream = shutdown.clone();
    // Shared drain state for the live path (E05): the scan below records
    // the last delivered seq and whether a terminal event was sent; the
    // chained marker reads both so it reports the next seq as diagnostics
    // (with no SSE id, preserving the browser cursor) and is suppressed when
    // a terminal already closed the stream.
    let terminal_seen = Arc::new(AtomicBool::new(false));
    let last_delivered = Arc::new(AtomicU64::new(after_seq));
    let terminal_for_scan = terminal_seen.clone();
    let delivered_for_scan = last_delivered.clone();
    let stream = state
        .service
        .subscribe_with_cursor(id, after_seq)
        .await
        .map_err(|e| ApiHttpError::from_api("run_events", e))?
        // A long-lived SSE connection must not hold graceful drain open:
        // closing the token ends every stream at shutdown (E05).
        .take_until(async move { shutdown_for_stream.cancelled().await })
        // The service closes terminal streams after unread history, including
        // any observation records following the terminal event.
        // An unserializable event is a bug, not a gap to paper over: close
        // the stream instead of silently continuing without it.
        .scan(false, move |done, event| {
            if *done {
                return std::future::ready(None);
            }
            // A `stream_error` marker ends the stream after delivery like a
            // terminal event, but it is a failure-close, never a normal
            // outcome: consumers distinguish it by kind (E05).
            let is_failure = event.kind == api::STREAM_ERROR_KIND;
            note_terminal_kind(&event.kind, &terminal_for_scan);
            *done = is_failure;
            delivered_for_scan.store(event.seq, Ordering::SeqCst);
            let (frame, serialization_failed) = sse_event_for_run_event(&read.run_id, &event);
            if serialization_failed {
                *done = true;
                terminal_for_scan.store(true, Ordering::SeqCst);
            }
            std::future::ready(Some(Some(Ok(frame))))
        })
        .filter_map(std::future::ready);
    // Shutdown marker: when the stream above ends via the shutdown token,
    // emit one terminal `shutdown` event before closing so clients
    // distinguish shutdown from truncation (E05). Suppressed when the main
    // stream already delivered a terminal event (no double termination).
    // The marker deliberately carries no SSE id: a named event with an id
    // would advance the browser's reconnection cursor even without a
    // listener, skipping the next real run event. Its diagnostic `seq` is
    // resolved at close time from `last_delivered`, never frozen at subscribe.
    let stream = stream.chain(shutdown_marker_stream_dynamic(
        shutdown,
        last_delivered,
        terminal_seen,
    ));
    Ok(Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response())
}
/// Seq-aware shutdown marker (E05): the marker carries the next seq after
/// the last delivered event as diagnostic JSON data, but no SSE id. A named
/// event with an id would advance the browser's reconnection cursor even
/// without a listener, losing the next real run event on resume. Suppressed
/// when a terminal event already closed the stream (no double termination).
/// The seq is read at close time from `last_delivered`, so live events that
/// flowed before the drain are reflected.
pub(super) fn shutdown_marker_stream_dynamic(
    shutdown: tokio_util::sync::CancellationToken,
    last_delivered: Arc<AtomicU64>,
    terminal_seen: Arc<AtomicBool>,
) -> impl tokio_stream::Stream<Item = Result<Event, Infallible>> {
    // Exactly one immediate check, never a wait: the marker only follows a
    // stream that already ended, and must not keep a non-drain close open.
    futures_util::stream::once(async move {
        if !shutdown.is_cancelled() || terminal_seen.load(Ordering::SeqCst) {
            return None;
        }
        let seq = last_delivered.load(Ordering::SeqCst).saturating_add(1);
        let data = serde_json::json!({
            "seq": seq,
            "kind": api::SHUTDOWN_KIND,
            "data": {"reason": "server is shutting down"},
        });
        let text =
            serde_json::to_string(&data).unwrap_or_else(|_| r#"{"kind":"shutdown"}"#.to_string());
        Some(Ok(Event::default().event(api::SHUTDOWN_KIND).data(text)))
    })
    .filter_map(std::future::ready)
}
