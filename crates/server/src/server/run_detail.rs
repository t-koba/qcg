use super::config::AppState;
use super::error::{ApiHttpError, ReadContext};
use super::idempotency::{IdempotentCall, with_idempotency};
use anyhow::Result;
use api::{AnswerPayload, ConfirmDecision};
use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::{OriginalUri, Path, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::IntoResponse as _;
use axum::response::Response;
use axum::response::sse::{Event, KeepAlive, Sse};
use futures_util::StreamExt as FuturesStreamExt;
use std::convert::Infallible;
use std::io::{self, Write};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::sync::mpsc;
pub(crate) async fn run_snapshot(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(async {
            // Bounded snapshot body shares the dedicated 16 MiB/1,000 profile; over-limit fails 413 before ETag/304.
            let snapshot = state
                .service
                .snapshot_with_limits(id, &state.artifact_limits)
                .await
                .map_err(|e| ApiHttpError::from_api("run_snapshot", e))?;
            reserved_json_response(&state, &headers, &snapshot)
        })
        .await
}
pub(crate) async fn invalidate_run(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(request): Json<api::InvalidateRun>,
) -> Result<Json<api::RunInvalidation>, ApiHttpError> {
    Ok(Json(
        state
            .service
            .invalidate_run(&id, request)
            .await
            .map_err(|e| ApiHttpError::from_api("invalidate_run", e))?,
    ))
}
pub(crate) async fn delete_run(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiHttpError> {
    state
        .service
        .delete_run(&id)
        .await
        .map_err(|e| ApiHttpError::from_api("delete_run", e))?;
    Ok(StatusCode::NO_CONTENT)
}
pub(crate) async fn read_run_bundle(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(async {
            let limits = state.artifact_limits.effective();
            let parts = state
                .service
                .run_bundle_parts(&id, &limits)
                .await
                .map_err(|e| ApiHttpError::from_api("read_run_bundle", e))?;
            let body = archive_body(
                state.shutdown.clone(),
                "bundle",
                "bundle_stream_failed",
                move |writer| service::write_run_bundle_stream_with_limits(&parts, writer, &limits),
            );
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/zip")
                .header(
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"{id}-bundle.zip\""),
                )
                .header(header::CACHE_CONTROL, "no-store")
                .body(body)
                .map_err(|e| ApiHttpError::internal("read_run_bundle", e))
        })
        .await
}
pub(crate) async fn answer_run(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((id, question_id)): Path<(String, String)>,
    Json(payload): Json<AnswerPayload>,
) -> Result<Response, ApiHttpError> {
    let mut body = Vec::with_capacity(question_id.len() + 1);
    body.extend_from_slice(question_id.as_bytes());
    body.push(0);
    body.extend_from_slice(
        &serde_json::to_vec(&payload).map_err(|e| ApiHttpError::internal("answer_run", e))?,
    );
    with_idempotency(IdempotentCall {
        state: &state,
        headers: &headers,
        scope: "answer",
        target: &id,
        body: &body,
        digest_context: None,
        created: false,
        reserved_run_id: Some(id.clone()),
        // The target id rides in the pending claim for uniformity (E02).
        // Reject on mismatch instead of ignoring it: executing a different
        // run than reserved could never commit.
        execute: |context| async {
            let reserved = context.reserved_run_id;
            match reserved {
                Some(reserved) if reserved == id => state
                    .service
                    .answer(id.clone(), question_id.clone(), payload)
                    .await
                    .map(|()| id.clone()),
                _ => Err(api::ApiError::Internal {
                    detail: "idempotency reservation does not match the target run".into(),
                }),
            }
        },
    })
    .await
}
pub(crate) async fn confirm_run(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((id, confirmation_id)): Path<(String, String)>,
    Json(decision): Json<ConfirmDecision>,
) -> Result<Response, ApiHttpError> {
    let mut body = Vec::with_capacity(confirmation_id.len() + 1);
    body.extend_from_slice(confirmation_id.as_bytes());
    body.push(0);
    body.extend_from_slice(
        &serde_json::to_vec(&decision).map_err(|e| ApiHttpError::internal("confirm_run", e))?,
    );
    with_idempotency(IdempotentCall {
        state: &state,
        headers: &headers,
        scope: "confirm",
        target: &id,
        body: &body,
        digest_context: None,
        created: false,
        reserved_run_id: Some(id.clone()),
        // Reservation check mirrors `answer_run` (E02).
        execute: |context| async {
            let reserved = context.reserved_run_id;
            match reserved {
                Some(reserved) if reserved == id => state
                    .service
                    .confirm(id.clone(), confirmation_id.clone(), decision)
                    .await
                    .map(|()| id.clone()),
                _ => Err(api::ApiError::Internal {
                    detail: "idempotency reservation does not match the target run".into(),
                }),
            }
        },
    })
    .await
}
pub(crate) async fn cancel_run(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response, ApiHttpError> {
    with_idempotency(IdempotentCall {
        state: &state,
        headers: &headers,
        scope: "cancel",
        target: &id,
        body: &[],
        digest_context: None,
        created: false,
        reserved_run_id: Some(id.clone()),
        // Reservation check mirrors `answer_run` (E02).
        execute: |context| async {
            let reserved = context.reserved_run_id;
            match reserved {
                Some(reserved) if reserved == id => match context.operation_id {
                    Some(operation_id) => {
                        state
                            .service
                            .cancel_with_operation_id(id.clone(), operation_id)
                            .await
                    }
                    None => state.service.cancel(id.clone()).await,
                }
                .map(|()| id.clone()),
                _ => Err(api::ApiError::Internal {
                    detail: "idempotency reservation does not match the target run".into(),
                }),
            }
        },
    })
    .await
}
pub(crate) async fn cancel_run_from_path(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(path_id): Path<String>,
) -> Result<Response, ApiHttpError> {
    let Some(id) = path_id.strip_suffix(":cancel").filter(|id| !id.is_empty()) else {
        return Err(ApiHttpError::new(
            StatusCode::NOT_FOUND,
            "Resource not found",
            "not_found",
            format!("route `POST /api/runs/{path_id}` was not found"),
            format!("/api/runs/{path_id}"),
            Vec::new(),
        ));
    };
    cancel_run(State(state), headers, Path(id.to_string())).await
}
pub(crate) async fn dispatch_fallback(
    method: Method,
    original_uri: OriginalUri,
) -> Result<Response, ApiHttpError> {
    Err(ApiHttpError::new(
        StatusCode::NOT_FOUND,
        "Resource not found",
        "not_found",
        format!("route `{method} {}` was not found", original_uri.path()),
        original_uri.path(),
        Vec::new(),
    ))
}
pub(crate) fn unsafe_generator_asset_path(path: &str) -> bool {
    let Some((prefix, asset_path)) = path.split_once("/assets/") else {
        return false;
    };
    if !prefix.starts_with("/api/generators/") {
        return false;
    }
    let encoded = asset_path.to_ascii_lowercase();
    !policy::is_safe_relative_path(asset_path)
        || encoded.contains("%2e")
        || encoded.contains("%2f")
        || encoded.contains("%5c")
}
/// Serialize a run event for SSE. Only durable run events establish a
/// browser reconnection cursor: transport markers can have a diagnostic seq
/// from a different producer/cursor and must never rewrite Last-Event-ID.
fn sse_event_for_run_event(run_id: &str, event: &api::RunEvent) -> (Event, bool) {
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
        let terminal_flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(terminal_seen));
        let terminal_for_history = terminal_flag.clone();
        let history_stream = history.map(move |event| {
            if api::is_terminal_event_kind(&event.kind) || event.kind == api::STREAM_ERROR_KIND {
                terminal_for_history.store(true, std::sync::atomic::Ordering::Relaxed);
            } else if matches!(
                event.kind.as_str(),
                "run_queued" | "run_started" | "run_resumed"
            ) {
                terminal_for_history.store(false, std::sync::atomic::Ordering::Relaxed);
            }
            let (frame, serialization_failed) = sse_event_for_run_event(&read.run_id, &event);
            if serialization_failed {
                terminal_for_history.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            Ok(frame)
        });
        let marker = shutdown_marker_stream_with_seq(
            shutdown.clone(),
            last_delivered.saturating_add(1),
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
    let terminal_seen = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let last_delivered = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(after_seq));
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
            let is_terminal = api::is_terminal_event_kind(event.kind.as_str()) || is_failure;
            *done = is_failure;
            if matches!(
                event.kind.as_str(),
                "run_queued" | "run_started" | "run_resumed"
            ) {
                terminal_for_scan.store(false, std::sync::atomic::Ordering::SeqCst);
            }
            if is_terminal {
                terminal_for_scan.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            delivered_for_scan.store(event.seq, std::sync::atomic::Ordering::SeqCst);
            let (frame, serialization_failed) = sse_event_for_run_event(&read.run_id, &event);
            if serialization_failed {
                *done = true;
                terminal_for_scan.store(true, std::sync::atomic::Ordering::SeqCst);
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
fn shutdown_marker_stream_dynamic(
    shutdown: tokio_util::sync::CancellationToken,
    last_delivered: std::sync::Arc<std::sync::atomic::AtomicU64>,
    terminal_seen: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> impl tokio_stream::Stream<Item = Result<Event, Infallible>> {
    let shutdown_for_marker = shutdown.clone();
    futures_util::stream::unfold(false, move |emitted| {
        let shutdown = shutdown_for_marker.clone();
        let last_delivered = last_delivered.clone();
        let terminal_seen = terminal_seen.clone();
        async move {
            if emitted || !shutdown.is_cancelled() {
                return None;
            }
            // A terminal event already closed the stream: suppress the
            // shutdown marker so clients never observe double termination
            // (E05).
            if terminal_seen.load(std::sync::atomic::Ordering::SeqCst) {
                return None;
            }
            let seq = last_delivered
                .load(std::sync::atomic::Ordering::SeqCst)
                .saturating_add(1);
            let data = serde_json::json!({
                "seq": seq,
                "kind": api::SHUTDOWN_KIND,
                "data": {"reason": "server is shutting down"},
            });
            let text = serde_json::to_string(&data)
                .unwrap_or_else(|_| r#"{"kind":"shutdown"}"#.to_string());
            Some((
                Some(Ok(Event::default().event(api::SHUTDOWN_KIND).data(text))),
                true,
            ))
        }
    })
    .filter_map(std::future::ready)
}
/// Static-seq marker for the history-only drain path (E05): the last
/// delivered seq is already final (no live tail), so the next seq is frozen
/// at stream construction. Terminal suppression still applies.
fn shutdown_marker_stream_with_seq(
    shutdown: tokio_util::sync::CancellationToken,
    next_seq: u64,
    terminal_seen: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> impl tokio_stream::Stream<Item = Result<Event, Infallible>> {
    let last = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(
        next_seq.saturating_sub(1),
    ));
    shutdown_marker_stream_dynamic(shutdown, last, terminal_seen)
}
pub(crate) async fn run_artifacts(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(async {
            let (manifest, _) = state
                .service
                .artifact_manifest_with_limits(&id, Some(&state.artifact_limits))
                .await
                .map_err(|e| ApiHttpError::from_api("run_artifacts", e))?;
            reserved_json_response(&state, &headers, &manifest)
        })
        .await
}
fn reserved_json_response(
    state: &AppState,
    headers: &HeaderMap,
    value: &impl serde::Serialize,
) -> Result<Response, ApiHttpError> {
    let (body, reservation) = super::artifact_response::serialize_json(
        value,
        state.artifact_limits.effective().max_bytes.unwrap(),
        &state.artifact_response_budget,
    )?;
    // The validator names the exact bytes, not a run sequence or manifest file.
    let served = body_etag(&body);
    conditional_response_with_etag(
        headers,
        reservation.into_body(body),
        "application/json",
        &served,
    )
}
/// The exact-body ETag shared by every conditional JSON endpoint, so a
/// digest change can never diverge between snapshot and artifact paths
/// (E16). Single hash: callers pass bytes, never a precomputed validator.
pub(crate) fn body_etag(body: &[u8]) -> String {
    use sha2::{Digest as _, Sha256};
    weak_etag(&hex::encode(Sha256::digest(body)))
}
fn weak_etag(value: &str) -> String {
    format!("W/\"{value}\"")
}
/// Parsed `If-None-Match` precondition (RFC 7232).
enum IfNoneMatch {
    Absent,
    Star,
    Tags(Vec<Vec<u8>>),
}
/// Parses `If-None-Match` fail-closed: `*` alone, or a comma-separated
/// entity-tag list where each entry is `[W/]"opaque-tag"`. Empty list members
/// are ignored around valid tags, but a list with no tags, a bare `*` inside a
/// list, lowercase `w/`, missing quotes, or a control-containing opaque tag
/// returns 400 instead of falling through to 200 (E16). Commas and obs-text
/// inside quoted opaque tags, and empty opaque tags, are valid. Repeated fields
/// are combined before parsing.
fn parse_if_none_match(headers: &HeaderMap) -> Result<IfNoneMatch, ApiHttpError> {
    let invalid = || {
        ApiHttpError::bad_request("If-None-Match must be `*` or a comma-separated entity-tag list")
    };
    let mut none_match = Vec::new();
    let mut present = false;
    for value in headers.get_all(header::IF_NONE_MATCH).iter() {
        if present {
            none_match.push(b',');
        }
        present = true;
        none_match.extend_from_slice(value.as_bytes());
    }
    if !present {
        return Ok(IfNoneMatch::Absent);
    }
    let mut start = 0;
    let mut end = none_match.len();
    while matches!(none_match.get(start), Some(b' ' | b'\t')) {
        start += 1;
    }
    while end > start && matches!(none_match[end - 1], b' ' | b'\t') {
        end -= 1;
    }
    let bytes = &none_match[start..end];
    if bytes.is_empty() {
        return Err(invalid());
    }
    if bytes == b"*" {
        return Ok(IfNoneMatch::Star);
    }
    let mut tags = Vec::new();
    let mut cursor = 0;
    while cursor < bytes.len() {
        while matches!(bytes.get(cursor), Some(b' ' | b'\t')) {
            cursor += 1;
        }
        if cursor == bytes.len() {
            break;
        }
        if bytes[cursor] == b',' {
            cursor += 1;
            continue;
        }
        if bytes[cursor..].starts_with(b"W/") {
            cursor += 2;
        }
        if bytes.get(cursor) != Some(&b'"') {
            return Err(invalid());
        }
        cursor += 1;
        let tag_start = cursor;
        while cursor < bytes.len() && bytes[cursor] != b'"' {
            let byte = bytes[cursor];
            if !(byte == 0x21 || (0x23..=0x7e).contains(&byte) || byte >= 0x80) {
                return Err(invalid());
            }
            cursor += 1;
        }
        if cursor == bytes.len() {
            return Err(invalid());
        }
        tags.push(bytes[tag_start..cursor].to_vec());
        cursor += 1;
        while matches!(bytes.get(cursor), Some(b' ' | b'\t')) {
            cursor += 1;
        }
        if cursor == bytes.len() {
            break;
        }
        if bytes[cursor] != b',' {
            return Err(invalid());
        }
        cursor += 1;
    }
    if tags.is_empty() {
        return Err(invalid());
    }
    Ok(IfNoneMatch::Tags(tags))
}
fn tag_list_matches(tags: &[Vec<u8>], current_opaque: &str) -> bool {
    tags.iter()
        .any(|tag| tag.as_slice() == current_opaque.as_bytes())
}
/// Weak comparison of a current opaque tag against a parsed precondition:
/// `*` matches any existing representation, otherwise any listed tag equal
/// to the current one matches (E16).
fn if_none_match_matches(precondition: &IfNoneMatch, current_opaque: &str) -> bool {
    match precondition {
        IfNoneMatch::Absent => false,
        IfNoneMatch::Star => true,
        IfNoneMatch::Tags(tags) => tag_list_matches(tags, current_opaque),
    }
}
/// Current opaque tag from a weak ETag value (`W/"..."` or `"..."`).
fn current_opaque_tag(etag: &str) -> String {
    etag.trim()
        .trim_start_matches("W/")
        .trim_matches('"')
        .to_string()
}
/// Single conditional-bytes entry point (E16): callers pass the exact
/// bytes to serve plus the content type; the validator is the exact-body
/// digest computed once here, so no caller-supplied ETag can diverge from
/// the body and the hash runs exactly once total. Supports `If-None-Match`
/// lists and weak comparison per RFC 7232: any listed validator matching
/// the current ETag (weakly) yields 304. Syntactically invalid validators
/// fail closed with 400 instead of falling through to 200: a malformed
/// precondition must surface, never silently cache-bypass (E16).
pub(crate) fn conditional_response(
    headers: &HeaderMap,
    body: Vec<u8>,
    content_type: &'static str,
) -> Result<Response, ApiHttpError> {
    // Single hash total (E16): the served validator is the exact-body
    // digest computed here; there is no caller ETag arg to discard or
    // diverge.
    let served = body_etag(&body);
    conditional_response_with_etag(headers, body, content_type, &served)
}
/// Core conditional responder sharing one precomputed validator (E16):
/// [`conditional_response`] funnels here so the hash runs exactly once per
/// response. `served` must be `body_etag(&body)`.
fn conditional_response_with_etag(
    headers: &HeaderMap,
    body: impl Into<Body>,
    content_type: &'static str,
    served: &str,
) -> Result<Response, ApiHttpError> {
    let precondition = parse_if_none_match(headers)?;
    if if_none_match_matches(&precondition, &current_opaque_tag(served)) {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, served)
            .header(header::CACHE_CONTROL, "no-store")
            .body(Body::empty())
            .map_err(|e| ApiHttpError::internal("conditional_response_with_etag", e));
    }
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ETAG, served)
        .header(header::CACHE_CONTROL, "no-store")
        .body(body.into())
        .map_err(|e| ApiHttpError::internal("conditional_response_with_etag", e))
}
/// Budget-guarded conditional JSON body (generator detail): the caller has
/// already counted and reserved the exact serialized size from the aggregate
/// response budget. The reservation moves into the 200 body and stays held
/// while the body is unpolled; a 304 or a builder error drops the `Body`
/// without retaining bytes, releasing the reservation. The validator is the
/// exact-body digest computed once here, so no caller-supplied ETag can
/// diverge from the served bytes.
pub(crate) fn reserved_conditional_response(
    headers: &HeaderMap,
    body: Vec<u8>,
    reservation: super::artifact_response::Reservation,
    content_type: &'static str,
) -> Result<Response, ApiHttpError> {
    let served = body_etag(&body);
    conditional_response_with_etag(headers, reservation.into_body(body), content_type, &served)
}
/// Exact-body validator response shared by conditional reads and mutation
/// responses: one builder so status-only callers cannot diverge the
/// validator, content type, or cache headers (E16). `location` carries an
/// optional `Location` header for creations.
pub(crate) fn json_response_with_etag(
    status: StatusCode,
    body: Vec<u8>,
    reservation: Option<super::artifact_response::Reservation>,
    location: Option<String>,
) -> Result<Response, ApiHttpError> {
    let etag = body_etag(&body);
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ETAG, etag)
        .header(header::CACHE_CONTROL, "no-store");
    if let Some(location) = location {
        builder = builder.header(header::LOCATION, location);
    }
    builder
        .body(match reservation {
            Some(reservation) => reservation.into_body(body),
            None => Body::from(body),
        })
        .map_err(|e| ApiHttpError::internal("json_response_with_etag", e))
}
/// HTTP range decimals are unbounded; saturation preserves comparisons with the
/// u64 representation size without accepting signs or overflowing.
fn range_decimal(value: &str) -> Option<u64> {
    if value.is_empty() {
        return None;
    }
    let mut parsed = 0_u64;
    for digit in value.bytes() {
        if !digit.is_ascii_digit() {
            return None;
        }
        parsed = parsed
            .saturating_mul(10)
            .saturating_add(u64::from(digit - b'0'));
    }
    Some(parsed)
}
/// Single byte ranges only; unsupported units, multipart, and repeated Range
/// field lines fall back to a full response. Partial delivery also requires one
/// exact strong If-Range validator; duplicate or mismatching values fall back.
fn artifact_range(headers: &HeaderMap, etag: &str, size: u64) -> Result<Option<(u64, u64)>, ()> {
    let if_range_values = headers.get_all(header::IF_RANGE);
    let mut if_range_values = if_range_values.iter();
    if if_range_values
        .next()
        .is_some_and(|value| if_range_values.next().is_some() || value.to_str().ok() != Some(etag))
    {
        return Ok(None);
    }
    let range_values = headers.get_all(header::RANGE);
    let mut range_values = range_values.iter();
    let Some(value) = range_values.next().and_then(|v| v.to_str().ok()) else {
        return Ok(None);
    };
    if range_values.next().is_some() {
        return Ok(None);
    }
    let Some((unit, value)) = value.split_once('=') else {
        return Ok(None);
    };
    if !unit.eq_ignore_ascii_case("bytes") {
        return Ok(None);
    }
    if value.contains(',') {
        return Ok(None);
    }
    let Some((start, end)) = value.split_once('-') else {
        return Ok(None);
    };
    if size == 0 {
        return Err(());
    }
    if start.is_empty() {
        let suffix = range_decimal(end).ok_or(())?;
        if suffix == 0 {
            return Err(());
        }
        return Ok(Some((size.saturating_sub(suffix), size - 1)));
    }
    let start = range_decimal(start).ok_or(())?;
    let end = if end.is_empty() {
        size - 1
    } else {
        range_decimal(end).ok_or(())?.min(size - 1)
    };
    if start >= size || end < start {
        return Err(());
    }
    Ok(Some((start, end)))
}
pub(crate) async fn read_artifact(
    State(state): State<Arc<AppState>>,
    Path((id, path)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, Some(&path))
        .scope(read_artifact_response(state, id, path, headers))
        .await
}

async fn read_artifact_response(
    state: Arc<AppState>,
    id: String,
    path: String,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    let content_disposition = content_disposition_attachment(&path);
    let (artifact, file) = state
        .service
        .read_artifact_with_limits(id, path, &state.artifact_limits)
        .await
        .map_err(|e| ApiHttpError::from_api("read_artifact", e))?;
    let strong_etag = format!("\"{}\"", artifact.sha256);
    let precondition = parse_if_none_match(&headers)?;
    let not_modified = if_none_match_matches(&precondition, &artifact.sha256);
    // Read and verify one bounded snapshot from an open file; its strong ETag
    // names the served bytes, not a later path read.
    let mut file = tokio::fs::File::from_std(file);
    let metadata = file
        .metadata()
        .await
        .map_err(|e| ApiHttpError::internal("artifact_metadata", e))?;
    if let Some(limit) = state.artifact_limits.effective().max_bytes
        && metadata.len() > limit
    {
        return Err(ApiHttpError::from_api(
            "read_artifact",
            api::ApiError::TooLarge {
                actual_bytes: metadata.len() as usize,
                limit_bytes: limit as usize,
            },
        ));
    }
    if metadata.len() != artifact.bytes {
        return Err(ApiHttpError::artifact_mismatch(
            "artifact_metadata",
            "bytes mismatch",
        ));
    }
    // Conditional responses verify without retaining a snapshot. All other
    // responses reserve the full manifest size before allocation or reading.
    let reservation = if not_modified {
        None
    } else {
        Some(state.artifact_response_budget.reserve(artifact.bytes)?)
    };
    let expected_capacity = usize::try_from(artifact.bytes)
        .map_err(|_| ApiHttpError::internal("size_artifact_buffer", "size_overflow"))?;
    let mut verified_bytes = Vec::new();
    if !not_modified {
        verified_bytes
            .try_reserve_exact(expected_capacity)
            .map_err(|_| ApiHttpError::internal("reserve_artifact_buffer", "allocation_failed"))?;
    }
    {
        use sha2::Digest as _;
        use tokio::io::AsyncReadExt as _;
        let mut hasher = sha2::Sha256::new();
        let mut seen: u64 = 0;
        // Reading at most manifest size + 1 detects growth without unbounded retention.
        let mut remaining = artifact.bytes.saturating_add(1);
        let mut chunk = vec![0u8; 64 * 1024];
        loop {
            let limit = (chunk.len() as u64).min(remaining) as usize;
            if limit == 0 {
                break;
            }
            let read = file
                .read(&mut chunk[..limit])
                .await
                .map_err(|e| ApiHttpError::internal("read_artifact", e))?;
            if read == 0 {
                break;
            }
            hasher.update(&chunk[..read]);
            if !not_modified {
                let keep = read.min(expected_capacity.saturating_sub(verified_bytes.len()));
                verified_bytes.extend_from_slice(&chunk[..keep]);
            }
            seen = seen.saturating_add(read as u64);
            remaining = remaining.saturating_sub(read as u64);
        }
        verify_artifact_measurement(&artifact, seen, &hex::encode(hasher.finalize()))
            .map_err(|e| ApiHttpError::artifact_mismatch("verify_artifact", e))?;
    }
    drop(file);
    if not_modified {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, strong_etag)
            .header(header::CACHE_CONTROL, "no-store")
            .body(Body::empty())
            .map_err(|e| ApiHttpError::internal("read_artifact", e));
    }
    let range = artifact_range(&headers, &strong_etag, artifact.bytes);
    let (start, length, partial) = match range {
        Ok(Some((start, end))) => (start, end - start + 1, true),
        Ok(None) => (0, artifact.bytes, false),
        Err(()) => {
            return Response::builder()
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(header::CONTENT_RANGE, format!("bytes */{}", artifact.bytes))
                .header(header::ACCEPT_RANGES, "bytes")
                .body(Body::empty())
                .map_err(|e| ApiHttpError::internal("read_artifact", e));
        }
    };
    let content_type = artifact
        .mime
        .unwrap_or_else(|| content_type_for_name(&artifact.path).to_string());
    // Ranges use this verified snapshot; stream in bounded chunks and stop on shutdown (E05/E16).
    use tokio::io::AsyncReadExt as _;
    let mut reader = std::io::Cursor::new(verified_bytes);
    reader.set_position(start);
    let shutdown = state.shutdown.clone();
    let stream = tokio_util::io::ReaderStream::with_capacity(reader.take(length), 64 * 1024)
        .take_until(async move { shutdown.cancelled().await })
        .map(move |chunk| {
            let _keep_reservation = &reservation;
            chunk
        });
    let mut response = Response::builder()
        .status(if partial {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        })
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CONTENT_DISPOSITION, content_disposition)
        .header(header::CONTENT_LENGTH, length)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::ETAG, strong_etag)
        .header(header::CACHE_CONTROL, "no-store");
    if partial {
        response = response.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{}/{}", start + length - 1, artifact.bytes),
        );
    }
    response
        .body(Body::from_stream(stream))
        .map_err(|e| ApiHttpError::internal("read_artifact", e))
}
pub(crate) async fn read_artifacts_zip(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(async {
            let run_dir = state
                .service
                .run_dir_for(&id)
                .await
                .map_err(|e| ApiHttpError::from_api("read_artifacts_zip", e))?;
            let limits = state.artifact_limits.effective();
            let body = archive_body(
                state.shutdown.clone(),
                "artifacts",
                "artifacts_zip_stream_failed",
                move |writer| {
                    service::write_artifacts_zip_stream_with_limits(&run_dir, writer, &limits)
                },
            );
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/zip")
                .header(
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"{id}-artifacts.zip\""),
                )
                .header(header::CACHE_CONTROL, "no-store")
                .body(body)
                .map_err(|e| ApiHttpError::internal("read_artifacts_zip", e))
        })
        .await
}

// Streaming ZIPs have no ETag: use the snapshot or artifact list as the validator (E16).
fn archive_body(
    shutdown: tokio_util::sync::CancellationToken,
    archive: &'static str,
    diagnostic_code: &'static str,
    write: impl FnOnce(ChannelWriter) -> Result<(), service::ServiceError> + Send + 'static,
) -> Body {
    let (sender, receiver) = mpsc::channel(4);
    let disconnect_sender = sender.clone();
    let read = ReadContext::current();
    let blocking = tokio::task::spawn_blocking(move || {
        let writer = ChannelWriter {
            sender: sender.clone(),
        };
        if let Err(error) = write(writer) {
            tracing::warn!(
                diagnostic_code, operation = "write_archive", archive, run_id = read.run_id,
                cause = %super::error::service_cause(&error),
                "archive stream failed"
            );
            // Disconnect or shutdown can close the receiver before error delivery (E05).
            if sender.blocking_send(Err(io::Error::other(error))).is_err() {
                tracing::warn!(
                    diagnostic_code = "archive_error_delivery_failed",
                    operation = "send_archive_error",
                    archive,
                    run_id = read.run_id,
                    cause = "receiver_closed",
                    "failed to deliver archive error; receiver is gone"
                );
            }
        }
    });
    let (stream, _watcher) = zip_response_stream(
        receiver,
        disconnect_sender,
        blocking,
        shutdown,
        ReadContext::current(),
        archive,
    );
    Body::from_stream(stream)
}

// The body is the sole strong receiver owner: disconnect drops it. The watcher
// closes it on shutdown even if Hyper stops polling under socket backpressure.
// Abort only prevents queued blocking work; receiver closure stops started sends.
// Both cancellation paths join the worker (E05), including error delivery through
// the same bounded channel. No forwarding task or extra chunk buffer is needed.
// The returned handle allows tests to observe the watcher's join, not just EOF.
fn zip_response_stream(
    receiver: mpsc::Receiver<Result<Vec<u8>, io::Error>>,
    sender: mpsc::Sender<Result<Vec<u8>, io::Error>>,
    mut blocking: tokio::task::JoinHandle<()>,
    shutdown: tokio_util::sync::CancellationToken,
    read: Arc<ReadContext>,
    archive: &'static str,
) -> (
    impl futures_util::Stream<Item = Result<Vec<u8>, io::Error>> + Send + 'static,
    tokio::task::JoinHandle<()>,
) {
    let receiver = Arc::new(std::sync::Mutex::new(receiver));
    // A strong watcher reference would keep a disconnected receiver alive.
    let weak = Arc::downgrade(&receiver);
    let shutdown_watch = shutdown.clone();
    let watcher = tokio::spawn(async move {
        tokio::select! {
            _ = shutdown_watch.cancelled() => {
                if let Some(receiver) = weak.upgrade() {
                    // Close before awaiting: abort cannot interrupt blocking_send.
                    // This must not depend on the body's next poll or its drop.
                    receiver.lock().unwrap_or_else(|e| e.into_inner()).close();
                }
                blocking.abort();
                if let Err(error) = blocking.await
                    && !error.is_cancelled()
                {
                    tracing::warn!(
                        diagnostic_code = "zip_writer_failed",
                        operation = "shutdown_abort", archive, run_id = read.run_id, task_id = %error.id(),
                        cause = "panic",
                        "zip writer failed during shutdown abort"
                    );
                }
            }
            // Dropping the body closes the receiver, so blocking_send fails.
            // Abort alone cannot stop a started writer; always join it (E05).
            _ = sender.closed() => {
                blocking.abort();
                if let Err(error) = blocking.await
                    && !error.is_cancelled()
                {
                    tracing::warn!(
                        diagnostic_code = "zip_writer_failed",
                        operation = "disconnect_abort", archive, run_id = read.run_id, task_id = %error.id(),
                        cause = "panic",
                        "zip writer failed during disconnect abort"
                    );
                }
            }
            result = &mut blocking => {
                // Normal completion needs no abort; artifact limits bound the task.
                // Dropping this watcher's sender lets the body finish draining.
                if let Err(error) = result
                    && !error.is_cancelled()
                {
                    tracing::warn!(
                        diagnostic_code = "zip_writer_failed",
                        operation = "join", archive, run_id = read.run_id, task_id = %error.id(), cause = "panic",
                        "zip writer task failed"
                    );
                }
            }
        }
    });
    // Lock only around nonblocking poll_recv/close, never an await or send.
    let stream = futures_util::stream::poll_fn(move |cx| {
        receiver
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .poll_recv(cx)
    })
    // Closing rejects sends; take_until also discards queued chunks at shutdown.
    // It is not responsible for releasing the writer under socket backpressure.
    // Read endpoints remain admissible during drain; only mutations are refused
    // with 503. A ZIP admitted during drain follows this same cancellation path.
    // The response ends rather than holding graceful drain open (E05).
    .take_until(async move { shutdown.cancelled().await });
    (stream, watcher)
}
pub(crate) struct ChannelWriter {
    sender: mpsc::Sender<Result<Vec<u8>, io::Error>>,
}
impl Write for ChannelWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.sender
            .blocking_send(Ok(buf.to_vec()))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "zip response stream closed"))?;
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
/// Counts the exact nonblank NDJSON bytes the merged view will serve without
/// retaining the source files. The merge preserves every nonblank line and
/// adds a newline only when a final line is unterminated.
async fn count_journal_response_bytes(
    file: &mut tokio::fs::File,
    len: u64,
    source: &'static str,
) -> Result<u64, ApiHttpError> {
    use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};

    file.seek(std::io::SeekFrom::Start(0))
        .await
        .map_err(|e| ApiHttpError::internal_in("measure_journal", source, e))?;
    let mut remaining = len;
    let mut chunk = [0; 8192];
    let mut line_len = 0_u64;
    let mut line_has_content = false;
    let mut output_len = 0_u64;
    while remaining != 0 {
        let chunk_len = remaining.min(chunk.len() as u64) as usize;
        let read = file
            .read(&mut chunk[..chunk_len])
            .await
            .map_err(|e| ApiHttpError::internal_in("measure_journal", source, e))?;
        if read == 0 {
            return Err(ApiHttpError::internal_in(
                "measure_journal",
                source,
                "journal_changed",
            ));
        }
        remaining -= read as u64;
        for byte in &chunk[..read] {
            line_len = line_len.checked_add(1).ok_or_else(|| {
                ApiHttpError::internal_in("measure_journal", source, "size_overflow")
            })?;
            if *byte == b'\n' {
                if line_has_content {
                    output_len = output_len.checked_add(line_len).ok_or_else(|| {
                        ApiHttpError::internal_in("measure_journal", source, "size_overflow")
                    })?;
                }
                line_len = 0;
                line_has_content = false;
            } else if !byte.is_ascii_whitespace() {
                line_has_content = true;
            }
        }
    }
    if line_len != 0 && line_has_content {
        let final_len = line_len
            .checked_add(1)
            .ok_or_else(|| ApiHttpError::internal_in("measure_journal", source, "size_overflow"))?;
        output_len = output_len
            .checked_add(final_len)
            .ok_or_else(|| ApiHttpError::internal_in("measure_journal", source, "size_overflow"))?;
    }
    file.seek(std::io::SeekFrom::Start(0))
        .await
        .map_err(|e| ApiHttpError::internal_in("measure_journal", source, e))?;
    Ok(output_len)
}

/// Reads only nonblank lines from a pinned NDJSON file. Whitespace-only
/// lines are ignored by the merged view and never retained; once a line's
/// first content byte proves it belongs in the output, its withheld
/// whitespace prefix (reread from the pinned file in bounded pieces when
/// non-empty) and every subsequent byte are appended directly into the
/// preallocated, expected-output-bounded buffer, keeping the file cursor at
/// the current chunk end after prefix rereads.
async fn read_nonblank_pinned_journal(
    file: &mut tokio::fs::File,
    len: u64,
    expected_output_len: u64,
    source: &'static str,
) -> Result<Vec<u8>, ApiHttpError> {
    use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};

    let expected_output_len = usize::try_from(expected_output_len)
        .map_err(|_| ApiHttpError::internal_in("filter_journal", source, "size_overflow"))?;
    file.seek(std::io::SeekFrom::Start(0))
        .await
        .map_err(|e| ApiHttpError::internal_in("filter_journal", source, e))?;
    let mut output = Vec::with_capacity(expected_output_len);
    let mut remaining = len;
    let mut offset = 0_u64;
    let mut line_start = 0_u64;
    let mut line_len = 0_u64;
    let mut line_has_content = false;
    let mut chunk = [0; 8192];
    let mut prefix_buf = [0; 8192];

    while remaining != 0 {
        let chunk_len = remaining.min(chunk.len() as u64) as usize;
        let read = file
            .read(&mut chunk[..chunk_len])
            .await
            .map_err(|e| ApiHttpError::internal_in("filter_journal", source, e))?;
        if read == 0 {
            return Err(ApiHttpError::internal_in(
                "filter_journal",
                source,
                "journal_changed",
            ));
        }
        remaining -= read as u64;
        let chunk_end = offset
            .checked_add(read as u64)
            .ok_or_else(|| ApiHttpError::internal_in("filter_journal", source, "size_overflow"))?;

        for (index, byte) in chunk[..read].iter().enumerate() {
            let absolute = offset + index as u64;
            line_len = line_len.checked_add(1).ok_or_else(|| {
                ApiHttpError::internal_in("filter_journal", source, "size_overflow")
            })?;
            if *byte == b'\n' {
                if line_has_content {
                    let next_len = output.len().checked_add(1).ok_or_else(|| {
                        ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                    })?;
                    if next_len > expected_output_len {
                        return Err(ApiHttpError::internal_in(
                            "filter_journal",
                            source,
                            "journal_changed",
                        ));
                    }
                    output.push(*byte);
                }
                line_start = absolute + 1;
                line_len = 0;
                line_has_content = false;
            } else if byte.is_ascii_whitespace() {
                if line_has_content {
                    let next_len = output.len().checked_add(1).ok_or_else(|| {
                        ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                    })?;
                    if next_len > expected_output_len {
                        return Err(ApiHttpError::internal_in(
                            "filter_journal",
                            source,
                            "journal_changed",
                        ));
                    }
                    output.push(*byte);
                }
            } else {
                if line_len > expected_output_len as u64 {
                    return Err(ApiHttpError::internal_in(
                        "filter_journal",
                        source,
                        "journal_changed",
                    ));
                }
                if !line_has_content {
                    // The first content byte proves the withheld line is
                    // nonblank: flush its whitespace prefix and this byte
                    // directly into the bounded output without a per-record
                    // buffer.
                    let total = (output.len() as u64).checked_add(line_len).ok_or_else(|| {
                        ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                    })?;
                    if total > expected_output_len as u64 {
                        return Err(ApiHttpError::internal_in(
                            "filter_journal",
                            source,
                            "journal_changed",
                        ));
                    }
                    let mut prefix_remaining = line_len.checked_sub(1).ok_or_else(|| {
                        ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                    })?;
                    if prefix_remaining != 0 {
                        file.seek(std::io::SeekFrom::Start(line_start))
                            .await
                            .map_err(|e| ApiHttpError::internal_in("filter_journal", source, e))?;
                        while prefix_remaining != 0 {
                            let want = prefix_remaining.min(prefix_buf.len() as u64) as usize;
                            let got = file.read(&mut prefix_buf[..want]).await.map_err(|e| {
                                ApiHttpError::internal_in("filter_journal", source, e)
                            })?;
                            if got == 0 {
                                return Err(ApiHttpError::internal_in(
                                    "filter_journal",
                                    source,
                                    "journal_changed",
                                ));
                            }
                            prefix_remaining -= got as u64;
                            let next_len = output.len().checked_add(got).ok_or_else(|| {
                                ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                            })?;
                            if next_len > expected_output_len {
                                return Err(ApiHttpError::internal_in(
                                    "filter_journal",
                                    source,
                                    "journal_changed",
                                ));
                            }
                            output.extend_from_slice(&prefix_buf[..got]);
                        }
                        file.seek(std::io::SeekFrom::Start(chunk_end))
                            .await
                            .map_err(|e| ApiHttpError::internal_in("filter_journal", source, e))?;
                    }
                    {
                        let next_len = output.len().checked_add(1).ok_or_else(|| {
                            ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                        })?;
                        if next_len > expected_output_len {
                            return Err(ApiHttpError::internal_in(
                                "filter_journal",
                                source,
                                "journal_changed",
                            ));
                        }
                        output.push(*byte);
                    }
                    line_has_content = true;
                } else {
                    let next_len = output.len().checked_add(1).ok_or_else(|| {
                        ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                    })?;
                    if next_len > expected_output_len {
                        return Err(ApiHttpError::internal_in(
                            "filter_journal",
                            source,
                            "journal_changed",
                        ));
                    }
                    output.push(*byte);
                }
            }
        }
        offset = chunk_end;
    }

    if line_has_content {
        let next_len = output
            .len()
            .checked_add(1)
            .ok_or_else(|| ApiHttpError::internal_in("filter_journal", source, "size_overflow"))?;
        if next_len > expected_output_len {
            return Err(ApiHttpError::internal_in(
                "filter_journal",
                source,
                "journal_changed",
            ));
        }
        output.push(b'\n');
    }
    if output.len() != expected_output_len {
        return Err(ApiHttpError::internal_in(
            "filter_journal",
            source,
            "journal_changed",
        ));
    }
    Ok(output)
}

async fn read_pinned_journal(
    file: &mut tokio::fs::File,
    len: u64,
) -> Result<Vec<u8>, ApiHttpError> {
    use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};

    file.seek(std::io::SeekFrom::Start(0))
        .await
        .map_err(|e| ApiHttpError::internal("read_pinned_journal", e))?;
    let len = usize::try_from(len)
        .map_err(|_| ApiHttpError::internal("read_pinned_journal", "size_overflow"))?;
    let mut bytes = vec![0; len];
    file.read_exact(&mut bytes)
        .await
        .map_err(|e| ApiHttpError::internal("read_pinned_journal", e))?;
    Ok(bytes)
}

/// Fixed streaming chunk for merged journal bodies: the merged view never
/// retains a full merged-body buffer, only the two filtered source buffers,
/// merged record descriptors, and one chunk.
const MERGED_JOURNAL_CHUNK_BYTES: usize = 8 * 1024;

/// One nonblank NDJSON line owned by either pinned source buffer. `offset`
/// and `len` index that source (`0` durable, `1` observed); `terminated`
/// records whether the stored line already ends with `\n`.
#[derive(Clone, Copy)]
struct MergedJournalRecord {
    seq: u64,
    source: u8,
    offset: usize,
    len: usize,
    terminated: bool,
}

/// Low-allocation top-level `seq` extractor: validates the full line as JSON
/// (including trailing input via `from_slice`'s end check) while retaining
/// only the last top-level `seq` number. Both keys and values are borrowed as
/// `&RawValue`, so large string/array/object payloads — including escaped
/// strings in unrelated keys and in `seq` itself — are validated without
/// materializing their unescaped contents; only the small raw `seq` slice is
/// parsed via `serde_json::Number::as_u64`. Only a top-level object whose
/// final `seq` is a `u64` succeeds; anything else (missing, non-`u64`,
/// malformed, or non-object) fails closed. Neither keys nor values are
/// retained in owned body-sized form.
struct JournalSeq {
    seq: Option<u64>,
}

/// Decodes one hex digit without allocating.
fn journal_hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Reads one validated four-digit Unicode escape from `bytes`.
fn journal_unicode_unit(bytes: &[u8], start: usize) -> Option<u16> {
    let digits = bytes.get(start..start.checked_add(4)?)?;
    let mut value = 0_u16;
    for digit in digits {
        value = (value << 4) | u16::from(journal_hex_val(*digit)?);
    }
    Some(value)
}

/// `RawValue` validates JSON syntax without decoding escaped strings. Preserve
/// `Value`'s stricter Unicode behavior by checking surrogate pairs in-place,
/// only when a raw value contains a Unicode escape; no string is materialized.
fn raw_strings_have_valid_surrogate_pairs(raw: &str) -> bool {
    if !raw.contains("\\u") {
        return true;
    }
    let bytes = raw.as_bytes();
    let mut index = 0_usize;
    while index < bytes.len() {
        if bytes[index] != b'"' {
            index += 1;
            continue;
        }
        index += 1;
        while index < bytes.len() && bytes[index] != b'"' {
            if bytes[index] != b'\\' {
                index += 1;
                continue;
            }
            let Some(&escape) = bytes.get(index + 1) else {
                return false;
            };
            if escape != b'u' {
                index += 2;
                continue;
            }
            let Some(first) = journal_unicode_unit(bytes, index + 2) else {
                return false;
            };
            if (0xdc00..0xe000).contains(&first) {
                return false;
            }
            if (0xd800..0xdc00).contains(&first) {
                let Some(low_start) = index.checked_add(8) else {
                    return false;
                };
                if bytes.get(index + 6..index + 8) != Some(b"\\u") {
                    return false;
                }
                let Some(second) = journal_unicode_unit(bytes, low_start) else {
                    return false;
                };
                if !(0xdc00..0xe000).contains(&second) {
                    return false;
                }
                index += 12;
            } else {
                index += 6;
            }
        }
        if index >= bytes.len() {
            return false;
        }
        index += 1;
    }
    true
}

/// Matches a borrowed raw JSON spelling of `seq` without allocating for
/// ordinary or long keys. Escaped spellings are decoded only when the raw
/// string can fit the JSON maximum for three `\uXXXX` characters (20 bytes
/// including quotes), so even a hostile key cannot create body-sized scratch.
fn raw_key_is_seq(raw: &str) -> bool {
    const MAX_SEQ_KEY_BYTES: usize = 2 + 3 * 6;
    raw == "\"seq\""
        || (raw.len() <= MAX_SEQ_KEY_BYTES
            && raw.as_bytes().contains(&b'\\')
            && serde_json::from_str::<String>(raw).is_ok_and(|key| key == "seq"))
}

struct JournalSeqVisitor;

impl<'de> serde::de::Visitor<'de> for JournalSeqVisitor {
    type Value = JournalSeq;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON object with a u64 seq field")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut seq = None;
        while let Some(key) = map.next_key::<&serde_json::value::RawValue>()? {
            if !raw_strings_have_valid_surrogate_pairs(key.get()) {
                return Err(serde::de::Error::custom("invalid journal key Unicode"));
            }
            let is_seq = raw_key_is_seq(key.get());
            let raw: &serde_json::value::RawValue = map.next_value()?;
            if !raw_strings_have_valid_surrogate_pairs(raw.get()) {
                return Err(serde::de::Error::custom("invalid journal value Unicode"));
            }
            if is_seq {
                seq = serde_json::from_str::<serde_json::Number>(raw.get())
                    .ok()
                    .and_then(|number| number.as_u64());
            }
        }
        Ok(JournalSeq { seq })
    }
}

impl<'de> serde::Deserialize<'de> for JournalSeq {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(JournalSeqVisitor)
    }
}

/// `serde_json::Value` rejects at the 128th open container. RawValue's
/// iterative scanner bypasses that guard, so preflight depth and number range
/// before it can grow nesting scratch or accept a number Value would reject.
const MAX_JOURNAL_JSON_DEPTH: usize = 127;

fn journal_json_within_value_limits(bytes: &[u8]) -> bool {
    let mut depth = 0_usize;
    let mut in_string = false;
    let mut escaped = false;
    let mut index = 0_usize;
    while index < bytes.len() {
        let byte = bytes[index];
        if in_string {
            match (escaped, byte) {
                (true, _) => escaped = false,
                (false, b'\\') => escaped = true,
                (false, b'"') => in_string = false,
                _ => {}
            }
            index += 1;
            continue;
        }

        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                if depth > MAX_JOURNAL_JSON_DEPTH {
                    return false;
                }
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            b'-' | b'0'..=b'9' => {
                let start = index;
                index += 1;
                while index < bytes.len()
                    && matches!(bytes[index], b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
                {
                    index += 1;
                }
                if serde_json::from_slice::<serde_json::Number>(&bytes[start..index]).is_err() {
                    return false;
                }
                continue;
            }
            _ => {}
        }
        index += 1;
    }
    true
}

/// Decodes the `seq` order of one filtered source buffer. A line that does
/// not parse or carries no seq fails the request instead of being dropped
/// silently: the journal view must never hide corruption.
fn decode_journal_records(
    bytes: &[u8],
    source: u8,
) -> Result<Vec<MergedJournalRecord>, ApiHttpError> {
    let mut decoded = Vec::new();
    let mut offset = 0_usize;
    for line in bytes.split_inclusive(|byte| *byte == b'\n') {
        let len = line.len();
        let terminated = line.ends_with(b"\n");
        if !line.iter().all(u8::is_ascii_whitespace) {
            if !journal_json_within_value_limits(line) {
                return Err(ApiHttpError::internal(
                    "decode_journal_records",
                    "missing_seq",
                ));
            }
            let seq = serde_json::from_slice::<JournalSeq>(line)
                .map_err(|e| ApiHttpError::internal("decode_journal_records", e))?
                .seq
                .ok_or_else(|| ApiHttpError::internal("decode_journal_records", "missing_seq"))?;
            decoded.push(MergedJournalRecord {
                seq,
                source,
                offset,
                len,
                terminated,
            });
        }
        offset = offset
            .checked_add(len)
            .ok_or_else(|| ApiHttpError::internal("decode_journal_records", "size_overflow"))?;
    }
    Ok(decoded)
}

/// Merge the append-ordered source records by their shared seq space. Reject
/// duplicate or reordered sequence values instead of inventing a history.
fn merge_journal_records(
    durable: &[u8],
    observed: &[u8],
) -> Result<Vec<MergedJournalRecord>, ApiHttpError> {
    let durable = decode_journal_records(durable, 0)?;
    let observed = decode_journal_records(observed, 1)?;
    let mut merged = Vec::with_capacity(durable.len() + observed.len());
    let (mut durable_index, mut observed_index) = (0, 0);
    let mut last_seq = 0;

    while durable_index < durable.len() || observed_index < observed.len() {
        let record = match (durable.get(durable_index), observed.get(observed_index)) {
            (Some(left), Some(right)) if left.seq == right.seq => {
                return Err(ApiHttpError::internal(
                    "merge_journal_records",
                    "duplicate_seq",
                ));
            }
            (Some(left), Some(right)) if left.seq < right.seq => *left,
            (Some(_), Some(right)) => *right,
            (Some(record), None) => *record,
            (None, Some(record)) => *record,
            (None, None) => unreachable!("at least one stream has a record"),
        };
        if record.seq <= last_seq {
            return Err(ApiHttpError::internal(
                "merge_journal_records",
                "seq_not_increasing",
            ));
        }
        last_seq = record.seq;
        if record.source == 0 {
            durable_index += 1;
        } else {
            observed_index += 1;
        }
        merged.push(record);
    }
    Ok(merged)
}

/// Exact-body validator for the merged view without a merged-body buffer:
/// hashes the same bytes the stream serves (newline-normalized lines in
/// merged seq order) so the digest can never diverge from the body.
fn merged_journal_etag(
    durable: &Bytes,
    observed: &Bytes,
    records: &[MergedJournalRecord],
) -> String {
    use sha2::{Digest as _, Sha256};
    let mut hasher = Sha256::new();
    for record in records {
        let source: &[u8] = if record.source == 0 {
            durable
        } else {
            observed
        };
        hasher.update(&source[record.offset..record.offset + record.len]);
        if !record.terminated {
            hasher.update(b"\n");
        }
    }
    weak_etag(&hex::encode(hasher.finalize()))
}

/// Bounded streaming body over the two owned source buffers and their merged
/// record descriptors. Emits fixed-size chunks without a full merged-body
/// buffer. Holds the shared response-budget [`Reservation`] while the body is
/// unpolled; the reservation is released when the stream completes (taken
/// eagerly) or when the stream — and therefore the body — is dropped.
struct MergedJournalStream {
    durable: Bytes,
    observed: Bytes,
    records: Vec<MergedJournalRecord>,
    next: usize,
    offset: usize,
    reservation: Option<super::artifact_response::Reservation>,
}

impl futures_util::Stream for MergedJournalStream {
    type Item = Result<Bytes, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.next >= self.records.len() {
            self.reservation.take();
            return Poll::Ready(None);
        }
        let mut chunk = Vec::with_capacity(MERGED_JOURNAL_CHUNK_BYTES);
        while chunk.len() < MERGED_JOURNAL_CHUNK_BYTES && self.next < self.records.len() {
            let record = &self.records[self.next];
            let source: &[u8] = if record.source == 0 {
                &self.durable
            } else {
                &self.observed
            };
            let total = record.len + usize::from(!record.terminated);
            let remaining = total - self.offset;
            let want = (MERGED_JOURNAL_CHUNK_BYTES - chunk.len()).min(remaining);
            if self.offset < record.len {
                let take = want.min(record.len - self.offset);
                chunk.extend_from_slice(
                    &source[record.offset + self.offset..record.offset + self.offset + take],
                );
                self.offset += take;
                if take < want {
                    chunk.push(b'\n');
                    self.offset += 1;
                }
            } else {
                debug_assert!(!record.terminated);
                chunk.push(b'\n');
                self.offset += 1;
            }
            if self.offset >= total {
                self.next += 1;
                self.offset = 0;
            }
        }
        Poll::Ready(Some(Ok(Bytes::from(chunk))))
    }
}

/// Merged journal response over the owned filtered buffers: moves the `Vec`s
/// into `Bytes` without copying, validates every line, checks the exact
/// output length, hashes the exact served bytes once for the weak exact-body
/// validator, and streams the merged order in fixed-size chunks with a known
/// `Content-Length`. A matching `If-None-Match` yields 304 and releases the
/// reservation without polling the body.
fn merged_journal_response(
    headers: &HeaderMap,
    durable: Vec<u8>,
    observed: Vec<u8>,
    output_len: u64,
    reservation: super::artifact_response::Reservation,
) -> Result<Response, ApiHttpError> {
    let durable = Bytes::from(durable);
    let observed = Bytes::from(observed);
    let records = merge_journal_records(&durable, &observed)?;
    let mut total = 0_u64;
    for record in &records {
        let line_len = (record.len as u64)
            .checked_add(u64::from(!record.terminated))
            .ok_or_else(|| ApiHttpError::internal("merged_journal_response", "size_overflow"))?;
        total = total
            .checked_add(line_len)
            .ok_or_else(|| ApiHttpError::internal("merged_journal_response", "size_overflow"))?;
    }
    if total != output_len {
        return Err(ApiHttpError::internal(
            "merged_journal_response",
            "journal_changed",
        ));
    }
    let served = merged_journal_etag(&durable, &observed, &records);
    let precondition = parse_if_none_match(headers)?;
    if if_none_match_matches(&precondition, &current_opaque_tag(&served)) {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, served)
            .header(header::CACHE_CONTROL, "no-store")
            .body(Body::empty())
            .map_err(|e| ApiHttpError::internal("merged_journal_response", e));
    }
    let stream = MergedJournalStream {
        durable,
        observed,
        records,
        next: 0,
        offset: 0,
        reservation: Some(reservation),
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .header(header::ETAG, served)
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::CONTENT_LENGTH, output_len)
        .body(Body::from_stream(stream))
        .map_err(|e| ApiHttpError::internal("merged_journal_response", e))
}
pub(crate) async fn read_journal(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(read_journal_response(state, id, headers))
        .await
}

async fn read_journal_response(
    state: Arc<AppState>,
    id: String,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    // Bounded journal snapshots are admitted against the aggregate response
    // budget before their body is buffered and use exact-body validators.
    // Unbounded live tails remain constant-memory streams with a weak
    // revision validator over (size + mtime): hashing the full body upfront
    // would defeat streaming and risk OOM. Both shapes pin the file size at
    // open so slow clients cannot hold graceful drain open forever (E05).
    let shutdown = state.shutdown.clone();
    let mut stream = state
        .service
        .open_journal_stream(id)
        .await
        .map_err(|e| ApiHttpError::from_api("read_journal", e))?;
    // Merged view (ADR 0001): observation records live in the sibling
    // `audit.jsonl`, so the public journal view interleaves both streams by
    // seq. Count exact output bytes with a fixed-size buffer, then reserve
    // before reading or constructing the response body.
    if stream.audit.is_some() {
        let mut audit = stream.audit.take().expect("checked above");
        let durable_len =
            count_journal_response_bytes(&mut stream.file, stream.len, "journal.jsonl").await?;
        let audit_len =
            count_journal_response_bytes(&mut audit, stream.audit_len, "audit.jsonl").await?;
        let output_len = durable_len
            .checked_add(audit_len)
            .ok_or_else(|| ApiHttpError::internal("read_journal", "size_overflow"))?;
        let reservation = state.artifact_response_budget.reserve(output_len)?;
        let durable = read_nonblank_pinned_journal(
            &mut stream.file,
            stream.len,
            durable_len,
            "journal.jsonl",
        )
        .await?;
        let observed =
            read_nonblank_pinned_journal(&mut audit, stream.audit_len, audit_len, "audit.jsonl")
                .await?;
        return merged_journal_response(&headers, durable, observed, output_len, reservation);
    }
    if stream.limit.is_some() {
        // The open handle pins the durable file length. The service checked
        // the per-run limit at open; reserve its exact response bytes before
        // constructing the buffered body.
        let reservation = state.artifact_response_budget.reserve(stream.len)?;
        let bytes = read_pinned_journal(&mut stream.file, stream.len).await?;
        return reserved_conditional_response(&headers, bytes, reservation, "application/x-ndjson");
    }
    // Unbounded live tail with a weak revision validator (E16): the ETag
    // names (size_at_open + mtime) so a changed journal moves the validator
    // without hashing the full body. Conditional requests with a matching
    // validator yield 304 without streaming.
    use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};
    let mut file = stream.file;
    let metadata = file
        .metadata()
        .await
        .map_err(|e| ApiHttpError::internal("journal_metadata", e))?;
    let size_at_open = metadata.len();
    // Nanosecond mtime with fail-closed metadata (E05/E16): second
    // granularity aliases distinct revisions within one second, and a
    // zero fallback aliases every metadata failure onto the epoch.
    // A metadata failure therefore refuses the conditional read instead
    // of serving a colliding weak validator.
    let mtime_nanos = metadata
        .modified()
        .map_err(|e| ApiHttpError::internal("journal_modified", e))?
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| ApiHttpError::internal("journal_modified", "before_unix_epoch"))?
        .as_nanos();
    let revision_etag = weak_etag(&format!("{size_at_open}-{mtime_nanos}"));
    // Weak comparison for the revision validator (same parser as exact-body
    // paths, single precondition surface).
    match parse_if_none_match(&headers)? {
        IfNoneMatch::Absent => {}
        IfNoneMatch::Star => {
            return Response::builder()
                .status(StatusCode::NOT_MODIFIED)
                .header(header::ETAG, revision_etag)
                .header(header::CACHE_CONTROL, "no-store")
                .body(Body::empty())
                .map_err(|e| ApiHttpError::internal("read_journal", e));
        }
        IfNoneMatch::Tags(tags) => {
            if tag_list_matches(&tags, &current_opaque_tag(&revision_etag)) {
                return Response::builder()
                    .status(StatusCode::NOT_MODIFIED)
                    .header(header::ETAG, revision_etag)
                    .header(header::CACHE_CONTROL, "no-store")
                    .body(Body::empty())
                    .map_err(|e| ApiHttpError::internal("read_journal", e));
            }
        }
    }
    // Rewind: `open_journal_stream` may leave the cursor elsewhere; the
    // bounded size above is measured from the start. A seek failure fails
    // closed instead of streaming from a wrong offset with 200 OK (E05).
    file.seek(std::io::SeekFrom::Start(0))
        .await
        .map_err(|e| ApiHttpError::internal("read_journal", e))?;
    let read = ReadContext::current();
    let body = Body::from_stream(
        tokio_util::io::ReaderStream::new(file.take(size_at_open))
            .inspect(move |chunk| {
                if let Err(error) = chunk {
                    tracing::error!(
                        diagnostic_code = "journal_stream_failed",
                        operation = "read_journal",
                        run_id = read.run_id,
                        cause = %super::error::io_cause(error),
                        "journal stream failed"
                    );
                }
            })
            .take_until(async move { shutdown.cancelled().await }),
    );
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .header(header::ETAG, revision_etag)
        .header(header::CACHE_CONTROL, "no-store")
        .body(body)
        .map_err(|e| ApiHttpError::internal("read_journal", e))
}
/// Current display-only queue position for one run. The response is never
/// cached: callers use it to observe peer queue changes while the run stays
/// queued, and it carries no artifacts or metrics.
pub(crate) async fn run_queue_position(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(async {
            let position = state
                .service
                .run_queue_position(id)
                .await
                .map_err(|e| ApiHttpError::from_api("run_queue_position", e))?;
            let body = serde_json::to_vec(&position)
                .map_err(|e| ApiHttpError::internal("run_queue_position", e))?;
            json_response_with_etag(StatusCode::OK, body, None, None)
        })
        .await
}

/// Per-run operator diagnostics for the authenticated bearer route.
///
/// Disabled by default: without a configured `API_TOKEN` the route answers
/// 404 like any unknown path, so unauthenticated listeners never reveal
/// whether a run id exists. With a token configured, the existing
/// `API_TOKEN` middleware enforces the bearer credential before this
/// handler runs. The body carries only static typed cause categories
/// retained in service memory; no paths, URLs, secrets, error displays, or
/// user text ever reach it.
pub(crate) async fn run_diagnostics(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<api::RunDiagnostics>, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(async {
            if state.api_token_digest.is_none() {
                return Err(ApiHttpError::from_api(
                    "run_diagnostics",
                    api::ApiError::NotFound {
                        detail: "not found".into(),
                    },
                ));
            }
            Ok(Json(state.service.run_diagnostics(&id).await.map_err(
                |e| ApiHttpError::from_api("run_diagnostics", e),
            )?))
        })
        .await
}

pub(crate) async fn read_cost_metrics(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(async {
            let metrics = state
                .service
                .run_cost_metrics(id)
                .await
                .map_err(|e| ApiHttpError::from_api("read_cost_metrics", e))?;
            // Exact-body validator like snapshots and artifact lists (E16): cost
            // totals move without the run seq moving, so a seq-only ETag would
            // return a stale 304. Single entry point computes the digest once.
            let body = serde_json::to_vec(&metrics)
                .map_err(|e| ApiHttpError::internal("read_cost_metrics", e))?;
            conditional_response(&headers, body, "application/json")
        })
        .await
}
pub(crate) fn content_type_for_name(path: &str) -> &'static str {
    match path.rsplit('.').next() {
        Some("css") => "text/css; charset=utf-8",
        Some("js" | "mjs") => "text/javascript; charset=utf-8",
        Some("json") => "application/json; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("webp") => "image/webp",
        Some("gif") => "image/gif",
        Some("ico") => "image/x-icon",
        Some("html" | "htm") => "text/html; charset=utf-8",
        Some("wasm") => "application/wasm",
        Some("woff2") => "font/woff2",
        Some("csv") => "text/csv; charset=utf-8",
        Some("xml") => "application/xml; charset=utf-8",
        Some("yaml" | "yml") => "application/yaml; charset=utf-8",
        Some("toml") => "application/toml; charset=utf-8",
        Some("pdf") => "application/pdf",
        Some("zip") => "application/zip",
        Some("md") => "text/markdown; charset=utf-8",
        Some("txt") => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}
pub(crate) fn content_disposition_attachment(path: &str) -> String {
    let file_name = path
        .rsplit('/')
        .next()
        .unwrap_or("artifact")
        .replace(['"', '\\', '\r', '\n'], "_");
    format!("attachment; filename=\"{file_name}\"")
}
/// Verify a singly-served artifact against its manifest before delivery.
/// Size alone cannot detect a same-length post-completion swap, so the
/// sha256 is always compared, matching the ZIP/bundle verification.
/// Single comparison contract for the verified artifact snapshot before
/// conditional headers or response bytes are produced.
pub(crate) fn verify_artifact_measurement(
    artifact: &model::OutputArtifact,
    actual_len: u64,
    actual_sha256: &str,
) -> Result<(), &'static str> {
    if actual_len != artifact.bytes {
        return Err("bytes mismatch");
    }
    if actual_sha256 != artifact.sha256 {
        return Err("content mismatch");
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use sha2::Digest as _;

    mod mcp_url_fixture {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/support/mcp_url.rs"
        ));
    }

    // Operator diagnostics are disabled by default and bearer-guarded when
    // configured: without an API token the route answers 404 (indistinguishable
    // from an unknown path), and with a token the existing API_TOKEN middleware
    // returns 401 before the handler runs. The handler itself returns 404 when
    // no token is configured, so direct calls cannot bypass the policy.
    #[tokio::test]
    async fn run_diagnostics_route_is_disabled_without_token_and_guarded_with_one() {
        use axum::body::Body;
        use tower::ServiceExt as _;

        struct TempGuard(camino::Utf8PathBuf);
        impl Drop for TempGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(self.0.as_std_path());
            }
        }

        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|path| path.parent())
            .expect("workspace root should exist")
            .to_path_buf();
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("run-diagnostics-auth-{}", uuid::Uuid::now_v7()));
        let _temp_guard = TempGuard(runs.clone());
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let run_id = service
            .start_run(api::StartRun {
                generator_id: "hello-template".into(),
                inputs: [("name".into(), serde_json::json!("diagnostics"))].into(),
                ..Default::default()
            })
            .await
            .expect("run should start");
        for _ in 0..600 {
            let snapshot = service
                .snapshot(run_id.clone())
                .await
                .expect("run snapshot should exist");
            if snapshot.state.is_terminal() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            service
                .snapshot(run_id.clone())
                .await
                .expect("run snapshot should exist")
                .state
                .is_terminal()
        );

        let app = |digest: Option<[u8; 32]>| {
            let state = std::sync::Arc::new(crate::test_state(
                service.clone(),
                runs.clone(),
                digest,
                tokio_util::sync::CancellationToken::new(),
            ));
            axum::Router::new()
                .route(
                    "/api/runs/{id}/diagnostics",
                    axum::routing::get(run_diagnostics),
                )
                .layer(axum::middleware::from_fn_with_state(
                    std::sync::Arc::clone(&state),
                    super::super::middleware::require_api_auth,
                ))
                .with_state(state)
        };
        let get = |authorization: Option<&str>| {
            let mut builder =
                axum::http::Request::builder().uri(format!("/api/runs/{run_id}/diagnostics"));
            if let Some(value) = authorization {
                builder = builder.header(axum::http::header::AUTHORIZATION, value);
            }
            builder.body(Body::empty()).expect("request should build")
        };

        // Disabled by default: 404 with or without a credential, revealing
        // nothing about the run.
        for authorization in [None, Some("Bearer secret")] {
            let response = app(None)
                .oneshot(get(authorization))
                .await
                .expect("request should respond");
            assert_eq!(response.status(), axum::http::StatusCode::NOT_FOUND);
        }

        // Guarded when configured: missing or wrong credentials are 401
        // before the handler runs.
        let guarded = app(Some(super::super::middleware::sha256_bytes("secret")));
        for authorization in [None, Some("Bearer wrong")] {
            let response = guarded
                .clone()
                .oneshot(get(authorization))
                .await
                .expect("request should respond");
            assert_eq!(response.status(), axum::http::StatusCode::UNAUTHORIZED);
        }

        // The authenticated run path correlates: the known run answers 200
        // with its retained causes, an unknown run answers 404.
        let response = guarded
            .clone()
            .oneshot(get(Some("Bearer secret")))
            .await
            .expect("request should respond");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body should read");
        let diagnostics: api::RunDiagnostics =
            serde_json::from_slice(&body).expect("diagnostics must be typed JSON");
        assert_eq!(diagnostics.run_id, run_id);

        let missing = guarded
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/runs/diag-no-such-run/diagnostics")
                    .header(axum::http::header::AUTHORIZATION, "Bearer secret")
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should respond");
        assert_eq!(missing.status(), axum::http::StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn mcp_url_waiting_is_private_across_server_restart_and_sse_replay() {
        use mcp_url_fixture::{
            BINDING, GENERATOR, MESSAGE, OPAQUE, URL, providers as provider_fixture, reply,
        };
        use serde_json::{Value, json};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        let calls = Arc::new(AtomicUsize::new(0));
        let mcp = axum::Router::new().route(
            "/mcp",
            axum::routing::post({
                let calls = calls.clone();
                move |Json(request): Json<Value>| {
                    let calls = calls.clone();
                    async move {
                        match reply(request, &calls, "decline", false) {
                            Some(response) => Json(response).into_response(),
                            None => StatusCode::ACCEPTED.into_response(),
                        }
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mock = tokio::spawn(async move { axum::serve(listener, mcp).await.unwrap() });
        let root = camino::Utf8PathBuf::try_from(std::env::temp_dir())
            .unwrap()
            .join(format!("mcp-url-private-{}", uuid::Uuid::now_v7()));
        let generators = root.join("generators");
        let runs = root.join("runs");
        let providers = root.join("providers.toml");
        std::fs::create_dir_all(generators.join("url-test")).unwrap();
        std::fs::write(generators.join("url-test/qcg.toml"), GENERATOR).unwrap();
        std::fs::write(&providers, provider_fixture(addr)).unwrap();
        let open = || {
            crate::test_service(generators.clone(), runs.clone(), Some(providers.clone())).unwrap()
        };
        let service = open();
        let id = service
            .start_run(api::StartRun {
                generator_id: "url-test".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        async fn wait_for(
            service: &service::LocalService,
            id: &str,
            status: api::RunStatus,
        ) -> api::RunSnapshot {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let snapshot = service.snapshot(id.into()).await.unwrap();
                    if snapshot.state == status {
                        return snapshot;
                    }
                    if snapshot.state.is_terminal() {
                        let dir = service.run_dir_for(id).await.unwrap();
                        let journal =
                            std::fs::read_to_string(dir.join("meta/journal.jsonl")).unwrap();
                        let reason = journal
                            .lines()
                            .rev()
                            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                            .find(|event| {
                                event["t"] == "run_error" || event["t"] == "run_finished"
                            });
                        panic!(
                            "unexpected terminal status: {:?}; terminal record: {reason:?}",
                            snapshot.state
                        );
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap()
        }
        let question_id = wait_for(&service, &id, api::RunStatus::Waiting)
            .await
            .question
            .unwrap()
            .id;
        let metadata = runs.join(&id).join("meta");
        let private = metadata.join("mcp-url/pending.json");
        let assert_redacted = |text: &str| {
            for token in [URL, "synthetic-url-token", MESSAGE, OPAQUE, BINDING] {
                assert!(!text.contains(token), "private data reached a public read");
            }
        };
        assert_redacted(&std::fs::read_to_string(metadata.join("journal.jsonl")).unwrap());
        assert_redacted(&std::fs::read_to_string(metadata.join("state.json")).unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&private).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        drop(service);
        // Simulate a crash after the private continuation reference is durable
        // but before step_finished/run_waiting publish the user prompt.
        let journal = metadata.join("journal.jsonl");
        let lines = std::fs::read_to_string(&journal).unwrap();
        let mut retained = Vec::new();
        let mut found_pending = false;
        for line in lines.lines() {
            retained.push(line);
            if serde_json::from_str::<Value>(line).unwrap()["t"] == "mcp_input_pending" {
                found_pending = true;
                break;
            }
        }
        assert!(
            found_pending,
            "private continuation must be journaled first"
        );
        std::fs::write(&journal, retained.join("\n") + "\n").unwrap();
        std::fs::remove_file(metadata.join("state.json")).unwrap();
        let staging = metadata.join("mcp-url/.pending.json.part-test");
        std::fs::copy(&private, &staging).unwrap();
        // Reopen the store, not just another writer sharing in-memory state.
        let service = tokio::time::timeout(Duration::from_secs(10), async {
            let lock = runs.join(".service.lock");
            tokio::task::spawn_blocking(move || {
                let file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(lock)
                    .unwrap();
                file.lock().unwrap();
            })
            .await
            .unwrap();
            open()
        })
        .await
        .unwrap();
        assert!(!staging.exists());
        let state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        let sse = run_events(State(state.clone()), Path(id.clone()), HeaderMap::new())
            .await
            .unwrap();
        let mut stream = sse.into_body().into_data_stream();
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(bytes) = stream.next().await {
                let bytes = bytes.unwrap();
                let frame = std::str::from_utf8(&bytes).unwrap();
                assert_redacted(frame);
                if frame.contains("\"kind\":\"mcp_input_pending\"") {
                    assert!(frame.contains(&question_id));
                    return;
                }
            }
            panic!("private continuation event was not replayed");
        })
        .await
        .unwrap();
        drop(stream);
        let snapshot = run_snapshot(State(state.clone()), Path(id.clone()), HeaderMap::new())
            .await
            .unwrap();
        let bytes = axum::body::to_bytes(snapshot.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let restored: api::RunSnapshot = serde_json::from_slice(&bytes).unwrap();
        let question = restored.question.unwrap();
        assert_eq!(question.id, question_id);
        let request = &question.mcp_urls.unwrap()[0];
        assert_eq!(request.url, URL);
        assert_eq!(request.message, MESSAGE);
        assert!(!std::str::from_utf8(&bytes).unwrap().contains(OPAQUE));

        let answer = api::AnswerPayload {
            values: std::collections::BTreeMap::from([("response_0".into(), json!("decline"))]),
        };
        let payload = std::fs::read(&private).unwrap();
        for corrupt in [false, true] {
            if corrupt {
                // Keep the JSON well formed but alter the persisted binding.
                let altered = std::str::from_utf8(&payload)
                    .unwrap()
                    .replace(BINDING, "changed-binding");
                std::fs::write(&private, altered).unwrap();
            } else {
                std::fs::remove_file(&private).unwrap();
            }
            let error = state
                .service
                .answer(id.clone(), question_id.clone(), answer.clone())
                .await
                .unwrap_err();
            assert_redacted(&error.to_string());
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
        std::fs::write(&private, payload).unwrap();
        assert!(
            state
                .service
                .answer(
                    id.clone(),
                    question_id.clone(),
                    api::AnswerPayload {
                        values: Default::default()
                    }
                )
                .await
                .is_err()
        );
        state
            .service
            .answer(id.clone(), question_id, answer)
            .await
            .unwrap();
        wait_for(&state.service, &id, api::RunStatus::Succeeded).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(!metadata.join("mcp-url").exists());
        assert_redacted(&std::fs::read_to_string(metadata.join("journal.jsonl")).unwrap());
        mock.abort();
        drop(state);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn snapshot_for_etag(queue_position: Option<usize>, seq: u64) -> api::RunSnapshot {
        // E16: validator tests go through `RunSnapshot`, never ad-hoc JSON
        // bytes, so a queue-revision move is observed on the real shape.
        api::RunSnapshot {
            invalidation: None,
            run_id: "run-etag".to_string(),
            state: api::RunStatus::Queued,
            seq,
            contract_sha256: None,
            generator_id: "gen".to_string(),
            artifacts: None,
            question: None,
            confirm: None,
            queued_at: None,
            queue_position,
            queue_position_quality: api::QueuePositionQuality::Unavailable,
            priority: 0,
            parent_run_id: None,
            metrics: None,
            labels: std::collections::BTreeMap::new(),
            step_summaries: std::collections::BTreeMap::new(),
            unresolved_effect: false,
        }
    }

    #[test]
    fn body_etag_is_the_exact_body_digest() {
        // E16: any byte change, including live-only metric movement with
        // an unchanged seq, must change the validator. Goes through
        // `RunSnapshot` so queue-revision movement moves the validator.
        let first_snapshot = snapshot_for_etag(Some(2), 7);
        let first_bytes = serde_json::to_vec(&first_snapshot).expect("snapshot should serialize");
        let first = body_etag(&first_bytes);
        assert_eq!(first, body_etag(&first_bytes));
        let moved = snapshot_for_etag(Some(1), 7);
        assert_ne!(
            first,
            body_etag(&serde_json::to_vec(&moved).expect("snapshot should serialize")),
            "a queue-position move with unchanged seq must move the validator"
        );
        let seq_moved = snapshot_for_etag(Some(2), 8);
        assert_ne!(
            first,
            body_etag(&serde_json::to_vec(&seq_moved).expect("snapshot should serialize")),
            "a seq move must move the validator"
        );
        assert!(first.starts_with("W/\"") && first.ends_with('"'));
    }

    #[test]
    fn snapshot_etag_moves_with_queue_revision_through_single_entry_point() {
        // E16: queue-revision validator change through the single
        // `conditional_response` entry point on the `RunSnapshot` shape:
        // position 2 -> 1 returns 200 with a new validator, never a stale
        // 304.
        use axum::http::{HeaderMap, StatusCode, header};
        let before =
            serde_json::to_vec(&snapshot_for_etag(Some(2), 7)).expect("snapshot should serialize");
        let after =
            serde_json::to_vec(&snapshot_for_etag(Some(1), 7)).expect("snapshot should serialize");
        let etag_before = body_etag(&before);
        assert_ne!(etag_before, body_etag(&after));
        let mut headers = HeaderMap::new();
        headers.insert(
            header::IF_NONE_MATCH,
            etag_before.parse().expect("header value"),
        );
        let response =
            conditional_response(&headers, after.clone(), "application/json").expect("conditional");
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "a changed queue position must return the updated body, not 304"
        );
        let mut headers = HeaderMap::new();
        headers.insert(
            header::IF_NONE_MATCH,
            body_etag(&after).parse().expect("header value"),
        );
        let response =
            conditional_response(&headers, after, "application/json").expect("conditional");
        assert_eq!(
            response.status(),
            StatusCode::NOT_MODIFIED,
            "an unchanged snapshot must reuse the conditional response"
        );
    }

    #[test]
    fn bounded_and_unbounded_journal_validators_are_unified() {
        // E16: bounded journal serves an exact-body validator via the single
        // entry point; unbounded live tail serves a weak revision validator
        // over (size + mtime) without hashing the full body. Both shapes
        // carry a validator, never an asymmetry where one can cache and the
        // other cannot.
        use axum::http::{HeaderMap, StatusCode, header};
        let bounded = b"{\"seq\":1}\n{\"seq\":2}\n".to_vec();
        let etag = body_etag(&bounded);
        assert!(etag.starts_with("W/\""));
        let mut headers = HeaderMap::new();
        headers.insert(header::IF_NONE_MATCH, etag.parse().expect("header value"));
        let response =
            conditional_response(&headers, bounded, "application/x-ndjson").expect("conditional");
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        let revision = weak_etag(&format!("{}-{}", 128u64, 1_700_000_000u64));
        assert!(revision.starts_with("W/\""));
        assert_ne!(
            revision,
            weak_etag(&format!("{}-{}", 129u64, 1_700_000_000u64))
        );
    }

    #[test]
    fn conditional_json_handles_lists_and_weak_comparison() {
        // E16: RFC 7232 list handling on the run-detail path itself (not
        // only the shared helper tests): comma-separated and repeated-field
        // validators match when any entry matches weakly, non-matching lists
        // fall through to 200, and malformed values fail closed with 400. Body is a real
        // `RunSnapshot` serialization, never ad-hoc bytes.
        use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
        let body =
            serde_json::to_vec(&snapshot_for_etag(Some(1), 7)).expect("snapshot should serialize");
        let etag = body_etag(&body);
        let strong = etag.trim_start_matches("W/").to_string();
        let request_with = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::IF_NONE_MATCH, value.parse().expect("header value"));
            conditional_response(&headers, body.clone(), "application/json")
        };
        // Exact and weak singletons match.
        assert_eq!(
            request_with(&etag).expect("conditional").status(),
            StatusCode::NOT_MODIFIED
        );
        assert_eq!(
            request_with(&format!("W/{strong}"))
                .expect("conditional")
                .status(),
            StatusCode::NOT_MODIFIED
        );
        // Lists match when any entry matches, strongly or weakly.
        assert_eq!(
            request_with(&format!("W/\"deadbeef\", {etag}"))
                .expect("conditional")
                .status(),
            StatusCode::NOT_MODIFIED
        );
        assert_eq!(
            request_with(&format!("W/\"deadbeef\", W/{strong}"))
                .expect("conditional")
                .status(),
            StatusCode::NOT_MODIFIED
        );
        // Commas inside a quoted opaque tag and empty opaque tags are valid
        // entity-tag syntax, even when followed by a matching validator.
        assert_eq!(
            request_with(&format!("\"not,matching\", {etag}"))
                .expect("quoted comma is valid")
                .status(),
            StatusCode::NOT_MODIFIED
        );
        assert_eq!(
            request_with(&format!("\"\", {etag}"))
                .expect("empty opaque tag is valid")
                .status(),
            StatusCode::NOT_MODIFIED
        );
        let mut obs_text_value = vec![b'"', 0x80, b'"', b',', b' '];
        obs_text_value.extend_from_slice(etag.as_bytes());
        let mut obs_text_headers = HeaderMap::new();
        obs_text_headers.insert(
            header::IF_NONE_MATCH,
            HeaderValue::from_bytes(&obs_text_value).expect("obs-text header value"),
        );
        assert_eq!(
            conditional_response(&obs_text_headers, body.clone(), "application/json")
                .expect("obs-text in quoted opaque tag is valid")
                .status(),
            StatusCode::NOT_MODIFIED
        );
        let mut control_value = vec![b'"', b'\t', b'"', b',', b' '];
        control_value.extend_from_slice(etag.as_bytes());
        let mut control_headers = HeaderMap::new();
        control_headers.insert(
            header::IF_NONE_MATCH,
            HeaderValue::from_bytes(&control_value).expect("tab is allowed in a header value"),
        );
        let error = conditional_response(&control_headers, body.clone(), "application/json")
            .expect_err("control bytes in quoted tags must fail closed");
        assert_eq!(error.problem.status, StatusCode::BAD_REQUEST.as_u16());
        // Separate field lines are a single list-valued precondition: a
        // matching later tag must not be ignored, and malformed later values
        // must still fail closed.
        let mut repeated = HeaderMap::new();
        repeated.append(
            header::IF_NONE_MATCH,
            "W/\"deadbeef\"".parse().expect("header value"),
        );
        repeated.append(header::IF_NONE_MATCH, etag.parse().expect("header value"));
        assert_eq!(
            conditional_response(&repeated, body.clone(), "application/json")
                .expect("conditional")
                .status(),
            StatusCode::NOT_MODIFIED,
            "a matching tag on a later field line must be considered"
        );
        let mut repeated_malformed = HeaderMap::new();
        repeated_malformed.append(header::IF_NONE_MATCH, etag.parse().expect("header value"));
        repeated_malformed.append(
            header::IF_NONE_MATCH,
            "malformed".parse().expect("header value"),
        );
        let error = conditional_response(&repeated_malformed, body.clone(), "application/json")
            .expect_err("malformed repeated field must fail closed");
        assert_eq!(error.problem.status, StatusCode::BAD_REQUEST.as_u16());
        // `*` matches any existing representation.
        assert_eq!(
            request_with("*").expect("conditional").status(),
            StatusCode::NOT_MODIFIED
        );
        // Empty list members around valid tags are ignored, including leading,
        // repeated, and trailing commas.
        assert_eq!(
            request_with(&format!(", , W/\"deadbeef\",, {etag}, ,"))
                .expect("empty list members are ignored")
                .status(),
            StatusCode::NOT_MODIFIED
        );
        assert_eq!(
            request_with("W/\"deadbeef\",")
                .expect("trailing empty list member is ignored")
                .status(),
            StatusCode::OK
        );
        // Non-matching lists fall through to a full 200.
        assert_eq!(
            request_with("W/\"deadbeef\", W/\"feedface\"")
                .expect("conditional")
                .status(),
            StatusCode::OK
        );
        // Malformed preconditions fail closed with 400 (E16).
        for bad in [
            "",
            ",",
            ",,,",
            "*, W/\"deadbeef\"",
            "w/\"deadbeef\"",
            "deadbeef",
            "W/deadbeef",
            "W/\"a\"b\"",
        ] {
            let error = request_with(bad).expect_err("malformed validator must fail");
            assert_eq!(
                error.problem.status,
                StatusCode::BAD_REQUEST.as_u16(),
                "malformed validator `{bad}` must be 400"
            );
        }
    }

    fn artifact_for(bytes: &[u8]) -> model::OutputArtifact {
        model::OutputArtifact {
            path: "reports/result.txt".into(),
            sha256: hex::encode(sha2::Sha256::digest(bytes)),
            bytes: bytes.len() as u64,
            label: "Result".into(),
            required: true,
            mime: None,
            description: String::new(),
            preview: Default::default(),
        }
    }

    fn measured(bytes: &[u8]) -> (u64, String) {
        (bytes.len() as u64, hex::encode(sha2::Sha256::digest(bytes)))
    }

    #[test]
    fn single_artifact_delivery_rejects_same_size_swap() {
        let original = b"result-v1";
        let artifact = artifact_for(original);
        let (len, digest) = measured(original);
        verify_artifact_measurement(&artifact, len, &digest).expect("matching content should pass");
        let swapped = b"result-v2";
        assert_eq!(swapped.len(), original.len());
        let (swapped_len, swapped_digest) = measured(swapped);
        let error = verify_artifact_measurement(&artifact, swapped_len, &swapped_digest)
            .expect_err("same-size content swap must be rejected");
        assert!(error.contains("content mismatch"));
        let truncated = b"result-";
        let (truncated_len, truncated_digest) = measured(truncated);
        let error = verify_artifact_measurement(&artifact, truncated_len, &truncated_digest)
            .expect_err("size change must be rejected");
        assert!(error.contains("bytes mismatch"));
    }

    // Serialize the real marker stream through axum so assertions observe
    // SSE wire bytes; `Debug` text cannot prove the absence of an `id:` field.
    async fn shutdown_marker_body(last_delivered: u64) -> String {
        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        let stream = shutdown_marker_stream_dynamic(
            shutdown,
            std::sync::Arc::new(std::sync::atomic::AtomicU64::new(last_delivered)),
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        let response = Sse::new(stream).into_response();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("marker body should be readable");
        String::from_utf8(bytes.to_vec()).expect("SSE bytes must be UTF-8")
    }

    fn assert_idless_shutdown_frame(body: &str, expected_seq: u64) {
        let lines: Vec<&str> = body.lines().collect();
        assert!(
            !lines
                .iter()
                .any(|line| line.trim_start().starts_with("id:")),
            "shutdown marker must carry no SSE id, got: {body}"
        );
        assert!(
            lines.iter().any(|line| line
                .trim_start()
                .strip_prefix("event:")
                .is_some_and(|name| name.trim() == api::SHUTDOWN_KIND)),
            "shutdown marker must keep its event name, got: {body}"
        );
        let data = lines
            .iter()
            .find_map(|line| line.trim_start().strip_prefix("data:"))
            .expect("shutdown marker must carry data");
        let value: serde_json::Value =
            serde_json::from_str(data.trim()).expect("marker data must be JSON");
        assert_eq!(
            value["seq"], expected_seq,
            "marker data must carry the next seq for diagnostics, got: {body}"
        );
        assert_eq!(value["kind"], api::SHUTDOWN_KIND);
        assert_eq!(
            body.matches("\n\n").count(),
            1,
            "the marker stream must end after one event, got: {body}"
        );
    }

    // Browser reconnection behavior: an event without an `id:` field leaves
    // the last event ID buffer untouched.
    fn last_sse_id(body: &str) -> Option<u64> {
        body.lines()
            .filter_map(|line| line.trim_start().strip_prefix("id:"))
            .next_back()
            .map(str::trim)
            .map(str::parse::<u64>)
            .transpose()
            .expect("SSE ids are unsigned seqs")
    }

    #[tokio::test]
    async fn sse_shutdown_marker_distinguishes_shutdown_from_truncation() {
        // E05: a shutdown close ends with an explicit `shutdown` marker so
        // clients distinguish it from truncation (no marker) and terminal
        // outcomes (terminal event suppresses the marker, no double
        // termination). The marker deliberately has no SSE id: its JSON
        // `seq` is diagnostics only, so the browser keeps the last real id.
        // Box::pin makes the chained marker stream Unpin for
        // `StreamExt::next` below (E05).
        let live = tokio_util::sync::CancellationToken::new();
        let live_last = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let live_terminal = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut stream = Box::pin(shutdown_marker_stream_dynamic(
            live,
            live_last,
            live_terminal,
        ));
        assert!(
            futures_util::StreamExt::next(&mut stream).await.is_none(),
            "a live token must yield no marker (truncation has no marker)"
        );
        let body = shutdown_marker_body(0).await;
        assert_idless_shutdown_frame(&body, 1);

        // Terminal suppression: a stream that already delivered a terminal
        // event never yields a shutdown marker, even when cancelled.
        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        let terminal = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let last = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(7));
        let mut suppressed = Box::pin(shutdown_marker_stream_dynamic(shutdown, last, terminal));
        assert!(
            futures_util::StreamExt::next(&mut suppressed)
                .await
                .is_none(),
            "a terminal close must suppress the shutdown marker (no double termination)"
        );

        // Dynamic seq: the marker reflects live events that flowed before
        // the drain (last 41 -> diagnostic seq 42), without an SSE id.
        let body = shutdown_marker_body(41).await;
        assert_idless_shutdown_frame(&body, 42);
    }

    async fn run_handler_sse_body(
        state: std::sync::Arc<crate::server::config::AppState>,
        run_id: &str,
        cursor: u64,
    ) -> String {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::HeaderName::from_static("last-event-id"),
            cursor
                .to_string()
                .parse()
                .expect("cursor header should parse"),
        );
        let response = run_events(
            axum::extract::State(state),
            axum::extract::Path(run_id.to_string()),
            headers,
        )
        .await
        .expect("run-events handler should return SSE response");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            axum::body::to_bytes(response.into_body(), usize::MAX),
        )
        .await
        .expect("SSE handler stream must close promptly")
        .expect("SSE response body should be readable");
        String::from_utf8(body.to_vec()).expect("SSE body should be UTF-8")
    }

    #[tokio::test]
    async fn sse_idless_markers_keep_replay_cursor_at_last_real_event() {
        // E05 + E12 + F26: marker wire bytes, service replay, and the
        // production handler's Last-Event-ID reconnect path. Durable event 42
        // must survive shutdown after real event 41 because replay is strictly
        // greater than the cursor.
        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|path| path.parent())
            .expect("workspace root should exist")
            .to_path_buf();
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("sse-replay-cursor-{}", uuid::Uuid::now_v7()));
        // Construct the service before planting the journal fixture: startup
        // validates every run it finds, and this minimal journal deliberately
        // contains only the two seq records the replay path needs.
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let run_id = "sse-replay-cursor".to_string();
        let journal = runs.join(&run_id).join("meta").join("journal.jsonl");
        std::fs::create_dir_all(journal.parent().expect("journal has a parent"))
            .expect("run meta directory should be created");
        std::fs::File::create(engine::journal_lock_path(&journal))
            .expect("journal lock file should be created");
        let record = |seq: u64| {
            serde_json::json!({
                "t": "run_started",
                "seq": seq,
                "ts": "2026-10-02T00:00:00Z",
                "run_id": run_id,
                "trace_id": api::trace_id_for_run(&run_id),
                "span_id": api::span_id_for_seq(seq),
                "generator": "test",
                "generator_path": service::DIRECT_FIXTURE.root,
                "contract_sha256": service::DIRECT_FIXTURE.sha256,
                "inputs": {},
                "resource_hashes": [],
                "step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version": api::JOURNAL_SCHEMA_VERSION, "elapsed_budget_mode":"wall_clock",
            })
            .to_string()
        };
        std::fs::write(&journal, format!("{}\n{}\n", record(41), record(42)))
            .expect("durable journal fixture should be written");
        // Current-form run, so it carries the engine writer identity sidecar.
        std::fs::write(
            journal.with_file_name("journal-identity.json"),
            serde_json::json!({"generator_path": service::DIRECT_FIXTURE.root, "contract_sha256": service::DIRECT_FIXTURE.sha256, "read_bounds": engine::RunReadBounds::from_manifest(&service::DIRECT_FIXTURE.manifest).unwrap()}).to_string(),
        )
        .expect("identity sidecar fixture should be written");
        let shutdown_marker = shutdown_marker_body(41).await;
        assert_idless_shutdown_frame(&shutdown_marker, 42);
        // The browser last saw real id 41. The id-less shutdown frame leaves
        // the reconnection cursor there instead of moving it to 42.
        let shutdown_cursor = last_sse_id(&shutdown_marker).unwrap_or(41);
        assert_eq!(shutdown_cursor, 41);

        // Serialize the handler's production event conversion through axum's
        // SSE encoder. Model a shared-poller failure marker whose producer
        // seq (7) is behind the subscriber's real history cursor (41);
        // lagged and stream_error markers stay visible but cannot write ids.
        let (mut prior_history, _, _) = service
            .history_events(&run_id, 40)
            .await
            .expect("history before the real event should prepare");
        let real_event = prior_history
            .next()
            .await
            .expect("real event 41 should be available");
        assert_eq!(real_event.seq, 41);
        let lagged = api::RunEvent::lagged(&run_id, 41);
        let stream_error = api::RunEvent {
            seq: 7,
            ts: "2026-10-02T00:00:00Z".into(),
            run_id: run_id.clone(),
            trace_id: api::trace_id_for_run(&run_id),
            span_id: api::span_id_for_seq(7),
            parent_span_id: None,
            path: None,
            kind: api::STREAM_ERROR_KIND.into(),
            data: api::RunEventData::Unknown(serde_json::json!({"reason": "poller failure"})),
        };
        let frames = [
            sse_event_for_run_event("test", &real_event).0,
            sse_event_for_run_event("test", &lagged).0,
            sse_event_for_run_event("test", &stream_error).0,
        ]
        .into_iter()
        .map(Ok::<_, std::convert::Infallible>);
        let response = Sse::new(futures_util::stream::iter(frames)).into_response();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("event frames should serialize");
        let body = String::from_utf8(bytes.to_vec()).expect("SSE bytes must be UTF-8");
        let frames: Vec<&str> = body
            .split("\n\n")
            .filter(|frame| !frame.is_empty())
            .collect();
        assert_eq!(
            frames.len(),
            3,
            "real and marker frames must remain visible: {body}"
        );
        assert!(frames[0].lines().any(|line| line == "id: 41"));
        for frame in &frames[1..] {
            assert!(
                !frame.lines().any(|line| line.starts_with("id:")),
                "transport markers must not set a reconnect cursor: {frame}"
            );
        }
        assert!(frames[1].contains(r#""kind":"lagged""#));
        assert!(frames[2].contains(r#""seq":7"#));
        assert_eq!(last_sse_id(&body), Some(41));

        // `history_events` exercises the real prepare_replay/replay_stream
        // path used by the reconnecting SSE endpoint.
        let cursor = last_sse_id(&body).expect("real event must establish the cursor");
        assert_eq!(cursor, shutdown_cursor);
        let (mut replay, _settled, last) = service
            .history_events(&run_id, cursor)
            .await
            .expect("replay from the preserved cursor should prepare");
        let mut delivered = Vec::new();
        while let Some(event) = futures_util::StreamExt::next(&mut replay).await {
            delivered.push(event.seq);
        }
        assert_eq!(delivered, vec![42], "durable event 42 must be replayed");
        assert_eq!(last, 42);

        // Counterfactuals establish why marker IDs are unsafe: advancing to
        // shutdown's diagnostic seq 42 skips the next event, while adopting
        // the lagging failure seq 7 replays event 41 that was already seen.
        let (mut skipped, _, _) = service
            .history_events(&run_id, 42)
            .await
            .expect("advanced-cursor replay should prepare");
        assert!(
            futures_util::StreamExt::next(&mut skipped).await.is_none(),
            "an advanced cursor would lose durable event 42"
        );
        let (mut repeated, _, _) = service
            .history_events(&run_id, 7)
            .await
            .expect("rewound-cursor replay should prepare");
        let mut repeated_seqs = Vec::new();
        while let Some(event) = futures_util::StreamExt::next(&mut repeated).await {
            repeated_seqs.push(event.seq);
        }
        assert_eq!(repeated_seqs, vec![41, 42]);

        // Exercise the production handler and its Last-Event-ID parse through
        // an actual SSE response. A bounded first journal batch ends at 256;
        // the next merged audit batch contains one valid event followed by a
        // semantically invalid record, so the history stream emits its real
        // stream_error failure-close marker without any scheduler race.
        let handler_run_id = "sse-handler-failure".to_string();
        let handler_meta = runs.join(&handler_run_id).join("meta");
        let handler_journal = handler_meta.join("journal.jsonl");
        let handler_audit = handler_meta.join("audit.jsonl");
        std::fs::create_dir_all(&handler_meta).expect("handler run meta should be created");
        std::fs::File::create(engine::journal_lock_path(&handler_journal))
            .expect("handler journal lock should be created");
        let handler_record = |seq: u64| {
            serde_json::json!({
                "t": "run_started",
                "seq": seq,
                "ts": "2026-10-02T00:00:00Z",
                "run_id": handler_run_id,
                "trace_id": api::trace_id_for_run(&handler_run_id),
                "span_id": api::span_id_for_seq(seq),
                "generator": "test",
                "generator_path": service::DIRECT_FIXTURE.root,
                "contract_sha256": service::DIRECT_FIXTURE.sha256,
                "inputs": {},
                "resource_hashes": [],
                "step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version": api::JOURNAL_SCHEMA_VERSION, "elapsed_budget_mode":"wall_clock",
            })
            .to_string()
        };
        let journal = (1..=257)
            .map(&handler_record)
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&handler_journal, format!("{journal}\n"))
            .expect("valid handler journal should be written");
        // Current-form run, so it carries the engine writer identity sidecar.
        std::fs::write(
            handler_journal.with_file_name("journal-identity.json"),
            serde_json::json!({"generator_path": service::DIRECT_FIXTURE.root, "contract_sha256": service::DIRECT_FIXTURE.sha256, "read_bounds": engine::RunReadBounds::from_manifest(&service::DIRECT_FIXTURE.manifest).unwrap()}).to_string(),
        )
        .expect("identity sidecar fixture should be written");
        std::fs::write(
            &handler_audit,
            format!("{}\n{}\n", handler_record(1000), r#"{"seq":1001}"#),
        )
        .expect("audit fixture should contain a late malformed record");
        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        let handler_state = std::sync::Arc::new(crate::test_state(
            service.clone(),
            runs.clone(),
            None,
            shutdown,
        ));
        let failure_body = run_handler_sse_body(handler_state.clone(), &handler_run_id, 255).await;
        let failure_frames: Vec<&str> = failure_body
            .split("\n\n")
            .filter(|frame| !frame.is_empty())
            .collect();
        assert_eq!(
            failure_frames.len(),
            2,
            "handler must deliver the real event and then close on failure: {failure_body}"
        );
        assert!(failure_frames[0].lines().any(|line| line == "id: 256"));
        assert!(failure_frames[0].contains(r#""seq":256"#));
        assert!(failure_frames[1].contains(r#""kind":"stream_error""#));
        assert!(
            !failure_frames[1]
                .lines()
                .any(|line| line.starts_with("id:")),
            "failure marker must not rewrite the real cursor: {failure_body}"
        );
        let cursor = last_sse_id(&failure_body).expect("real handler event must establish cursor");
        assert_eq!(cursor, 256);

        // Repair the intentionally malformed audit tail. Reconnect through
        // the same handler with the actual wire cursor: event 256 must not be
        // repeated and durable journal event 257 must be delivered.
        std::fs::remove_file(&handler_audit).expect("bad audit tail should be removed");
        let replay_body = run_handler_sse_body(handler_state, &handler_run_id, cursor).await;
        assert!(
            replay_body.contains(r#""seq":257"#),
            "later event must replay: {replay_body}"
        );
        assert!(
            !replay_body.contains(r#""seq":256"#),
            "event at the actual Last-Event-ID cursor must not repeat: {replay_body}"
        );
        assert_eq!(last_sse_id(&replay_body), Some(257));
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn last_event_id_rejects_repeated_and_non_cursor_values() {
        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|path| path.parent())
            .expect("workspace root should exist")
            .to_path_buf();
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("last-event-id-values-{}", uuid::Uuid::now_v7()));
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        let state = std::sync::Arc::new(crate::test_state(service, runs.clone(), None, shutdown));
        let run = |headers| {
            run_events(
                axum::extract::State(state.clone()),
                axum::extract::Path("missing-run".to_string()),
                headers,
            )
        };

        let mut repeated = axum::http::HeaderMap::new();
        let name = axum::http::HeaderName::from_static("last-event-id");
        repeated.append(name.clone(), axum::http::HeaderValue::from_static("41"));
        repeated.append(name, axum::http::HeaderValue::from_static("42"));
        let error = run(repeated)
            .await
            .expect_err("repeated Last-Event-ID fields are not a cursor");
        assert_eq!(error.problem.status, 400);

        for value in ["41, 42", "W/\"41\"", "*"] {
            let mut headers = axum::http::HeaderMap::new();
            headers.insert(
                axum::http::HeaderName::from_static("last-event-id"),
                axum::http::HeaderValue::from_static(value),
            );
            let error = run(headers)
                .await
                .expect_err("non-cursor Last-Event-ID values should be rejected");
            assert_eq!(error.problem.status, 400, "value: {value}");
        }
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn run_events_lag_marker_keeps_cursor_at_last_real_event() {
        // F26: drive a real per-run broadcast overflow through `run_events`.
        // The response body is deliberately not polled while the resumed run
        // emits more events than the frozen channel can retain.
        let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("sse-lag-handler-{}", uuid::Uuid::now_v7()));
        let generators = root.join("generators");
        let generator_dir = generators.join("sse-lag");
        let runs = root.join("runs");
        std::fs::create_dir_all(&generator_dir).expect("generator directory should be created");

        let mut contract = String::from(
            r#"[generator]
            description = "SSE lag integration fixture"
            id = "sse-lag"
            name = "SSE Lag"
            version = "0.1.0"

            [[flow]]
            id = "choose_mode"
            output = "mode"
            type = "ask_user"

            [flow.params]
            content = "Choose the output mode"
            options = ["brief", "detailed"]

            [[flow]]
            id = "write_answer"
            type = "write"
            artifact = { label = "Answer", required = true }

            [flow.params]
            content = "mode={{ steps.mode.output }}"
            output_file = "answer.txt"
            "#,
        );
        let mut previous = "write_answer".to_string();
        // Each successful write emits `step_started` and `step_finished`;
        // half the channel capacity in additional writes guarantees overflow
        // while keeping this durable fixture small on slower filesystems.
        for index in 0..policy::MIN_LIVE_EVENT_CHANNEL_CAPACITY / 2 {
            let id = format!("write_{index:02}");
            contract.push_str(&format!(
                r#"
                [[flow]]
                id = "{id}"
                type = "write"
                needs = ["{previous}"]
                artifact = {{ label = "Result {index:02}", required = true }}

                [flow.params]
                content = "result {index:02}"
                output_file = "result-{index:02}.txt"
                "#
            ));
            previous = id;
        }
        contract.push_str(
            r#"
            [permissions]
            fs_read = []
            network = []
            commands = []
            side_effects = "none"
            side_effects_scope = "invocation"
            fs_write = ["workspace"]

            [permissions.containers]
            enabled = false
            "#,
        );
        std::fs::write(generator_dir.join("qcg.toml"), contract)
            .expect("integration generator should be written");

        let deployment = service::ServiceDeploymentPolicy {
            live_event_channel_capacity: policy::MIN_LIVE_EVENT_CHANNEL_CAPACITY,
            ..service::ServiceDeploymentPolicy::default()
        };
        let service = service::LocalService::with_generator_roots_policy_and_store_mode(
            vec![generators],
            runs.clone(),
            None,
            policy::DEFAULT_MAX_ACTIVE_RUNS,
            policy::DEFAULT_MAX_TRACKED_RUNS,
            service::RunStoreMode::Exclusive,
            deployment,
        )
        .expect("service should initialize with a bounded test event channel");
        let capacity = service.live_event_channel_capacity();
        assert_eq!(capacity, policy::MIN_LIVE_EVENT_CHANNEL_CAPACITY);
        let run_id = service
            .start_run(api::StartRun {
                generator_id: "sse-lag".into(),
                inputs: std::collections::BTreeMap::new(),
                ..Default::default()
            })
            .await
            .expect("interactive run should start");
        let waiting = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let snapshot = service
                    .snapshot(run_id.clone())
                    .await
                    .expect("run snapshot should exist");
                if snapshot.state == api::RunStatus::Waiting {
                    break snapshot;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("run should reach its interactive prompt");
        let cursor = waiting.seq;
        let question = waiting
            .question
            .expect("waiting run should expose its question");
        let shutdown = tokio_util::sync::CancellationToken::new();
        let state = std::sync::Arc::new(crate::test_state(
            service.clone(),
            runs.clone(),
            None,
            shutdown,
        ));
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::HeaderName::from_static("last-event-id"),
            axum::http::HeaderValue::from_str(&cursor.to_string()).expect("cursor header"),
        );
        let response = run_events(
            axum::extract::State(state),
            axum::extract::Path(run_id.clone()),
            headers,
        )
        .await
        .expect("live handler should return an SSE response");
        assert_eq!(response.status(), axum::http::StatusCode::OK);

        service
            .answer(
                run_id.clone(),
                question.id,
                api::AnswerPayload {
                    values: std::collections::BTreeMap::from([(
                        "answer".into(),
                        serde_json::json!("brief"),
                    )]),
                },
            )
            .await
            .expect("answer should resume the run");
        // This fixture persists several artifacts; Windows full-suite runs
        // can be slower than the previous ten-second bound. Keep the wait
        // finite without making completion depend on a particular disk speed.
        let terminal = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                let snapshot = service
                    .snapshot(run_id.clone())
                    .await
                    .expect("run snapshot should exist");
                if snapshot.state.is_terminal() {
                    break snapshot;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("write chain should finish while the SSE body is unpolled");
        assert!(
            terminal.seq > cursor + capacity as u64,
            "fixture must overflow the live channel: cursor={cursor}, terminal={}, capacity={capacity}",
            terminal.seq
        );

        let body = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            axum::body::to_bytes(response.into_body(), usize::MAX),
        )
        .await
        .expect("lagged SSE stream should close promptly")
        .expect("SSE response body should be readable");
        let body = String::from_utf8(body.to_vec()).expect("SSE body should be UTF-8");
        assert!(
            body.contains(r#""kind":"lagged""#),
            "lag marker must remain visible: {body}"
        );
        assert!(
            !body.lines().any(|line| line.starts_with("id:")),
            "lag marker must not replace the browser cursor: {body}"
        );
        assert_eq!(
            last_sse_id(&body).unwrap_or(cursor),
            cursor,
            "reconnect cursor must remain the last real event"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn sse_drain_serves_history_without_spawning_a_live_tail() {
        // E05: subscribing during shutdown must not create a new shared
        // poller; the drain serves history-then-close plus the shutdown
        // marker. Real service, real tempdir storage, no mocks.
        use axum::extract::{Path, State};
        use std::collections::{BTreeMap, BTreeSet};
        use std::sync::Arc;

        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|path| path.parent())
            .expect("workspace root should exist")
            .to_path_buf();
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("sse-drain-{}", uuid::Uuid::now_v7()));
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        let state = Arc::new(crate::server::config::AppState {
            service,
            runs_dir: runs.clone(),
            oauth_origin: None,
            oauth_allowed_origins: BTreeSet::new(),
            oauth_callback_url: None,
            idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
            idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
            idempotency_ttl: policy::IDEMPOTENCY_TTL,
            idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
            idempotency_sweep: Default::default(),
            api_token_digest: None,
            artifact_limits: service::ArtifactZipLimits::default(),
            artifact_response_budget:
                crate::server::artifact_response::ArtifactResponseBudget::new(None).unwrap(),
            asset_limit: None,
            max_request_bytes: None,
            metrics_policy: crate::server::MetricsPolicy::default(),
            shutdown: shutdown.clone(),
        });
        let run_id = state
            .service
            .start_run(api::StartRun {
                generator_id: "hello-template".into(),
                inputs: BTreeMap::from([("name".into(), serde_json::json!("test"))]),
                ..Default::default()
            })
            .await
            .expect("run should start");
        // Drain subscribe must succeed without spawning: history-then-close.
        // `run_events` returns a concrete `Response` (both branches unify
        // there) so the test reads the SSE body instead of relying on an
        // `Sse::into_stream` accessor that axum 0.8 does not provide (E05).
        let response = run_events(State(state.clone()), Path(run_id.clone()), HeaderMap::new())
            .await
            .expect("drain subscribe must serve history");
        assert_eq!(
            response.status(),
            axum::http::StatusCode::OK,
            "drain history-then-close must succeed"
        );
        let body = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            axum::body::to_bytes(response.into_body(), usize::MAX),
        )
        .await
        .expect("drain stream must close promptly")
        .expect("drain body should be readable");
        assert!(
            !body.is_empty(),
            "drain history-then-close must deliver at least the shutdown marker"
        );
        let text = String::from_utf8_lossy(&body);
        assert!(
            text.contains("shutdown") || text.contains("data:"),
            "drain body must carry SSE data, got: {text}"
        );
        let _ = std::fs::remove_dir_all(&runs);
    }

    fn write_started_journal(runs: &camino::Utf8Path, run_id: &str) -> Vec<u8> {
        let meta = runs.join(run_id).join("meta");
        std::fs::create_dir_all(&meta).unwrap();
        let started = serde_json::json!({
            "t": "run_started",
            "seq": 1,
            "run_id": run_id,
            "trace_id": "ab".repeat(16),
            "span_id": "cd01",
            "ts": "2099-01-01T00:00:00Z",
            "generator": "hello-template@1.0.0",
            "generator_path": service::DIRECT_FIXTURE.root,
            "contract_sha256": service::DIRECT_FIXTURE.sha256,
            "inputs": {},
            "resource_hashes": [],
            "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
            "schema_version": api::JOURNAL_SCHEMA_VERSION,
            "elapsed_budget_mode": "wall_clock"
        });
        let identity = serde_json::json!({
            "generator_path": started["generator_path"],
            "package_sha256": null,
            "contract_sha256": started["contract_sha256"],
            "read_bounds": engine::RunReadBounds::from_manifest(&service::DIRECT_FIXTURE.manifest).unwrap(),
        });
        std::fs::write(meta.join("journal-identity.json"), identity.to_string()).unwrap();
        let journal = format!("{started}\n").into_bytes();
        std::fs::write(meta.join("journal.jsonl"), &journal).unwrap();
        journal
    }

    #[tokio::test]
    async fn read_failures_identify_only_the_affected_run_and_artifact() {
        use std::fs;
        use std::sync::Mutex;
        struct Capture(Arc<Mutex<Vec<u8>>>);
        impl Write for Capture {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().write(bytes)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("read-log-{}", uuid::Uuid::now_v7()));
        let generators = camino::Utf8Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("fixtures/generators");
        let service = crate::test_service(generators.clone(), runs.clone(), None).unwrap();
        let state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            Default::default(),
        ));
        let output = Arc::new(Mutex::new(Vec::new()));
        let writer = output.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || Capture(writer.clone()))
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        tracing::callsite::rebuild_interest_cache();
        let take_log = || String::from_utf8(std::mem::take(&mut *output.lock().unwrap())).unwrap();
        for (id, path, expected) in [
            ("run-a", "results/report.txt", "results/report.txt"),
            (
                "run-b",
                "credential-private/report.txt",
                "[REDACTED]/report.txt",
            ),
        ] {
            let root = runs.join(id);
            write_started_journal(&runs, id);
            let file = root.join("workspace").join(path);
            fs::create_dir_all(file.parent().unwrap()).unwrap();
            let mut artifact = artifact_for(b"original");
            artifact.path = path.into();
            artifact.description = "private-manifest".into();
            fs::write(
                root.join("meta/outputs.json"),
                serde_json::to_vec(&model::OutputManifest {
                    artifacts: vec![artifact],
                })
                .unwrap(),
            )
            .unwrap();
            for (bytes, operation) in [
                ("private!", "verify_artifact"),
                ("private", "artifact_metadata"),
            ] {
                fs::write(&file, bytes).unwrap();
                let mut headers = HeaderMap::new();
                headers.insert(
                    header::AUTHORIZATION,
                    "Bearer private-token".parse().unwrap(),
                );
                let error = read_artifact(
                    State(state.clone()),
                    Path((id.into(), path.into())),
                    headers,
                )
                .await
                .unwrap_err();
                assert_eq!(error.problem.status, 500);
                assert_eq!(error.problem.detail, "An internal error occurred.");
                let logs = take_log();
                for field in [
                    "artifact_integrity_mismatch",
                    operation,
                    &format!(r#"run_id="{id}""#),
                    &format!(r#"artifact_path="{expected}""#),
                ] {
                    assert!(logs.contains(field), "{logs}");
                }
                assert!(!logs.contains("private"));
            }
            fs::write(
                root.join("meta/audit.jsonl"),
                "{\"seq\":\"private-content\"}\n",
            )
            .unwrap();
            let error = read_journal(State(state.clone()), Path(id.into()), HeaderMap::new())
                .await
                .unwrap_err();
            assert_eq!(error.problem.status, 500);
            assert_eq!(error.problem.detail, "An internal error occurred.");
            let logs = take_log();
            assert!(
                logs.contains("decode_journal_records")
                    && logs.contains(&format!(r#"run_id="{id}""#)),
                "{logs}"
            );
            assert!(!logs.contains("private") && !logs.contains("artifact_path"));
        }
        let invalid = std::collections::BTreeMap::from([((1, 2), "private-content")]);
        ReadContext::new(
            "run-c\r\n\u{1b}/tok\nen=private-id?q=private-query",
            Some("https://private-user:private-pass@example.test/out?x=private-value"),
        )
        .scope(async {
            reserved_json_response(&state, &HeaderMap::new(), &invalid).unwrap_err();
        })
        .await;
        let logs = take_log();
        assert!(
            logs.contains("measure_json_response")
                && logs.contains("json_Syntax")
                && logs.contains(r#"run_id="run-c/[REDACTED]""#)
                && logs.contains(r#"artifact_path="https://example.test/out""#),
            "{logs}"
        );
        assert!(!logs.contains("private"));
        drop(state);
        fs::remove_dir_all(runs).unwrap();
    }

    #[tokio::test]
    async fn single_artifact_strong_etag_names_verified_bytes() {
        // E16: the single-artifact endpoint binds its strong ETag to the
        // manifest sha256, verifies size plus sha256 before delivery, serves
        // a 304 only for the verified bytes, and snapshots the body across an
        // in-place write after response creation. Real service and storage.
        use axum::extract::{Path, State};
        use axum::http::{HeaderMap, header};
        use std::collections::{BTreeMap, BTreeSet};
        use std::sync::Arc;

        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|path| path.parent())
            .expect("workspace root should exist")
            .to_path_buf();
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("artifact-etag-{}", uuid::Uuid::now_v7()));
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let mut state = Arc::new(crate::server::config::AppState {
            service,
            runs_dir: runs.clone(),
            oauth_origin: None,
            oauth_allowed_origins: BTreeSet::new(),
            oauth_callback_url: None,
            idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
            idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
            idempotency_ttl: policy::IDEMPOTENCY_TTL,
            idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
            idempotency_sweep: Default::default(),
            api_token_digest: None,
            artifact_limits: service::ArtifactZipLimits::default(),
            artifact_response_budget:
                crate::server::artifact_response::ArtifactResponseBudget::new(None).unwrap(),
            asset_limit: None,
            max_request_bytes: None,
            metrics_policy: crate::server::MetricsPolicy::default(),
            shutdown: tokio_util::sync::CancellationToken::new(),
        });
        let run_id = state
            .service
            .start_run(api::StartRun {
                generator_id: "hello-template".into(),
                inputs: BTreeMap::from([("name".into(), serde_json::json!("test"))]),
                ..Default::default()
            })
            .await
            .expect("run should start");
        // Wait for the terminal outcome through snapshots.
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                let snapshot = state
                    .service
                    .snapshot(run_id.clone())
                    .await
                    .expect("snapshot");
                if snapshot.state.is_terminal() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("run should settle");
        let (artifact, mut file) = state
            .service
            .read_artifact_with_limits(
                run_id.clone(),
                "README.md".to_string(),
                &state.artifact_limits,
            )
            .await
            .expect("artifact should resolve");
        let resolved = runs.join(&run_id).join("workspace").join(&artifact.path);
        let mut original = Vec::new();
        std::io::Read::read_to_end(&mut file, &mut original).expect("artifact bytes should read");
        assert_eq!(
            hex::encode(sha2::Sha256::digest(&original)),
            artifact.sha256
        );
        // Exact full-body admission; even a range reserves the entire snapshot.
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(artifact.bytes))
                .unwrap();
        // 200 delivery carries the manifest sha256 as the strong ETag.
        let response = read_artifact(
            State(state.clone()),
            Path((run_id.clone(), "README.md".to_string())),
            HeaderMap::new(),
        )
        .await
        .expect("artifact delivery should succeed");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let etag = response
            .headers()
            .get(header::ETAG)
            .expect("artifact must carry an ETag")
            .to_str()
            .expect("ETag should be ASCII")
            .to_string();
        assert_eq!(
            etag,
            format!("\"{}\"", artifact.sha256),
            "the strong ETag must name the manifest sha256"
        );
        let exhausted = read_artifact(
            State(state.clone()),
            Path((run_id.clone(), "README.md".into())),
            HeaderMap::new(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            exhausted.problem.status, 503,
            "unpolled body owns the reservation"
        );
        let mut conditional = HeaderMap::new();
        conditional.insert(header::IF_NONE_MATCH, etag.parse().unwrap());
        assert_eq!(
            read_artifact(
                State(state.clone()),
                Path((run_id.clone(), "README.md".into())),
                conditional,
            )
            .await
            .unwrap()
            .status(),
            StatusCode::NOT_MODIFIED,
            "304 is outside the body budget"
        );
        // Same-inode writes after response creation cannot change the
        // already-verified representation named by the strong ETag.
        let mut swapped = original.clone();
        if let Some(first) = swapped.first_mut() {
            *first = first.wrapping_add(1);
        }
        assert_eq!(swapped.len(), original.len(), "swap must keep the size");
        let mut writer = std::fs::OpenOptions::new()
            .write(true)
            .open(&resolved)
            .expect("open artifact inode for an in-place write");
        std::io::Write::write_all(&mut writer, &swapped).expect("overwrite the same inode");
        std::io::Write::flush(&mut writer).expect("flush in-place overwrite");
        let delivered = axum::body::to_bytes(response.into_body(), 16 * 1024 * 1024)
            .await
            .expect("verified response should still deliver its snapshot");
        assert_eq!(delivered.as_ref(), original.as_slice());
        let mut writer = std::fs::OpenOptions::new()
            .write(true)
            .open(&resolved)
            .expect("reopen artifact inode for restoration");
        std::io::Write::write_all(&mut writer, &original).expect("restore original bytes");
        std::io::Write::flush(&mut writer).expect("flush restored bytes");

        // A matching precondition yields 304 without a body, after the
        // current file has again been verified against the manifest.
        let mut precond = HeaderMap::new();
        precond.insert(
            header::IF_NONE_MATCH,
            etag.parse().expect("ETag should parse"),
        );
        let not_modified = read_artifact(
            State(state.clone()),
            Path((run_id.clone(), "README.md".to_string())),
            precond,
        )
        .await
        .expect("conditional artifact read should respond");
        assert_eq!(not_modified.status(), axum::http::StatusCode::NOT_MODIFIED);
        for response in [
            read_run_bundle(State(state.clone()), Path(run_id.clone()))
                .await
                .unwrap(),
            read_artifacts_zip(State(state.clone()), Path(run_id.clone()))
                .await
                .unwrap(),
        ] {
            assert!(
                !response.headers().contains_key(header::ETAG),
                "streaming archives do not expose a validator"
            );
            assert!(response.headers().contains_key(header::CONTENT_DISPOSITION));
            assert!(
                !axum::body::to_bytes(response.into_body(), 16 * 1024 * 1024)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        // Consuming the first body freed its reservation. A range still owns
        // the full snapshot until dropped, not just its one delivered byte.
        let mut range = HeaderMap::new();
        range.insert(header::RANGE, "bytes=0-0".parse().unwrap());
        let partial = read_artifact(
            State(state.clone()),
            Path((run_id.clone(), "README.md".into())),
            range,
        )
        .await
        .unwrap();
        assert_eq!(partial.status(), StatusCode::PARTIAL_CONTENT);
        assert!(state.artifact_response_budget.reserve(1).is_err());
        drop(partial);
        drop(
            state
                .artifact_response_budget
                .reserve(artifact.bytes)
                .unwrap(),
        );
        let mut invalid_range = HeaderMap::new();
        invalid_range.insert(header::RANGE, "bytes=99999-".parse().unwrap());
        assert_eq!(
            read_artifact(
                State(state.clone()),
                Path((run_id.clone(), "README.md".into())),
                invalid_range,
            )
            .await
            .unwrap()
            .status(),
            StatusCode::RANGE_NOT_SATISFIABLE
        );
        drop(
            state
                .artifact_response_budget
                .reserve(artifact.bytes)
                .unwrap(),
        );
        // A same-size content swap before a new request still fails closed.
        let mut swapped = original.clone();
        if let Some(first) = swapped.first_mut() {
            *first = first.wrapping_add(1);
        }
        assert_eq!(swapped.len(), original.len(), "swap must keep the size");
        std::fs::write(&resolved, &swapped).expect("swap should write");
        // Exhaustion wins over digest failure: overload is rejected before reading.
        let held = state
            .artifact_response_budget
            .reserve(artifact.bytes)
            .unwrap();
        assert_eq!(
            read_artifact(
                State(state.clone()),
                Path((run_id.clone(), "README.md".into())),
                HeaderMap::new(),
            )
            .await
            .unwrap_err()
            .problem
            .status,
            503
        );
        drop(held);
        read_artifact(
            State(state.clone()),
            Path((run_id.clone(), "README.md".to_string())),
            HeaderMap::new(),
        )
        .await
        .expect_err("a same-size content swap must refuse delivery");
        drop(
            state
                .artifact_response_budget
                .reserve(artifact.bytes)
                .unwrap(),
        );
        // An individual response over budget is 413, even with corrupted contents.
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(artifact.bytes - 1))
                .unwrap();
        assert_eq!(
            read_artifact(
                State(state.clone()),
                Path((run_id.clone(), "README.md".into())),
                HeaderMap::new(),
            )
            .await
            .unwrap_err()
            .problem
            .status,
            413
        );
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn channel_writer_exits_after_response_receiver_closes() {
        use std::io::Write as _;

        let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Vec<u8>, io::Error>>(1);
        let (started, first_chunk_sent) = tokio::sync::oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            let mut writer = ChannelWriter { sender };
            writer
                .write_all(b"first")
                .expect("first chunk should enter the full channel");
            started.send(()).expect("test should observe first chunk");
            writer.write_all(b"second").unwrap_err()
        });
        tokio::time::timeout(std::time::Duration::from_secs(2), first_chunk_sent)
            .await
            .expect("worker should start")
            .expect("first chunk should be sent");
        drop(receiver);
        let error = tokio::time::timeout(std::time::Duration::from_secs(2), worker)
            .await
            .expect("receiver closure should stop the writer")
            .expect("blocking worker should join");
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    }

    #[tokio::test]
    async fn zip_response_body_drop_joins_writer_and_normal_completion_drains() {
        for disconnect in [false, true] {
            let (sender, receiver) = mpsc::channel(1);
            let disconnect_sender = sender.clone();
            let (started, first_chunk_sent) = tokio::sync::oneshot::channel();
            let (finished, outcome) = tokio::sync::oneshot::channel();
            let worker = tokio::task::spawn_blocking(move || {
                let mut writer = ChannelWriter { sender };
                writer.write_all(b"zip").unwrap();
                started.send(()).unwrap();
                let result = writer.write_all(b"end");
                finished.send(result).unwrap();
            });
            let (stream, watcher) = zip_response_stream(
                receiver,
                disconnect_sender,
                worker,
                tokio_util::sync::CancellationToken::new(),
                Arc::new(ReadContext::new("test", None)),
                "test",
            );
            let body = Body::from_stream(stream);
            tokio::time::timeout(std::time::Duration::from_secs(2), first_chunk_sent)
                .await
                .unwrap()
                .unwrap();
            if disconnect {
                drop(body);
            } else {
                let bytes = tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    axum::body::to_bytes(body, 6),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(bytes.as_ref(), b"zipend");
            }
            tokio::time::timeout(std::time::Duration::from_secs(2), watcher)
                .await
                .unwrap()
                .unwrap();
            let result = outcome.await.unwrap();
            if disconnect {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
            } else {
                result.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn zip_shutdown_joins_started_writer_without_polling_body() {
        let (sender, receiver) = mpsc::channel(1);
        let disconnect_sender = sender.clone();
        let (started, first_chunk_sent) = tokio::sync::oneshot::channel();
        let (finished, write_result) = tokio::sync::oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            let mut writer = ChannelWriter { sender };
            writer.write_all(b"first").unwrap();
            // The channel is full. Announce the next send from this started
            // worker, without relying on a sleep or a task scheduling order.
            started.send(()).unwrap();
            let error = writer.write_all(b"second").unwrap_err();
            finished.send(error.kind()).unwrap();
        });
        let shutdown = tokio_util::sync::CancellationToken::new();
        let (stream, watcher) = zip_response_stream(
            receiver,
            disconnect_sender,
            worker,
            shutdown.clone(),
            Arc::new(ReadContext::new("test", None)),
            "test",
        );
        // Keep the production body alive but never poll it: this is not an
        // HTTP disconnect test. Only the watcher can close its receiver.
        let body = Body::from_stream(stream);
        tokio::time::timeout(std::time::Duration::from_secs(2), first_chunk_sent)
            .await
            .unwrap()
            .unwrap();
        shutdown.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(2), watcher)
            .await
            .expect("shutdown watcher must join without body polling")
            .expect("watcher must not panic");
        assert_eq!(write_result.await.unwrap(), io::ErrorKind::BrokenPipe);
        drop(body);
    }

    #[tokio::test]
    async fn bundle_and_zip_streams_end_at_shutdown_without_detached_writers() {
        // E05: shutdown is requested before the writers are spawned, and the
        // response bodies end instead of holding the drain open. Started
        // workers rely on receiver closure, not handle abort; this test does
        // not simulate client disconnect. Real service, real tempdir storage,
        // no mocks. Both carry no ETag; clients use the snapshot ETag (E16).
        use axum::extract::{Path, State};
        use std::collections::{BTreeMap, BTreeSet};
        use std::sync::Arc;

        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|path| path.parent())
            .expect("workspace root should exist")
            .to_path_buf();
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("stream-drain-{}", uuid::Uuid::now_v7()));
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        let state = Arc::new(crate::server::config::AppState {
            service,
            runs_dir: runs.clone(),
            oauth_origin: None,
            oauth_allowed_origins: BTreeSet::new(),
            oauth_callback_url: None,
            idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
            idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
            idempotency_ttl: policy::IDEMPOTENCY_TTL,
            idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
            idempotency_sweep: Default::default(),
            api_token_digest: None,
            artifact_limits: service::ArtifactZipLimits::default(),
            artifact_response_budget:
                crate::server::artifact_response::ArtifactResponseBudget::new(None).unwrap(),
            asset_limit: None,
            max_request_bytes: None,
            metrics_policy: crate::server::MetricsPolicy::default(),
            shutdown: shutdown.clone(),
        });
        let run_id = state
            .service
            .start_run(api::StartRun {
                generator_id: "hello-template".into(),
                inputs: BTreeMap::from([("name".into(), serde_json::json!("test"))]),
                ..Default::default()
            })
            .await
            .expect("run should start");
        for (name, response) in [
            (
                "bundle",
                read_run_bundle(State(state.clone()), Path(run_id.clone()))
                    .await
                    .expect("bundle during drain must respond"),
            ),
            (
                "zip",
                read_artifacts_zip(State(state.clone()), Path(run_id.clone()))
                    .await
                    .expect("zip during drain must respond"),
            ),
        ] {
            assert_eq!(
                response.status(),
                axum::http::StatusCode::OK,
                "{name} during drain must succeed"
            );
            assert!(
                response.headers().get(axum::http::header::ETAG).is_none(),
                "{name} must carry no validator; use the snapshot ETag"
            );
            // The body ends at shutdown instead of holding the drain open:
            // reading it must complete promptly even though shutdown already
            // fired before the writer started.
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                axum::body::to_bytes(response.into_body(), usize::MAX),
            )
            .await
            .expect("{name} body must close promptly at shutdown")
            .expect("{name} body should be readable");
        }
        let _ = std::fs::remove_dir_all(&runs);
    }
    #[tokio::test]
    async fn merged_journal_filter_does_not_retain_large_blank_lines() {
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("journal-blank-lines-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&runs).unwrap();
        let path = runs.join("journal.jsonl");
        let record = b" \t{\"seq\":1}\n";
        let mut source = vec![b' '; 1024 * 1024];
        source.push(b'\n');
        source.extend_from_slice(record);
        std::fs::write(&path, &source).unwrap();

        let mut file = tokio::fs::File::open(&path).await.unwrap();
        let output_len =
            count_journal_response_bytes(&mut file, source.len() as u64, "journal.jsonl")
                .await
                .unwrap();
        assert_eq!(output_len, record.len() as u64);
        let filtered = read_nonblank_pinned_journal(
            &mut file,
            source.len() as u64,
            output_len,
            "journal.jsonl",
        )
        .await
        .unwrap();
        assert_eq!(filtered, record);
        assert!(
            filtered.capacity() < source.len() / 2,
            "the retained buffer must scale with output bytes, not ignored source whitespace"
        );
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn merged_journal_failures_name_the_failing_source() {
        use std::sync::Mutex;
        struct Capture(Arc<Mutex<Vec<u8>>>);
        impl Write for Capture {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().write(bytes)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("journal-source-label-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&runs).unwrap();
        let path = runs.join("journal.jsonl");
        let contents = b"{\"seq\":1}\n";
        std::fs::write(&path, contents).unwrap();
        let output = Arc::new(Mutex::new(Vec::new()));
        let writer = output.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || Capture(writer.clone()))
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        tracing::callsite::rebuild_interest_cache();
        let take_log = || String::from_utf8(std::mem::take(&mut *output.lock().unwrap())).unwrap();
        // An early EOF against the pinned length fails closed as
        // `journal_changed`; the operator log must name which merged stream
        // was being measured.
        let mut file = tokio::fs::File::open(&path).await.unwrap();
        let error =
            count_journal_response_bytes(&mut file, contents.len() as u64 + 16, "journal.jsonl")
                .await
                .unwrap_err();
        assert_eq!(error.problem.status, 500);
        assert_eq!(error.problem.detail, "An internal error occurred.");
        let logs = take_log();
        assert!(logs.contains("measure_journal"), "{logs}");
        assert!(logs.contains(r#"object="journal.jsonl""#), "{logs}");

        let mut file = tokio::fs::File::open(&path).await.unwrap();
        let error =
            count_journal_response_bytes(&mut file, contents.len() as u64 + 16, "audit.jsonl")
                .await
                .unwrap_err();
        assert_eq!(error.problem.status, 500);
        assert_eq!(error.problem.detail, "An internal error occurred.");
        let logs = take_log();
        assert!(logs.contains("measure_journal"), "{logs}");
        assert!(logs.contains(r#"object="audit.jsonl""#), "{logs}");

        // The same source label applies while filtering the pinned stream.
        let mut file = tokio::fs::File::open(&path).await.unwrap();
        let error = read_nonblank_pinned_journal(
            &mut file,
            contents.len() as u64 + 16,
            contents.len() as u64,
            "journal.jsonl",
        )
        .await
        .unwrap_err();
        assert_eq!(error.problem.status, 500);
        assert_eq!(error.problem.detail, "An internal error occurred.");
        let logs = take_log();
        assert!(logs.contains("filter_journal"), "{logs}");
        assert!(logs.contains(r#"object="journal.jsonl""#), "{logs}");

        let mut file = tokio::fs::File::open(&path).await.unwrap();
        let error = read_nonblank_pinned_journal(
            &mut file,
            contents.len() as u64 + 16,
            contents.len() as u64,
            "audit.jsonl",
        )
        .await
        .unwrap_err();
        assert_eq!(error.problem.status, 500);
        assert_eq!(error.problem.detail, "An internal error occurred.");
        let logs = take_log();
        assert!(logs.contains("filter_journal"), "{logs}");
        assert!(logs.contains(r#"object="audit.jsonl""#), "{logs}");
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn merged_journal_filter_preserves_long_prefixed_records_across_chunks() {
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("journal-long-prefix-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&runs).unwrap();
        let path = runs.join("journal.jsonl");
        // Whitespace prefixes around the 8192-byte filter chunk exercise the
        // direct-to-output prefix reread: the prefix itself spans chunks and
        // the first content byte lands on either side of a chunk boundary.
        let mut source = Vec::new();
        let mut expected = Vec::new();
        for (index, prefix_len) in [0_usize, 1, 8191, 8192, 9000].iter().enumerate() {
            let seq = index as u64 + 1;
            let mut record = vec![b' '; *prefix_len];
            record.extend_from_slice(format!("{{\"seq\":{seq}}}\n").as_bytes());
            source.extend_from_slice(&record);
            expected.extend_from_slice(&record);
            if index != 4 {
                source.extend_from_slice(b"   \n");
            }
        }
        let mut long_content = b"{\"seq\":100,\"payload\":\"".to_vec();
        long_content.resize(long_content.len() + 9000, b'x');
        long_content.extend_from_slice(b"\"}\n");
        source.extend_from_slice(&long_content);
        expected.extend_from_slice(&long_content);
        let mut trailing = vec![b' '; 8500];
        trailing.extend_from_slice(b"{\"seq\":101}");
        source.extend_from_slice(&trailing);
        expected.extend_from_slice(&trailing);
        expected.push(b'\n');
        std::fs::write(&path, &source).unwrap();

        let mut file = tokio::fs::File::open(&path).await.unwrap();
        let output_len =
            count_journal_response_bytes(&mut file, source.len() as u64, "journal.jsonl")
                .await
                .unwrap();
        assert_eq!(output_len, expected.len() as u64);
        let filtered = read_nonblank_pinned_journal(
            &mut file,
            source.len() as u64,
            output_len,
            "journal.jsonl",
        )
        .await
        .unwrap();
        assert_eq!(filtered, expected);
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn bounded_journal_responses_reserve_exact_bytes_and_release_on_304() {
        use super::super::artifact_response::ArtifactResponseBudget;

        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("journal-budget-{}", uuid::Uuid::now_v7()));
        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let generators = workspace.join("fixtures/generators");
        let service = crate::test_service(generators.clone(), runs.clone(), None).unwrap();
        let run_id = "budget-journal";
        let run_dir = runs.join(run_id);
        let journal = write_started_journal(&runs, run_id);
        let mut state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        let set_budget = |state: &mut Arc<AppState>, bytes| {
            Arc::get_mut(state).unwrap().artifact_response_budget =
                ArtifactResponseBudget::new(Some(bytes)).unwrap();
        };
        let body_len = journal.len() as u64;
        set_budget(&mut state, body_len);
        let response = read_journal(State(state.clone()), Path(run_id.into()), HeaderMap::new())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/x-ndjson"
        );
        assert_eq!(response.headers()[header::ETAG], body_etag(&journal));
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&body[..], journal);
        assert_eq!(
            state
                .artifact_response_budget
                .reserve(1)
                .unwrap_err()
                .problem
                .status,
            503
        );
        drop(body);
        drop(state.artifact_response_budget.reserve(body_len).unwrap());

        set_budget(&mut state, body_len - 1);
        assert_eq!(
            read_journal(State(state.clone()), Path(run_id.into()), HeaderMap::new())
                .await
                .unwrap_err()
                .problem
                .status,
            413
        );
        drop(
            state
                .artifact_response_budget
                .reserve(body_len - 1)
                .unwrap(),
        );
        set_budget(&mut state, body_len);

        let mut headers = HeaderMap::new();
        headers.insert(header::IF_NONE_MATCH, body_etag(&journal).parse().unwrap());
        let response = read_journal(State(state.clone()), Path(run_id.into()), headers)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        let occupied = state.artifact_response_budget.reserve(body_len).unwrap();
        drop(occupied);

        let expected_audit = b" \t{\"seq\":2,\"t\":\"audit\"}\n";
        let mut audit = vec![b' '; 1024 * 1024];
        audit.push(b'\n');
        audit.extend_from_slice(&expected_audit[..expected_audit.len() - 1]);
        std::fs::write(run_dir.join("meta/audit.jsonl"), &audit).unwrap();
        // The blank 1 MiB line is ignored and the unterminated audit tail
        // gains a newline; seq 2 follows the durable seq 1.
        let expected: Vec<u8> = [journal.as_slice(), expected_audit.as_slice()].concat();
        let merged_len = expected.len() as u64;
        assert_eq!(merged_len, (journal.len() + expected_audit.len()) as u64);
        set_budget(&mut state, merged_len);
        let response = read_journal(State(state.clone()), Path(run_id.into()), HeaderMap::new())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/x-ndjson"
        );
        assert_eq!(response.headers()[header::ETAG], body_etag(&expected));
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            merged_len.to_string().as_str()
        );
        // The reservation is held while the streaming body is unpolled.
        assert_eq!(
            state
                .artifact_response_budget
                .reserve(1)
                .unwrap_err()
                .problem
                .status,
            503
        );
        // Fixed-size chunks with no full merged-body buffer: every data
        // chunk stays within the 8 KiB bound and concatenates to the exact
        // merged bytes.
        let body = response.into_body();
        let mut data = body.into_data_stream();
        let mut collected = Vec::new();
        let mut max_chunk = 0_usize;
        while let Some(chunk) = FuturesStreamExt::next(&mut data).await {
            let chunk = chunk.unwrap();
            max_chunk = max_chunk.max(chunk.len());
            collected.extend_from_slice(&chunk);
        }
        assert_eq!(collected, expected);
        assert!(
            max_chunk <= MERGED_JOURNAL_CHUNK_BYTES,
            "merged chunks must stay bounded: {max_chunk}"
        );
        // Completion releases the reservation even though the collected
        // bytes are still alive: the stream owns the budget, not the output.
        drop(state.artifact_response_budget.reserve(merged_len).unwrap());
        drop(collected);

        // Dropping an unpolled streaming body releases its reservation.
        set_budget(&mut state, merged_len);
        let response = read_journal(State(state.clone()), Path(run_id.into()), HeaderMap::new())
            .await
            .unwrap();
        assert_eq!(
            state
                .artifact_response_budget
                .reserve(1)
                .unwrap_err()
                .problem
                .status,
            503
        );
        drop(response.into_body());
        drop(state.artifact_response_budget.reserve(merged_len).unwrap());

        // A matching validator yields 304 without holding the budget.
        set_budget(&mut state, merged_len);
        let mut headers = HeaderMap::new();
        headers.insert(header::IF_NONE_MATCH, body_etag(&expected).parse().unwrap());
        let response = read_journal(State(state.clone()), Path(run_id.into()), headers)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(response.headers()[header::ETAG], body_etag(&expected));
        drop(state.artifact_response_budget.reserve(merged_len).unwrap());

        let occupied = state.artifact_response_budget.reserve(merged_len).unwrap();
        assert_eq!(
            read_journal(State(state.clone()), Path(run_id.into()), HeaderMap::new(),)
                .await
                .unwrap_err()
                .problem
                .status,
            503
        );
        drop(occupied);
        set_budget(&mut state, merged_len - 1);
        assert_eq!(
            read_journal(State(state.clone()), Path(run_id.into()), HeaderMap::new(),)
                .await
                .unwrap_err()
                .problem
                .status,
            413
        );
        drop(
            state
                .artifact_response_budget
                .reserve(merged_len - 1)
                .unwrap(),
        );

        // A duplicate across streams and an out-of-order source are both
        // corrupt: sorting must not disguise either as a plausible history.
        let error_budget = merged_len + 256;
        set_budget(&mut state, error_budget);
        for malformed in [
            b"{\"seq\":1,\"t\":\"audit-duplicate\"}\n".as_slice(),
            b"{\"seq\":3}\n{\"seq\":2}\n".as_slice(),
        ] {
            std::fs::write(run_dir.join("meta/audit.jsonl"), malformed).unwrap();
            assert_eq!(
                read_journal(State(state.clone()), Path(run_id.into()), HeaderMap::new())
                    .await
                    .unwrap_err()
                    .problem
                    .status,
                500
            );
            drop(
                state
                    .artifact_response_budget
                    .reserve(error_budget)
                    .unwrap(),
            );
        }

        // Corruption is never hidden: a line without `seq` (or invalid JSON)
        // fails the request and releases the reservation.
        std::fs::write(run_dir.join("meta/audit.jsonl"), b"{\"t\":\"no-seq\"}\n").unwrap();
        assert_eq!(
            read_journal(State(state.clone()), Path(run_id.into()), HeaderMap::new(),)
                .await
                .unwrap_err()
                .problem
                .status,
            500
        );
        drop(
            state
                .artifact_response_budget
                .reserve(error_budget)
                .unwrap(),
        );
        std::fs::write(run_dir.join("meta/audit.jsonl"), b"not json\n").unwrap();
        assert_eq!(
            read_journal(State(state.clone()), Path(run_id.into()), HeaderMap::new(),)
                .await
                .unwrap_err()
                .problem
                .status,
            500
        );
        drop(
            state
                .artifact_response_budget
                .reserve(error_budget)
                .unwrap(),
        );
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn merged_journal_stream_preserves_long_unterminated_chunk_boundaries() {
        use super::super::artifact_response::ArtifactResponseBudget;

        let prefix = b"{\"seq\":1,\"payload\":\"";
        let suffix = b"\"}";
        for record_len in [MERGED_JOURNAL_CHUNK_BYTES, MERGED_JOURNAL_CHUNK_BYTES + 1] {
            let payload_len = record_len - prefix.len() - suffix.len();
            let mut record = Vec::with_capacity(record_len);
            record.extend_from_slice(prefix);
            record.resize(record.len() + payload_len, b'x');
            record.extend_from_slice(suffix);
            assert_eq!(record.len(), record_len);

            let mut expected = record.clone();
            expected.push(b'\n');
            let output_len = expected.len() as u64;
            let budget = ArtifactResponseBudget::new(Some(output_len)).unwrap();
            let reservation = budget.reserve(output_len).unwrap();
            let response = merged_journal_response(
                &HeaderMap::new(),
                record,
                Vec::new(),
                output_len,
                reservation,
            )
            .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[header::ETAG], body_etag(&expected));
            assert_eq!(
                response.headers()[header::CONTENT_LENGTH],
                output_len.to_string().as_str()
            );

            let mut data = response.into_body().into_data_stream();
            let first = FuturesStreamExt::next(&mut data)
                .await
                .expect("first chunk")
                .unwrap();
            assert_eq!(first.len(), MERGED_JOURNAL_CHUNK_BYTES);
            assert!(
                budget.reserve(1).is_err(),
                "one extra byte must not fit while the first chunk is delivered"
            );
            let second = FuturesStreamExt::next(&mut data)
                .await
                .expect("second chunk")
                .unwrap();
            assert_eq!(second.len(), expected.len() - MERGED_JOURNAL_CHUNK_BYTES);
            assert_eq!(second.last(), Some(&b'\n'));
            assert!(
                FuturesStreamExt::next(&mut data).await.is_none(),
                "the second chunk must exhaust the body"
            );
            let served: Vec<u8> = [first.as_ref(), second.as_ref()].concat();
            assert_eq!(served, expected, "record length {record_len}");
            // EOF releases the server-side reservation even while the stream
            // object and emitted chunks remain alive.
            drop(budget.reserve(output_len).unwrap());
        }
    }

    #[test]
    fn journal_seq_skips_large_plain_payloads() {
        let mut line = b"{\"seq\":7,\"payload\":\"".to_vec();
        line.resize(line.len() + 512 * 1024, b'x');
        line.extend_from_slice(b"\",\"arr\":[");
        for index in 0..5_000_u32 {
            if index > 0 {
                line.push(b',');
            }
            line.extend_from_slice(index.to_string().as_bytes());
        }
        line.extend_from_slice(b"],\"obj\":{\"nested\":\"");
        line.resize(line.len() + 256 * 1024, b'y');
        line.extend_from_slice(b"\"}}\n");
        let records = decode_journal_records(&line, 0).expect("large plain payloads must decode");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].seq, 7);
        assert!(records[0].terminated);
    }

    #[test]
    fn journal_seq_nesting_limit_matches_value_parser() {
        for array_depth in [125, 126, 127, 128, 262_144] {
            let mut line = b"{\"seq\":1,\"payload\":".to_vec();
            line.extend(std::iter::repeat_n(b'[', array_depth));
            line.push(b'0');
            line.extend(std::iter::repeat_n(b']', array_depth));
            line.extend_from_slice(b"}\n");

            let legacy = serde_json::from_slice::<serde_json::Value>(&line)
                .ok()
                .and_then(|value| value.get("seq").and_then(serde_json::Value::as_u64));
            let actual = decode_journal_records(&line, 0)
                .ok()
                .and_then(|records| records.first().map(|record| record.seq));
            assert_eq!(actual, legacy, "array depth {array_depth}");
        }
    }

    #[test]
    fn journal_seq_preflight_ignores_structure_and_numbers_in_strings() {
        let line = b"{\"seq\":7,\"payload\":\"{}[]\\\"1e400\"}\n";
        let records = decode_journal_records(line, 0).expect("string contents are not JSON tokens");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].seq, 7);
    }

    #[test]
    fn journal_seq_rejects_out_of_range_nested_numbers_like_value_parser() {
        let line = b"{\"seq\":1,\"payload\":{\"count\":1e400}}\n";
        let legacy = serde_json::from_slice::<serde_json::Value>(line)
            .ok()
            .and_then(|value| value.get("seq").and_then(serde_json::Value::as_u64));
        assert_eq!(
            legacy, None,
            "fixture must exceed serde_json Value's number range"
        );
        assert_eq!(
            decode_journal_records(line, 0)
                .ok()
                .and_then(|records| records.first().map(|record| record.seq)),
            legacy
        );
    }

    #[test]
    fn journal_seq_skips_large_escaped_payload() {
        let mut line = b"{\"seq\":8,\"payload\":\"".to_vec();
        for _ in 0..100_000 {
            line.extend_from_slice(b"a\\\"b\\\\c\\n\\u00e9");
        }
        line.extend_from_slice(b"\"}\n");
        let records = decode_journal_records(&line, 0).expect("large escaped payload must decode");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].seq, 8);
        // An escaped non-`seq` key validates without affecting the result.
        let escaped_key = b"{\"seq\":9,\"a\\\"b\":\"x\"}\n".as_slice();
        let records = decode_journal_records(escaped_key, 0).expect("escaped keys must decode");
        assert_eq!(records[0].seq, 9);
    }

    #[test]
    fn journal_seq_decodes_escaped_seq_key() {
        for (line, expected) in [
            (b"{\"\\u0073eq\":11}\n".as_slice(), 11),
            (b"{\"s\\u0065q\":12}\n".as_slice(), 12),
            (b"{\"se\\u0071\":13}\n".as_slice(), 13),
            (b"{\"\\u0073\\u0065\\u0071\":14}\n".as_slice(), 14),
        ] {
            let records = decode_journal_records(line, 0).expect("escaped seq key must decode");
            assert_eq!(records.len(), 1);
            assert_eq!(
                records[0].seq,
                expected,
                "escaped seq key must decode: {}",
                String::from_utf8_lossy(line)
            );
            assert!(records[0].terminated);
        }
        // Escaped duplicates obey last-wins, including mixed plain/escaped spellings.
        let records = decode_journal_records(b"{\"seq\":1,\"\\u0073eq\":2}\n", 0)
            .expect("plain-then-escaped duplicate");
        assert_eq!(records[0].seq, 2);
        let records = decode_journal_records(b"{\"\\u0073eq\":1,\"seq\":2}\n", 0)
            .expect("escaped-then-plain duplicate");
        assert_eq!(records[0].seq, 2);
        let records = decode_journal_records(b"{\"\\u0073eq\":1,\"\\u0073eq\":3}\n", 0)
            .expect("escaped duplicate");
        assert_eq!(records[0].seq, 3);
        // Uppercase `S` is not `seq`, so the line carries no usable seq.
        assert!(
            decode_journal_records(b"{\"\\u0053eq\":1}\n", 0).is_err(),
            "uppercase escaped key must not match seq"
        );
    }

    #[test]
    fn journal_seq_skips_large_escaped_key() {
        // A single very long escaped key stays borrowed as `RawValue`: it is
        // compared to `seq` without unescaping into an owned buffer.
        let mut line = b"{\"".to_vec();
        for _ in 0..100_000 {
            line.extend_from_slice(b"a\\\"b\\\\c\\n\\u00e9");
        }
        line.extend_from_slice(b"\":1,\"seq\":10}\n");
        let records = decode_journal_records(&line, 0).expect("large escaped key must decode");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].seq, 10);
        assert!(records[0].terminated);
        // The large escaped key after `seq` validates the same way.
        let mut line = b"{\"seq\":10,\"".to_vec();
        for _ in 0..100_000 {
            line.extend_from_slice(b"a\\\"b\\\\c\\n\\u00e9");
        }
        line.extend_from_slice(b"\":1}\n");
        let records =
            decode_journal_records(&line, 0).expect("large trailing escaped key must decode");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].seq, 10);
        assert!(records[0].terminated);
    }

    #[test]
    fn journal_seq_last_duplicate_wins() {
        let records = decode_journal_records(b"{\"seq\":1,\"seq\":2}\n", 0).expect("duplicate seq");
        assert_eq!(records[0].seq, 2);
        let records = decode_journal_records(b"{\"seq\":\"bad\",\"seq\":3}\n", 0)
            .expect("invalid-then-valid duplicate must use the last seq");
        assert_eq!(records[0].seq, 3);
        let records = decode_journal_records(b"{\"seq\":[],\"seq\":4}\n", 0)
            .expect("array-then-valid duplicate must use the last seq");
        assert_eq!(records[0].seq, 4);
        assert!(
            decode_journal_records(b"{\"seq\":3,\"seq\":\"bad\"}\n", 0).is_err(),
            "valid-then-invalid duplicate must fail closed"
        );
        assert!(
            decode_journal_records(b"{\"seq\":3,\"seq\":null}\n", 0).is_err(),
            "valid-then-null duplicate must fail closed"
        );
    }

    #[test]
    fn journal_seq_large_escaped_invalid_seq_then_valid_wins() {
        // A huge escaped string in `seq` stays borrowed as `RawValue`: the
        // invalid first `seq` records `None` without unescaping, so the later
        // valid duplicate still wins. The mirror order must fail closed.
        let mut line = b"{\"seq\":\"".to_vec();
        for _ in 0..100_000 {
            line.extend_from_slice(b"a\\\"b\\\\c\\n\\u00e9");
        }
        line.extend_from_slice(b"\",\"seq\":9}\n");
        let records = decode_journal_records(&line, 0)
            .expect("large escaped invalid seq then valid must decode");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].seq, 9);
        assert!(records[0].terminated);
        let mut line = b"{\"seq\":9,\"seq\":\"".to_vec();
        for _ in 0..100_000 {
            line.extend_from_slice(b"a\\\"b\\\\c\\n\\u00e9");
        }
        line.extend_from_slice(b"\"}\n");
        assert!(
            decode_journal_records(&line, 0).is_err(),
            "valid-then-large-escaped-invalid duplicate must fail closed"
        );
    }

    #[test]
    fn journal_seq_rejects_invalid_seq() {
        for line in [
            b"{}\n".as_slice(),
            b"{\"a\":1}\n".as_slice(),
            b"{\"seq\":\"1\"}\n".as_slice(),
            b"{\"seq\":1.0}\n".as_slice(),
            b"{\"seq\":1e3}\n".as_slice(),
            b"{\"seq\":-1}\n".as_slice(),
            b"{\"seq\":null}\n".as_slice(),
            b"{\"seq\":true}\n".as_slice(),
            b"{\"seq\":[]}\n".as_slice(),
            b"{\"seq\":{\"n\":1}}\n".as_slice(),
            b"{\"seq\":18446744073709551616}\n".as_slice(),
        ] {
            assert!(
                decode_journal_records(line, 0).is_err(),
                "invalid seq must fail closed: {}",
                String::from_utf8_lossy(line)
            );
        }
    }

    #[test]
    fn journal_seq_rejects_malformed_and_trailing_input() {
        for line in [
            b"{\"seq\":1".as_slice(),
            b"{\"seq\":1,}\n".as_slice(),
            b"{\"seq\":}\n".as_slice(),
            b"not json\n".as_slice(),
            b"{\"seq\":1} trailing\n".as_slice(),
            b"{\"seq\":1} {\"seq\":2}\n".as_slice(),
            b"{\"seq\":\"\\ud800\"}\n".as_slice(),
        ] {
            assert!(
                decode_journal_records(line, 0).is_err(),
                "malformed/trailing input must fail closed: {}",
                String::from_utf8_lossy(line)
            );
        }
    }

    #[test]
    fn journal_seq_validates_surrogate_pairs_in_all_strings() {
        for line in [
            b"{\"seq\":1,\"payload\":\"\\ud800\"}\n".as_slice(),
            b"{\"seq\":1,\"payload\":\"\\udc00\"}\n".as_slice(),
            b"{\"\\ud800\":0,\"seq\":1}\n".as_slice(),
        ] {
            assert!(
                decode_journal_records(line, 0).is_err(),
                "unpaired surrogate must fail closed: {}",
                String::from_utf8_lossy(line)
            );
        }
        let valid_pair = b"{\"seq\":1,\"payload\":\"\\ud83d\\ude00\"}\n";
        assert!(decode_journal_records(valid_pair, 0).is_ok());
    }

    #[test]
    fn journal_seq_rejects_non_object_roots() {
        for line in [
            b"[]\n".as_slice(),
            b"\"seq\"\n".as_slice(),
            b"1\n".as_slice(),
            b"null\n".as_slice(),
            b"true\n".as_slice(),
        ] {
            assert!(
                decode_journal_records(line, 0).is_err(),
                "non-object root must fail closed: {}",
                String::from_utf8_lossy(line)
            );
        }
    }

    #[tokio::test]
    async fn buffered_run_views_share_budget_until_response_bytes_drop() {
        use super::super::artifact_response::ArtifactResponseBudget;
        use std::collections::{BTreeMap, BTreeSet};
        async fn view(
            state: Arc<AppState>,
            snapshot: bool,
            headers: HeaderMap,
        ) -> Result<Response, ApiHttpError> {
            if snapshot {
                run_snapshot(State(state), Path("budget-run".into()), headers).await
            } else {
                run_artifacts(State(state), Path("budget-run".into()), headers).await
            }
        }
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("json-budget-{}", uuid::Uuid::now_v7()));
        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None).unwrap();
        let run_dir = runs.join("budget-run");
        std::fs::create_dir_all(run_dir.join("meta")).unwrap();
        std::fs::create_dir_all(run_dir.join("workspace")).unwrap();
        let started = serde_json::json!({"t": "run_started", "seq": 1, "run_id": "budget-run",
            "trace_id": "ab".repeat(16), "span_id": "cd01", "ts": "2099-01-01T00:00:00Z",
            "generator": "demo@1.0.0", "generator_path": service::DIRECT_FIXTURE.root, "contract_sha256": service::DIRECT_FIXTURE.sha256, "inputs": {},
            "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
            "resource_hashes": [], "schema_version": api::JOURNAL_SCHEMA_VERSION,
            // A future start keeps the display-only live duration at zero.
            "elapsed_budget_mode": "wall_clock"});
        std::fs::write(run_dir.join("meta/journal.jsonl"), format!("{started}\n")).unwrap();
        // Current-form run, so it carries the engine writer identity sidecar.
        std::fs::write(
            run_dir.join("meta/journal-identity.json"),
            serde_json::json!({"generator_path": service::DIRECT_FIXTURE.root, "contract_sha256": service::DIRECT_FIXTURE.sha256, "read_bounds": engine::RunReadBounds::from_manifest(&service::DIRECT_FIXTURE.manifest).unwrap()}).to_string(),
        )
        .unwrap();
        std::fs::write(run_dir.join("workspace/a.bin"), b"data").unwrap();
        let artifact = artifact_for(b"data");
        std::fs::write(
            run_dir.join("meta/outputs.json"),
            serde_json::to_vec(&model::OutputManifest {
                artifacts: vec![model::OutputArtifact {
                    path: "a.bin".into(),
                    ..artifact
                }],
            })
            .unwrap(),
        )
        .unwrap();
        let mut state = Arc::new(AppState {
            service,
            runs_dir: runs.clone(),
            oauth_origin: None,
            oauth_allowed_origins: BTreeSet::new(),
            oauth_callback_url: None,
            idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
            idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
            idempotency_ttl: policy::IDEMPOTENCY_TTL,
            idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
            idempotency_sweep: Default::default(),
            api_token_digest: None,
            artifact_limits: service::ArtifactZipLimits::default(),
            artifact_response_budget: ArtifactResponseBudget::new(None).unwrap(),
            asset_limit: None,
            max_request_bytes: None,
            metrics_policy: crate::server::MetricsPolicy::default(),
            shutdown: tokio_util::sync::CancellationToken::new(),
        });
        for snapshot in [false, true] {
            let expected = if snapshot {
                state
                    .service
                    .snapshot_json("budget-run".into(), &state.artifact_limits)
                    .await
                    .unwrap()
            } else {
                state
                    .service
                    .artifacts_json("budget-run".into(), &state.artifact_limits)
                    .await
                    .unwrap()
            };
            let bytes = expected.len() as u64;
            let cap = bytes * 2 + 4;
            Arc::get_mut(&mut state).unwrap().artifact_response_budget =
                ArtifactResponseBudget::new(Some(cap)).unwrap();
            let artifact = read_artifact(
                State(state.clone()),
                Path(("budget-run".into(), "a.bin".into())),
                HeaderMap::new(),
            )
            .await
            .unwrap();
            let (first, second) = tokio::join!(
                view(state.clone(), snapshot, HeaderMap::new()),
                view(state.clone(), snapshot, HeaderMap::new())
            );
            let first = first.unwrap();
            let second = second.unwrap();
            assert_eq!(
                view(state.clone(), snapshot, HeaderMap::new())
                    .await
                    .unwrap_err()
                    .problem
                    .status,
                503
            );
            assert_eq!(first.headers()[header::ETAG], body_etag(&expected));
            assert_eq!(first.headers()[header::CONTENT_TYPE], "application/json");
            assert_eq!(first.headers()[header::CACHE_CONTROL], "no-store");
            drop(first);
            drop(
                view(state.clone(), snapshot, HeaderMap::new())
                    .await
                    .unwrap(),
            );
            drop(second);
            drop(artifact);
            drop(state.artifact_response_budget.reserve(cap).unwrap());
            Arc::get_mut(&mut state).unwrap().artifact_response_budget =
                ArtifactResponseBudget::new(Some(bytes)).unwrap();
            let response = view(state.clone(), snapshot, HeaderMap::new())
                .await
                .unwrap();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(&body[..], expected);
            assert_eq!(
                state
                    .artifact_response_budget
                    .reserve(1)
                    .unwrap_err()
                    .problem
                    .status,
                503
            );
            drop(body);
            drop(state.artifact_response_budget.reserve(bytes).unwrap());
            let mut headers = HeaderMap::new();
            headers.insert(header::IF_NONE_MATCH, body_etag(&expected).parse().unwrap());
            let response = view(state.clone(), snapshot, headers.clone())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
            assert_eq!(response.headers()[header::ETAG], body_etag(&expected));
            drop(state.artifact_response_budget.reserve(bytes).unwrap());
            assert!(
                axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .is_empty()
            );
            headers.insert(header::IF_NONE_MATCH, "malformed".parse().unwrap());
            assert_eq!(
                view(state.clone(), snapshot, headers)
                    .await
                    .unwrap_err()
                    .problem
                    .status,
                400
            );
            drop(state.artifact_response_budget.reserve(bytes).unwrap());
            let missing = run_snapshot(
                State(state.clone()),
                Path("missing".into()),
                HeaderMap::new(),
            )
            .await
            .unwrap_err();
            assert_eq!(missing.problem.status, 404);
            drop(state.artifact_response_budget.reserve(bytes).unwrap());
            Arc::get_mut(&mut state).unwrap().artifact_response_budget =
                ArtifactResponseBudget::new(Some(bytes - 1)).unwrap();
            assert_eq!(
                view(state.clone(), snapshot, HeaderMap::new())
                    .await
                    .unwrap_err()
                    .problem
                    .status,
                413
            );
            drop(state.artifact_response_budget.reserve(bytes - 1).unwrap());
        }
        std::fs::remove_dir_all(runs).unwrap();
    }

    #[tokio::test]
    async fn dedicated_list_and_single_bounds_reject_before_conditionals() {
        use axum::extract::{Path, State};
        use axum::http::{HeaderMap, StatusCode, header};
        use std::collections::{BTreeMap, BTreeSet};
        use std::sync::Arc;
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("tempdir must be UTF-8")
            .join(format!("dedicated-bounds-{}", uuid::Uuid::now_v7()));
        let _ = std::fs::remove_dir_all(&runs);
        std::fs::create_dir_all(&runs).expect("runs dir");
        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|path| path.parent())
            .expect("workspace root")
            .to_path_buf();
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service");
        let run_id = "bounds-run".to_string();
        let run_dir = runs.join(&run_id);
        write_started_journal(&runs, &run_id);
        std::fs::create_dir_all(run_dir.join("workspace")).expect("workspace");
        let payload = vec![b'y'; 2048];
        std::fs::write(run_dir.join("workspace/large.bin"), &payload).expect("artifact file");
        let digest = {
            use sha2::Digest as _;
            hex::encode(sha2::Sha256::digest(&payload))
        };
        let manifest = serde_json::json!({
            "artifacts": [{ "path": "large.bin", "sha256": digest, "bytes": 2048, "label": "Large", "required": true }]
        });
        std::fs::write(
            run_dir.join("meta/outputs.json"),
            serde_json::to_vec(&manifest).expect("manifest"),
        )
        .expect("manifest write");
        let raw = std::fs::read(run_dir.join("meta/outputs.json")).unwrap();
        let normalized =
            serde_json::to_vec(&serde_json::from_slice::<model::OutputManifest>(&raw).unwrap())
                .unwrap();
        assert!(normalized.len() > raw.len());
        let make_state = |limits: service::ArtifactZipLimits| {
            Arc::new(crate::server::config::AppState {
                service: service.clone(),
                runs_dir: runs.clone(),
                oauth_origin: None,
                oauth_allowed_origins: BTreeSet::new(),
                oauth_callback_url: None,
                idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
                idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
                idempotency_ttl: policy::IDEMPOTENCY_TTL,
                idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
                idempotency_sweep: Default::default(),
                api_token_digest: None,
                artifact_limits: limits,
                artifact_response_budget:
                    super::super::artifact_response::ArtifactResponseBudget::new(None).unwrap(),
                asset_limit: None,
                max_request_bytes: None,
                metrics_policy: crate::server::MetricsPolicy::default(),
                shutdown: tokio_util::sync::CancellationToken::new(),
            })
        };
        let ok_state = make_state(service::ArtifactZipLimits::default());
        let ok_list = run_artifacts(
            State(ok_state.clone()),
            Path(run_id.clone()),
            HeaderMap::new(),
        )
        .await
        .expect("default list must succeed");
        assert_eq!(ok_list.status(), StatusCode::OK);
        for (limit, succeeds) in [
            (normalized.len(), true),
            (normalized.len() - 1, false),
            (raw.len() - 1, false),
        ] {
            let limited = make_state(service::ArtifactZipLimits {
                max_bytes: Some(limit as u64),
                max_entries: None,
            });
            let result =
                run_artifacts(State(limited), Path(run_id.clone()), HeaderMap::new()).await;
            assert_eq!(result.is_ok(), succeeds, "list cap {limit}");
            if let Err(error) = result {
                assert_eq!(error.problem.status, 413);
            }
        }
        std::fs::write(run_dir.join("meta/outputs.json"), &normalized).unwrap();
        let raw_exact = make_state(service::ArtifactZipLimits {
            max_bytes: Some(normalized.len() as u64),
            max_entries: None,
        });
        assert_eq!(
            run_artifacts(State(raw_exact), Path(run_id.clone()), HeaderMap::new())
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        std::fs::write(run_dir.join("meta/outputs.json"), &raw).unwrap();
        let entry_limited = make_state(service::ArtifactZipLimits {
            max_bytes: None,
            max_entries: Some(0),
        });
        let entry_err = run_artifacts(
            State(entry_limited.clone()),
            Path(run_id.clone()),
            HeaderMap::new(),
        )
        .await
        .expect_err("zero entry cap must refuse the list");
        assert_eq!(entry_err.problem.status, 422);
        let byte_limited = make_state(service::ArtifactZipLimits {
            max_bytes: Some(1024),
            max_entries: None,
        });
        let strong = format!("\"{digest}\"");
        let mut precond = HeaderMap::new();
        precond.insert(header::IF_NONE_MATCH, strong.parse().expect("etag"));
        precond.insert(header::RANGE, "bytes=0-99".parse().expect("range"));
        let single_err = read_artifact(
            State(byte_limited.clone()),
            Path((run_id.clone(), "large.bin".to_string())),
            precond,
        )
        .await
        .expect_err("over-limit single file must refuse before 304/Range");
        assert_eq!(
            single_err.problem.status, 413,
            "must be 413, not 304 or 206"
        );
        let mut conditional = HeaderMap::new();
        conditional.insert(header::IF_NONE_MATCH, strong.parse().unwrap());
        std::fs::write(run_dir.join("meta/outputs.json"), serde_json::to_vec(&serde_json::json!({
            "artifacts": [{ "path": "large.bin", "sha256": digest, "bytes": 1, "label": "Large", "required": true }]
        })).unwrap()).unwrap();
        let actual_err = read_artifact(
            State(byte_limited.clone()),
            Path((run_id.clone(), "large.bin".to_string())),
            conditional,
        )
        .await
        .expect_err("actual full size must be checked before 304");
        assert_eq!(actual_err.problem.status, 413);
        let mismatch_conditional = make_state(service::ArtifactZipLimits {
            max_bytes: Some(4096),
            max_entries: None,
        });
        let mut mismatch_etag = HeaderMap::new();
        mismatch_etag.insert(header::IF_NONE_MATCH, strong.parse().unwrap());
        let mismatch_error = read_artifact(
            State(mismatch_conditional),
            Path((run_id.clone(), "large.bin".to_string())),
            mismatch_etag,
        )
        .await
        .expect_err("a matching tag cannot mask a manifest/file size mismatch");
        assert_eq!(mismatch_error.problem.status, 500);
        std::fs::write(run_dir.join("meta/outputs.json"), raw).unwrap();
        let larger = make_state(service::ArtifactZipLimits {
            max_bytes: Some(4096),
            max_entries: Some(10),
        });
        let ok_single = read_artifact(
            State(larger.clone()),
            Path((run_id.clone(), "large.bin".to_string())),
            HeaderMap::new(),
        )
        .await
        .expect("explicit larger override must admit the file");
        assert_eq!(ok_single.status(), StatusCode::OK);
        let mut repeated_if_range = HeaderMap::new();
        repeated_if_range.append(header::RANGE, "bytes=0-1".parse().unwrap());
        repeated_if_range.append(header::IF_RANGE, strong.parse().unwrap());
        repeated_if_range.append(header::IF_RANGE, "\"different\"".parse().unwrap());
        let full = read_artifact(
            State(larger.clone()),
            Path((run_id.clone(), "large.bin".to_string())),
            repeated_if_range,
        )
        .await
        .expect("conflicting repeated If-Range fields must not enable a partial response");
        assert_eq!(full.status(), StatusCode::OK);
        assert_eq!(
            axum::body::to_bytes(full.into_body(), 4096)
                .await
                .expect("repeated If-Range fallback body"),
            payload.as_slice()
        );
        for (if_range, expected_status, expected_body) in [
            (strong.as_str(), StatusCode::PARTIAL_CONTENT, &payload[..2]),
            ("\"different\"", StatusCode::OK, payload.as_slice()),
        ] {
            let mut conditional_range = HeaderMap::new();
            conditional_range.insert(header::RANGE, "bytes=0-1".parse().unwrap());
            conditional_range.insert(header::IF_RANGE, if_range.parse().unwrap());
            let response = read_artifact(
                State(larger.clone()),
                Path((run_id.clone(), "large.bin".to_string())),
                conditional_range,
            )
            .await
            .expect("single If-Range values preserve validator behavior");
            assert_eq!(response.status(), expected_status, "If-Range {if_range}");
            assert_eq!(
                axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .expect("conditional-range body"),
                expected_body,
                "If-Range {if_range}"
            );
        }
        let mut valid_range = HeaderMap::new();
        valid_range.insert(header::RANGE, "bytes=0-1".parse().unwrap());
        let partial = read_artifact(
            State(larger.clone()),
            Path((run_id.clone(), "large.bin".to_string())),
            valid_range,
        )
        .await
        .expect("in-limit range must remain available");
        assert_eq!(partial.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            partial.headers().get(header::CONTENT_RANGE).unwrap(),
            "bytes 0-1/2048"
        );
        assert_eq!(
            axum::body::to_bytes(partial.into_body(), 16)
                .await
                .expect("partial body"),
            &payload[..2]
        );
        let mut mixed_case_range = HeaderMap::new();
        mixed_case_range.insert(header::RANGE, "Bytes=0-1".parse().unwrap());
        let mixed_case_partial = read_artifact(
            State(larger.clone()),
            Path((run_id.clone(), "large.bin".to_string())),
            mixed_case_range,
        )
        .await
        .expect("mixed-case bytes unit is supported");
        assert_eq!(mixed_case_partial.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            mixed_case_partial
                .headers()
                .get(header::CONTENT_RANGE)
                .unwrap(),
            "bytes 0-1/2048"
        );
        assert_eq!(
            axum::body::to_bytes(mixed_case_partial.into_body(), 16)
                .await
                .expect("mixed-case partial body"),
            &payload[..2]
        );
        for range_value in [
            "bytes=0-18446744073709551616",
            "bytes=-18446744073709551616",
        ] {
            let mut oversized_range = HeaderMap::new();
            oversized_range.insert(header::RANGE, range_value.parse().unwrap());
            let response = read_artifact(
                State(larger.clone()),
                Path((run_id.clone(), "large.bin".to_string())),
                oversized_range,
            )
            .await
            .expect("oversized end and suffix decimals still describe satisfiable ranges");
            assert_eq!(
                response.status(),
                StatusCode::PARTIAL_CONTENT,
                "{range_value}"
            );
            assert_eq!(
                response.headers().get(header::CONTENT_RANGE).unwrap(),
                "bytes 0-2047/2048",
                "{range_value}"
            );
            assert_eq!(
                axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .expect("oversized range body"),
                payload.as_slice(),
                "{range_value}"
            );
        }
        for unsatisfiable in ["bytes=18446744073709551616-", "bytes=+0-+1", "bytes=0-+1"] {
            let mut invalid_range = HeaderMap::new();
            invalid_range.insert(header::RANGE, unsatisfiable.parse().unwrap());
            let response = read_artifact(
                State(larger.clone()),
                Path((run_id.clone(), "large.bin".to_string())),
                invalid_range,
            )
            .await
            .expect("oversized start and signed numerals should be unsatisfiable");
            assert_eq!(
                response.status(),
                StatusCode::RANGE_NOT_SATISFIABLE,
                "{unsatisfiable}"
            );
            assert_eq!(
                response.headers().get(header::CONTENT_RANGE).unwrap(),
                "bytes */2048",
                "{unsatisfiable}"
            );
        }
        for unsupported in ["items=0-1", "bytes=0-1,2-3"] {
            let mut unsupported_range = HeaderMap::new();
            unsupported_range.insert(header::RANGE, unsupported.parse().unwrap());
            let full = read_artifact(
                State(larger.clone()),
                Path((run_id.clone(), "large.bin".to_string())),
                unsupported_range,
            )
            .await
            .expect("unknown units and multipart ranges fall back to full response");
            assert_eq!(full.status(), StatusCode::OK, "{unsupported}");
            assert_eq!(
                axum::body::to_bytes(full.into_body(), 4096)
                    .await
                    .expect("full fallback body"),
                payload.as_slice(),
                "{unsupported}"
            );
        }
        let mut repeated_ranges = HeaderMap::new();
        repeated_ranges.append(header::RANGE, "bytes=0-0".parse().unwrap());
        repeated_ranges.append(header::RANGE, "bytes=1-1".parse().unwrap());
        let full = read_artifact(
            State(larger.clone()),
            Path((run_id.clone(), "large.bin".to_string())),
            repeated_ranges,
        )
        .await
        .expect("repeated range field lines must not return an incomplete partial response");
        assert_eq!(
            full.status(),
            StatusCode::OK,
            "repeated ranges fall back to full body"
        );
        assert_eq!(
            axum::body::to_bytes(full.into_body(), 4096)
                .await
                .expect("repeated-range fallback body"),
            payload.as_slice()
        );
        let mut range = HeaderMap::new();
        range.insert(header::RANGE, "bytes=0-1".parse().unwrap());
        let error = read_artifact(
            State(byte_limited.clone()),
            Path((run_id.clone(), "large.bin".to_string())),
            range,
        )
        .await
        .expect_err("range must not bypass full-file bound");
        assert_eq!(error.problem.status, 413);
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(run_dir.join("workspace/large.bin"))
            .unwrap();
        file.set_len(16 * 1024 * 1024 + 1).unwrap();
        let digest = {
            use sha2::Digest as _;
            hex::encode(sha2::Sha256::digest(
                std::fs::read(run_dir.join("workspace/large.bin")).unwrap(),
            ))
        };
        let strong = format!("\"{digest}\"");
        let artifact = serde_json::json!({"path":"large.bin", "sha256":digest, "bytes":16 * 1024 * 1024 + 1, "label":"Large", "required":true});
        std::fs::write(
            run_dir.join("meta/outputs.json"),
            serde_json::to_vec(&serde_json::json!({"artifacts":[artifact.clone()]})).unwrap(),
        )
        .unwrap();
        let mut condition = HeaderMap::new();
        condition.insert(header::IF_NONE_MATCH, strong.parse().unwrap());
        assert_eq!(
            read_artifact(
                State(ok_state.clone()),
                Path((run_id.clone(), "large.bin".to_string())),
                condition.clone()
            )
            .await
            .unwrap_err()
            .problem
            .status,
            413
        );
        let overridden = make_state(service::ArtifactZipLimits {
            max_bytes: Some(16 * 1024 * 1024 + 1),
            max_entries: Some(1001),
        });
        assert_eq!(
            read_artifact(
                State(overridden.clone()),
                Path((run_id.clone(), "large.bin".to_string())),
                condition
            )
            .await
            .unwrap()
            .status(),
            StatusCode::NOT_MODIFIED
        );
        assert_eq!(
            read_artifact(
                State(overridden.clone()),
                Path((run_id.clone(), "large.bin".to_string())),
                HeaderMap::new()
            )
            .await
            .unwrap()
            .status(),
            StatusCode::OK
        );
        let empty_digest = {
            use sha2::Digest as _;
            hex::encode(sha2::Sha256::digest(b""))
        };
        let many_artifacts = (0..1001)
            .map(|index| {
                let path = format!("empty-{index}.bin");
                std::fs::write(run_dir.join("workspace").join(&path), []).unwrap();
                serde_json::json!({
                    "path": path,
                    "sha256": empty_digest,
                    "bytes": 0,
                    "label": "Empty",
                    "required": true
                })
            })
            .collect::<Vec<_>>();
        std::fs::write(
            run_dir.join("meta/outputs.json"),
            serde_json::to_vec(&serde_json::json!({"artifacts": many_artifacts})).unwrap(),
        )
        .unwrap();
        assert_eq!(
            run_artifacts(State(ok_state), Path(run_id.clone()), HeaderMap::new())
                .await
                .unwrap_err()
                .problem
                .status,
            422
        );
        assert_eq!(
            run_artifacts(State(overridden), Path(run_id.clone()), HeaderMap::new())
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn dedicated_zip_stream_overrun_is_a_body_error_not_truncation() {
        use axum::extract::{Path, State};
        use std::collections::{BTreeMap, BTreeSet};
        use std::sync::Arc;
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("tempdir must be UTF-8")
            .join(format!("dedicated-zip-stream-{}", uuid::Uuid::now_v7()));
        let _ = std::fs::remove_dir_all(&runs);
        std::fs::create_dir_all(&runs).expect("runs dir");
        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|path| path.parent())
            .expect("workspace root")
            .to_path_buf();
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service");
        let run_id = "zip-stream-run".to_string();
        let run_dir = runs.join(&run_id);
        write_started_journal(&runs, &run_id);
        std::fs::create_dir_all(run_dir.join("workspace")).expect("workspace");
        let mut payload = vec![0u8; 4096];
        let mut st: u32 = 0x9e3779b9;
        for b in payload.iter_mut() {
            st = st.wrapping_mul(1103515245).wrapping_add(12345);
            *b = (st >> 16) as u8;
        }
        std::fs::write(run_dir.join("workspace/a.bin"), &payload).expect("artifact");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(
                run_dir.join("workspace/a.bin"),
                std::fs::Permissions::from_mode(0o644),
            )
            .expect("mode");
        }
        let digest = {
            use sha2::Digest as _;
            hex::encode(sha2::Sha256::digest(&payload))
        };
        let manifest = serde_json::json!({
            "artifacts": [{ "path": "a.bin", "sha256": digest, "bytes": 4096, "label": "A", "required": true }]
        });
        std::fs::write(
            run_dir.join("meta/outputs.json"),
            serde_json::to_vec(&manifest).expect("manifest"),
        )
        .expect("manifest write");
        let mut probe = std::io::Cursor::new(Vec::new());
        service::write_artifacts_zip_stream_with_limits(
            &run_dir,
            &mut probe,
            &service::ArtifactZipLimits {
                max_bytes: None,
                max_entries: None,
            },
        )
        .expect("full zip must succeed to size the overrun cap");
        let full_bytes = service::read_artifacts_zip_with_limits(
            &run_dir,
            &service::ArtifactZipLimits {
                max_bytes: None,
                max_entries: None,
            },
        )
        .expect("full bytes");
        let capped = (full_bytes.len() - 1) as u64;
        let state =
            Arc::new(crate::server::config::AppState {
                service: service.clone(),
                runs_dir: runs.clone(),
                oauth_origin: None,
                oauth_allowed_origins: BTreeSet::new(),
                oauth_callback_url: None,
                idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
                idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
                idempotency_ttl: policy::IDEMPOTENCY_TTL,
                idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
                idempotency_sweep: Default::default(),
                api_token_digest: None,
                artifact_limits: service::ArtifactZipLimits {
                    max_bytes: Some(capped),
                    max_entries: None,
                },
                artifact_response_budget:
                    super::super::artifact_response::ArtifactResponseBudget::new(None).unwrap(),
                asset_limit: None,
                max_request_bytes: None,
                metrics_policy: crate::server::MetricsPolicy::default(),
                shutdown: tokio_util::sync::CancellationToken::new(),
            });
        let response = read_artifacts_zip(State(state.clone()), Path(run_id.clone()))
            .await
            .expect("zip handler sends headers before the stream fails");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
        assert!(
            body.is_err(),
            "crossing the cap after headers must be a body stream error, not truncated 200"
        );
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn snapshot_get_rejects_oversize_before_conditional_304() {
        use axum::extract::{Path, State};
        use axum::http::{HeaderMap, StatusCode, header};
        use std::collections::{BTreeMap, BTreeSet};
        use std::sync::Arc;
        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|p| p.parent())
            .expect("workspace")
            .to_path_buf();
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("tempdir")
            .join(format!("snapshot-get-{}", uuid::Uuid::now_v7()));
        let _ = std::fs::remove_dir_all(&runs);
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service");
        let make_state = |limits: service::ArtifactZipLimits| {
            Arc::new(crate::server::config::AppState {
                service: service.clone(),
                runs_dir: runs.clone(),
                oauth_origin: None,
                oauth_allowed_origins: BTreeSet::new(),
                oauth_callback_url: None,
                idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
                idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
                idempotency_ttl: policy::IDEMPOTENCY_TTL,
                idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
                idempotency_sweep: Default::default(),
                api_token_digest: None,
                artifact_limits: limits,
                artifact_response_budget:
                    super::super::artifact_response::ArtifactResponseBudget::new(None).unwrap(),
                asset_limit: None,
                max_request_bytes: None,
                metrics_policy: crate::server::MetricsPolicy::default(),
                shutdown: tokio_util::sync::CancellationToken::new(),
            })
        };
        let state = make_state(service::ArtifactZipLimits::default());
        let run_id = state
            .service
            .start_run(api::StartRun {
                generator_id: "hello-template".into(),
                inputs: BTreeMap::from([("name".into(), serde_json::json!("test"))]),
                ..Default::default()
            })
            .await
            .expect("run should start");
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                let snap = state
                    .service
                    .snapshot(run_id.clone())
                    .await
                    .expect("snapshot");
                if snap.state.is_terminal() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("run should settle");
        let response = run_snapshot(State(state.clone()), Path(run_id.clone()), HeaderMap::new())
            .await
            .expect("snapshot get should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        let etag = response
            .headers()
            .get(header::ETAG)
            .expect("snapshot must carry ETag")
            .to_str()
            .expect("ETag ASCII")
            .to_string();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("snapshot body readable");
        assert!(!body.is_empty());
        let mut conditional = HeaderMap::new();
        conditional.insert(header::IF_NONE_MATCH, etag.parse().expect("etag"));
        let not_modified = run_snapshot(
            State(state.clone()),
            Path(run_id.clone()),
            conditional.clone(),
        )
        .await
        .expect("conditional snapshot should respond");
        assert_eq!(not_modified.status(), StatusCode::NOT_MODIFIED);
        let exact_state = make_state(service::ArtifactZipLimits {
            max_bytes: Some(body.len() as u64),
            max_entries: None,
        });
        let exact = run_snapshot(
            State(exact_state.clone()),
            Path(run_id.clone()),
            HeaderMap::new(),
        )
        .await
        .expect("exact body limit must pass");
        assert_eq!(exact.status(), StatusCode::OK);
        let not_modified_exact = run_snapshot(
            State(exact_state.clone()),
            Path(run_id.clone()),
            conditional.clone(),
        )
        .await
        .expect("exact conditional must be 304");
        assert_eq!(not_modified_exact.status(), StatusCode::NOT_MODIFIED);
        let over_state = make_state(service::ArtifactZipLimits {
            max_bytes: Some((body.len() - 1) as u64),
            max_entries: None,
        });
        let over_err = run_snapshot(
            State(over_state.clone()),
            Path(run_id.clone()),
            HeaderMap::new(),
        )
        .await
        .expect_err("over-limit snapshot body must fail");
        assert_eq!(over_err.problem.status, 413);
        let over_conditional_err = run_snapshot(
            State(over_state.clone()),
            Path(run_id.clone()),
            conditional.clone(),
        )
        .await
        .expect_err("over-limit must reject before 304");
        assert_eq!(over_conditional_err.problem.status, 413);
        let entry_state = make_state(service::ArtifactZipLimits {
            max_bytes: None,
            max_entries: Some(0),
        });
        let entry_err = run_snapshot(State(entry_state), Path(run_id.clone()), HeaderMap::new())
            .await
            .expect_err("entry overflow must fail");
        assert_eq!(entry_err.problem.status, 422);
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn snapshot_start_and_fork_replay_converge_without_duplicate() {
        use axum::extract::{Path, State};
        use axum::http::{HeaderMap, HeaderValue, StatusCode};
        use std::collections::{BTreeMap, BTreeSet};
        use std::sync::Arc;
        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|p| p.parent())
            .expect("workspace")
            .to_path_buf();
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("tempdir")
            .join(format!("snapshot-replay-{}", uuid::Uuid::now_v7()));
        let _ = std::fs::remove_dir_all(&runs);
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service");
        let state = Arc::new(crate::server::config::AppState {
            service: service.clone(),
            runs_dir: runs.clone(),
            oauth_origin: None,
            oauth_allowed_origins: BTreeSet::new(),
            oauth_callback_url: None,
            idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
            idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
            idempotency_ttl: policy::IDEMPOTENCY_TTL,
            idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
            idempotency_sweep: Default::default(),
            api_token_digest: None,
            artifact_limits: service::ArtifactZipLimits::default(),
            artifact_response_budget:
                crate::server::artifact_response::ArtifactResponseBudget::new(None).unwrap(),
            asset_limit: None,
            max_request_bytes: None,
            metrics_policy: crate::server::MetricsPolicy::default(),
            shutdown: tokio_util::sync::CancellationToken::new(),
        });
        let request = api::StartRun {
            generator_id: "hello-template".into(),
            inputs: BTreeMap::from([("name".into(), serde_json::json!("test"))]),
            ..Default::default()
        };
        let detail = state
            .service
            .describe("hello-template")
            .await
            .expect("detail");
        let mut headers = HeaderMap::new();
        headers.insert(
            policy::IDEMPOTENCY_HEADER,
            HeaderValue::from_static("snapshot-once"),
        );
        headers.insert(
            "x-qcg-package-sha256",
            HeaderValue::from_str(&detail.package_sha256).expect("package header"),
        );
        let first = crate::server::runs::start_run(
            State(Arc::clone(&state)),
            headers.clone(),
            axum::Json(request.clone()),
        )
        .await
        .expect("first start should succeed");
        assert_eq!(first.status(), StatusCode::CREATED);
        let first_location = first
            .headers()
            .get(axum::http::header::LOCATION)
            .expect("create must carry Location")
            .to_str()
            .expect("location ASCII")
            .to_string();
        assert!(first.headers().contains_key(axum::http::header::ETAG));
        let second = crate::server::runs::start_run(
            State(Arc::clone(&state)),
            headers.clone(),
            axum::Json(request.clone()),
        )
        .await
        .expect("replay must converge");
        assert_eq!(second.status(), StatusCode::CREATED);
        assert_eq!(
            second
                .headers()
                .get(axum::http::header::LOCATION)
                .expect("replay location")
                .to_str()
                .expect("ASCII"),
            first_location
        );
        assert!(second.headers().contains_key(axum::http::header::ETAG));
        assert_eq!(
            state.service.list_run_items().await.expect("list").len(),
            1,
            "replay must not execute a duplicate run"
        );
        let source_id = first_location
            .rsplit('/')
            .next()
            .expect("run id")
            .to_string();
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                let snap = state
                    .service
                    .snapshot(source_id.clone())
                    .await
                    .expect("snapshot");
                if snap.state.is_terminal() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("source should settle");
        let fork_body = api::ForkRun {
            at_seq: 1,
            ..Default::default()
        };
        let mut fork_headers = HeaderMap::new();
        fork_headers.insert(
            policy::IDEMPOTENCY_HEADER,
            HeaderValue::from_static("snapshot-fork-once"),
        );
        let first_fork = crate::server::runs::fork_run(
            State(Arc::clone(&state)),
            fork_headers.clone(),
            Path(source_id.clone()),
            axum::Json(fork_body.clone()),
        )
        .await
        .expect("first fork should succeed");
        assert_eq!(first_fork.status(), StatusCode::CREATED);
        let fork_location = first_fork
            .headers()
            .get(axum::http::header::LOCATION)
            .expect("fork location")
            .to_str()
            .expect("ASCII")
            .to_string();
        let second_fork = crate::server::runs::fork_run(
            State(Arc::clone(&state)),
            fork_headers.clone(),
            Path(source_id.clone()),
            axum::Json(fork_body),
        )
        .await
        .expect("fork replay must converge");
        assert_eq!(
            second_fork
                .headers()
                .get(axum::http::header::LOCATION)
                .expect("fork replay location")
                .to_str()
                .expect("ASCII"),
            fork_location
        );
        assert_eq!(
            state.service.list_run_items().await.expect("list").len(),
            2,
            "fork replay must not duplicate"
        );
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn bundle_http_default_reject_override_pass_cli_unbounded() {
        use axum::extract::{Path, State};
        use std::collections::{BTreeMap, BTreeSet};
        use std::sync::Arc;
        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|p| p.parent())
            .expect("workspace")
            .to_path_buf();
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("tempdir")
            .join(format!("bundle-http-{}", uuid::Uuid::now_v7()));
        let _ = std::fs::remove_dir_all(&runs);
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service");
        let run_id = service
            .start_run(api::StartRun {
                generator_id: "hello-template".into(),
                inputs: BTreeMap::from([("name".into(), serde_json::json!("test"))]),
                ..Default::default()
            })
            .await
            .expect("run should start");
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                let snap = service.snapshot(run_id.clone()).await.expect("snapshot");
                if snap.state.is_terminal() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("run should settle");
        let run_dir = service.run_dir_for(&run_id).await.expect("run dir");
        let big = vec![b'x'; 16 * 1024 * 1024 + 1];
        std::fs::write(service::run_workspace_dir(&run_dir).join("big.bin"), &big).expect("big");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(
                service::run_workspace_dir(&run_dir).join("big.bin"),
                std::fs::Permissions::from_mode(0o644),
            )
            .expect("mode");
        }
        let digest = {
            use sha2::Digest as _;
            hex::encode(sha2::Sha256::digest(&big))
        };
        let mut manifest: model::OutputManifest = serde_json::from_slice(
            &std::fs::read(service::run_meta_dir(&run_dir).join("outputs.json")).expect("manifest"),
        )
        .expect("manifest json");
        manifest.artifacts.push(model::OutputArtifact {
            path: "big.bin".into(),
            sha256: digest,
            bytes: big.len() as u64,
            label: "Big".into(),
            required: true,
            mime: None,
            description: String::new(),
            preview: Default::default(),
        });
        std::fs::write(
            service::run_meta_dir(&run_dir).join("outputs.json"),
            serde_json::to_vec(&manifest).expect("manifest write"),
        )
        .expect("manifest update");
        drop(big);
        let make_state = |limits: service::ArtifactZipLimits| {
            Arc::new(crate::server::config::AppState {
                service: service.clone(),
                runs_dir: runs.clone(),
                oauth_origin: None,
                oauth_allowed_origins: BTreeSet::new(),
                oauth_callback_url: None,
                idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
                idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
                idempotency_ttl: policy::IDEMPOTENCY_TTL,
                idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
                idempotency_sweep: Default::default(),
                api_token_digest: None,
                artifact_limits: limits,
                artifact_response_budget:
                    super::super::artifact_response::ArtifactResponseBudget::new(None).unwrap(),
                asset_limit: None,
                max_request_bytes: None,
                metrics_policy: crate::server::MetricsPolicy::default(),
                shutdown: tokio_util::sync::CancellationToken::new(),
            })
        };
        let default_state = make_state(service::ArtifactZipLimits::default());
        let default_err = read_run_bundle(State(default_state), Path(run_id.clone()))
            .await
            .expect_err("default 16MiB must reject >16MiB bundle");
        assert_eq!(default_err.problem.status, 413);
        let entry_state = make_state(service::ArtifactZipLimits {
            max_bytes: Some(32 * 1024 * 1024),
            max_entries: Some(0),
        });
        let entry_err = read_run_bundle(State(entry_state), Path(run_id.clone()))
            .await
            .expect_err("entry admission must reject before headers");
        assert_eq!(entry_err.problem.status, 422);
        let override_state = make_state(service::ArtifactZipLimits {
            max_bytes: Some(32 * 1024 * 1024),
            max_entries: Some(2000),
        });
        let ok = read_run_bundle(State(override_state), Path(run_id.clone()))
            .await
            .expect("32MiB override must pass");
        assert_eq!(ok.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(ok.into_body(), usize::MAX)
            .await
            .expect("drain");
        assert!(!body.is_empty(), "override body must drain");
        let cli_parts = service
            .run_bundle_parts(&run_id, &service::ArtifactZipLimits::default())
            .await
            .expect("CLI unbounded must prepare");
        let mut cli_buf = Vec::new();
        service::write_run_bundle_stream_with_limits(
            &cli_parts,
            &mut cli_buf,
            &service::ArtifactZipLimits::default(),
        )
        .expect("CLI unbounded must stream");
        assert!(!cli_buf.is_empty(), "CLI body must drain");
        let _ = std::fs::remove_dir_all(&runs);
    }
}
