use super::config::AppState;
use super::error::{ApiHttpError, ReadContext};
use super::idempotency::{IdempotentCall, with_idempotency};
use anyhow::Result;
use api::{AnswerPayload, ConfirmDecision};
use axum::Json;
use axum::body::Body;
use axum::extract::{OriginalUri, Path, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::Response;
use std::sync::Arc;

mod artifacts;
mod events;
mod journal;
pub(crate) use artifacts::{
    content_type_for_name, read_artifact, read_artifacts_zip, read_run_bundle, run_artifacts,
};
pub(crate) use events::run_events;
pub(crate) use journal::read_journal;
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
pub(super) fn weak_etag(value: &str) -> String {
    format!("W/\"{value}\"")
}
/// Parsed `If-None-Match` precondition (RFC 7232).
pub(super) enum IfNoneMatch {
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
pub(super) fn parse_if_none_match(headers: &HeaderMap) -> Result<IfNoneMatch, ApiHttpError> {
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
pub(super) fn tag_list_matches(tags: &[Vec<u8>], current_opaque: &str) -> bool {
    tags.iter()
        .any(|tag| tag.as_slice() == current_opaque.as_bytes())
}
/// Weak comparison of a current opaque tag against a parsed precondition:
/// `*` matches any existing representation, otherwise any listed tag equal
/// to the current one matches (E16).
pub(super) fn if_none_match_matches(precondition: &IfNoneMatch, current_opaque: &str) -> bool {
    match precondition {
        IfNoneMatch::Absent => false,
        IfNoneMatch::Star => true,
        IfNoneMatch::Tags(tags) => tag_list_matches(tags, current_opaque),
    }
}
/// Current opaque tag from a weak ETag value (`W/"..."` or `"..."`).
pub(super) fn current_opaque_tag(etag: &str) -> String {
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
#[cfg(test)]
mod tests;
