use super::config::AppState;
use super::error::{ApiHttpError, ReadContext};
use super::idempotency::{ExecutorContext, IdempotentCall, with_idempotency};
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
/// Serializes an HTTP body, attributing a failure to `operation`.
fn json_body(
    value: &impl serde::Serialize,
    operation: &'static str,
) -> Result<Vec<u8>, ApiHttpError> {
    serde_json::to_vec(value).map_err(|e| ApiHttpError::internal(operation, e))
}
/// Digest body for a target-scoped idempotent mutation: the child id, a NUL
/// separator, then the JSON payload, exactly as the service side reads it.
fn idempotent_body(
    id: &str,
    payload: &impl serde::Serialize,
    operation: &'static str,
) -> Result<Vec<u8>, ApiHttpError> {
    let mut body = id.as_bytes().to_vec();
    body.push(0);
    body.extend_from_slice(&json_body(payload, operation)?);
    Ok(body)
}
/// Reservation guard for target mutations (E02): the pending claim carries the
/// target id, and executing a different run than reserved could never commit.
/// Returns the claimed operation id for the mutations that adopt it.
fn reserved_target(context: ExecutorContext, id: &str) -> Result<Option<String>, api::ApiError> {
    if context.reserved_run_id.as_deref() != Some(id) {
        return Err(api::ApiError::Internal {
            detail: "idempotency reservation does not match the target run".into(),
        });
    }
    Ok(context.operation_id)
}
pub(crate) async fn answer_run(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((id, question_id)): Path<(String, String)>,
    Json(payload): Json<AnswerPayload>,
) -> Result<Response, ApiHttpError> {
    let body = idempotent_body(&question_id, &payload, "answer_run")?;
    with_idempotency(IdempotentCall {
        state: &state,
        headers: &headers,
        scope: "answer",
        target: &id,
        body: &body,
        digest_context: None,
        created: false,
        reserved_run_id: Some(id.clone()),
        execute: |context| async {
            reserved_target(context, &id)?;
            state
                .service
                .answer(id.clone(), question_id.clone(), payload)
                .await
                .map(|()| id.clone())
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
    let body = idempotent_body(&confirmation_id, &decision, "confirm_run")?;
    with_idempotency(IdempotentCall {
        state: &state,
        headers: &headers,
        scope: "confirm",
        target: &id,
        body: &body,
        digest_context: None,
        created: false,
        reserved_run_id: Some(id.clone()),
        execute: |context| async {
            reserved_target(context, &id)?;
            state
                .service
                .confirm(id.clone(), confirmation_id.clone(), decision)
                .await
                .map(|()| id.clone())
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
        execute: |context| async {
            let operation_id = reserved_target(context, &id)?;
            match operation_id {
                Some(operation_id) => {
                    state
                        .service
                        .cancel_with_operation_id(id.clone(), operation_id)
                        .await
                }
                None => state.service.cancel(id.clone()).await,
            }
            .map(|()| id.clone())
        },
    })
    .await
}
fn route_not_found(method: &Method, path: &str) -> ApiHttpError {
    ApiHttpError::new(
        StatusCode::NOT_FOUND,
        "Resource not found",
        "not_found",
        format!("route `{method} {path}` was not found"),
        path,
        Vec::new(),
    )
}
pub(crate) async fn cancel_run_from_path(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(path_id): Path<String>,
) -> Result<Response, ApiHttpError> {
    let Some(id) = path_id.strip_suffix(":cancel").filter(|id| !id.is_empty()) else {
        return Err(route_not_found(
            &Method::POST,
            &format!("/api/runs/{path_id}"),
        ));
    };
    cancel_run(State(state), headers, Path(id.to_string())).await
}
pub(crate) async fn dispatch_fallback(
    method: Method,
    original_uri: OriginalUri,
) -> Result<Response, ApiHttpError> {
    Err(route_not_found(&method, original_uri.path()))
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
    reserved_conditional_response(headers, body, reservation, "application/json")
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

/// Leading optional whitespace (`OWS`, RFC 7230) of a list member.
fn trim_ows_start(mut bytes: &[u8]) -> &[u8] {
    while let [b' ' | b'\t', rest @ ..] = bytes {
        bytes = rest;
    }
    bytes
}

/// `etagc` (RFC 7232): `!`, visible ASCII except `"`, or obs-text.
fn is_etagc(byte: u8) -> bool {
    byte == 0x21 || (0x23..=0x7e).contains(&byte) || byte >= 0x80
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
    let mut combined = Vec::new();
    let mut present = false;
    for value in headers.get_all(header::IF_NONE_MATCH).iter() {
        if present {
            combined.push(b',');
        }
        present = true;
        combined.extend_from_slice(value.as_bytes());
    }
    if !present {
        return Ok(IfNoneMatch::Absent);
    }
    // A lone `*` matches any existing representation; inside a list it is not
    // an entity-tag, so the list parse below rejects it.
    let star = trim_ows_start(&combined);
    if star.first() == Some(&b'*') && trim_ows_start(&star[1..]).is_empty() {
        return Ok(IfNoneMatch::Star);
    }
    let mut rest: &[u8] = &combined;
    let mut tags = Vec::new();
    let mut needs_comma = false;
    loop {
        rest = trim_ows_start(rest);
        if rest.is_empty() {
            break;
        }
        if let Some(after) = rest.strip_prefix(b",".as_slice()) {
            rest = after;
            needs_comma = false;
            continue;
        }
        if needs_comma {
            return Err(invalid());
        }
        let tagged = rest.strip_prefix(b"W/".as_slice()).unwrap_or(rest);
        let Some(quoted) = tagged.strip_prefix(b"\"".as_slice()) else {
            return Err(invalid());
        };
        let Some(end) = quoted.iter().position(|&byte| byte == b'"') else {
            return Err(invalid());
        };
        if quoted[..end].iter().any(|&byte| !is_etagc(byte)) {
            return Err(invalid());
        }
        tags.push(quoted[..end].to_vec());
        rest = &quoted[end + 1..];
        needs_comma = true;
    }
    if tags.is_empty() {
        return Err(invalid());
    }
    Ok(IfNoneMatch::Tags(tags))
}
/// Weak comparison of a current opaque tag against a parsed precondition:
/// `*` matches any existing representation, otherwise any listed tag equal
/// to the current one matches (E16).
pub(super) fn if_none_match_matches(precondition: &IfNoneMatch, current: &str) -> bool {
    match precondition {
        IfNoneMatch::Absent => false,
        IfNoneMatch::Star => true,
        IfNoneMatch::Tags(tags) => tags.iter().any(|tag| tag.as_slice() == current.as_bytes()),
    }
}
/// Current opaque tag from a weak ETag value (`W/"..."` or `"..."`).
pub(super) fn current_opaque_tag(etag: &str) -> String {
    etag.trim()
        .trim_start_matches("W/")
        .trim_matches('"')
        .to_string()
}
/// One validator response head for conditional and mutation responses alike:
/// the ETag, the never-cache policy and, for responses carrying a
/// representation, its content type (E16).
fn etag_response(
    status: StatusCode,
    content_type: Option<&'static str>,
    etag: &str,
) -> axum::http::response::Builder {
    let builder = Response::builder()
        .status(status)
        .header(header::ETAG, etag)
        .header(header::CACHE_CONTROL, "no-store");
    match content_type {
        Some(content_type) => builder.header(header::CONTENT_TYPE, content_type),
        None => builder,
    }
}

/// One 304 shape for every conditional endpoint: the current validator and an
/// empty body, never cached.
pub(super) fn not_modified_response(
    etag: String,
    operation: &'static str,
) -> Result<Response, ApiHttpError> {
    etag_response(StatusCode::NOT_MODIFIED, None, &etag)
        .body(Body::empty())
        .map_err(|e| ApiHttpError::internal(operation, e))
}

/// Core conditional responder (E16): one owner for the exact-body validator,
/// the `If-None-Match` decision and the 200/304 shapes, so the hash runs
/// exactly once per response. A reservation stays held in the 200 body and is
/// released unused when the response is a 304 or the builder fails.
fn conditional_response_with_etag(
    headers: &HeaderMap,
    body: Vec<u8>,
    reservation: Option<super::artifact_response::Reservation>,
    content_type: &'static str,
) -> Result<Response, ApiHttpError> {
    let served = body_etag(&body);
    let precondition = parse_if_none_match(headers)?;
    if if_none_match_matches(&precondition, &current_opaque_tag(&served)) {
        return not_modified_response(served, "conditional_response_with_etag");
    }
    etag_response(StatusCode::OK, Some(content_type), &served)
        .body(match reservation {
            Some(reservation) => reservation.into_body(body),
            None => Body::from(body),
        })
        .map_err(|e| ApiHttpError::internal("conditional_response_with_etag", e))
}

/// Single conditional-bytes entry point (E16): callers pass the exact bytes to
/// serve plus the content type; the validator is the exact-body digest, so no
/// caller-supplied ETag can diverge from the body. Supports `If-None-Match`
/// lists and weak comparison per RFC 7232: any listed validator matching the
/// current ETag (weakly) yields 304. Syntactically invalid validators fail
/// closed with 400 instead of falling through to 200: a malformed precondition
/// must surface, never silently cache-bypass (E16).
pub(crate) fn conditional_response(
    headers: &HeaderMap,
    body: Vec<u8>,
    content_type: &'static str,
) -> Result<Response, ApiHttpError> {
    conditional_response_with_etag(headers, body, None, content_type)
}

/// Budget-guarded conditional JSON body (generator detail): the caller has
/// already counted and reserved the exact serialized size from the aggregate
/// response budget. The reservation moves into the 200 body and stays held
/// while the body is unpolled; a 304 or a builder error releases it. The
/// validator is the exact-body digest, so no caller-supplied ETag can diverge
/// from the served bytes.
pub(crate) fn reserved_conditional_response(
    headers: &HeaderMap,
    body: Vec<u8>,
    reservation: super::artifact_response::Reservation,
    content_type: &'static str,
) -> Result<Response, ApiHttpError> {
    conditional_response_with_etag(headers, body, Some(reservation), content_type)
}

/// Exact-body validator response shared by conditional reads and mutation
/// responses: one builder so status-only callers cannot diverge the validator,
/// content type, or cache headers (E16). `location` carries an optional
/// `Location` header for creations.
pub(crate) fn json_response_with_etag(
    status: StatusCode,
    body: Vec<u8>,
    reservation: Option<super::artifact_response::Reservation>,
    location: Option<String>,
) -> Result<Response, ApiHttpError> {
    let etag = body_etag(&body);
    let mut builder = etag_response(status, Some("application/json"), &etag);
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
            let body = json_body(&position, "run_queue_position")?;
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
            let body = json_body(&metrics, "read_cost_metrics")?;
            conditional_response(&headers, body, "application/json")
        })
        .await
}
#[cfg(test)]
mod tests;
