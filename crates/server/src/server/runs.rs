use anyhow::Result;
use api::{ForkRun, RunListQuery, StartRun};
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use std::sync::Arc;

use super::config::AppState;
use super::error::ApiHttpError;
use super::idempotency::{
    IdempotentCall, StartIdempotencyLookup, lookup_start_idempotency, with_idempotency,
};
use super::run_detail::{json_response_with_etag, reserved_conditional_response};

pub(crate) async fn list_runs(
    State(state): State<Arc<AppState>>,
    Query(query): Query<RunListQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    let limit = query.limit.unwrap_or(api::RUN_LIST_LIMIT_DEFAULT);
    if !(api::RUN_LIST_LIMIT_MIN..=api::RUN_LIST_LIMIT_MAX).contains(&limit) {
        return Err(ApiHttpError::bad_request_field(
            "limit",
            format!(
                "limit must be between {} and {}",
                api::RUN_LIST_LIMIT_MIN,
                api::RUN_LIST_LIMIT_MAX
            ),
        ));
    }
    let since = query
        .since
        .as_deref()
        .map(chrono::DateTime::parse_from_rfc3339)
        .transpose()
        .map_err(|error| {
            ApiHttpError::bad_request_field("since", format!("since must be RFC 3339: {error}"))
        })?;
    // Cursor is `started_at|run_id`; bare run_id cursors are rejected
    // instead of silently misordered. Descending serves newest-first views
    // (B12); ordering is `(started_at, run_id)` because run_id alone embeds
    // the generator prefix and never sorts globally by time (C01).
    let cursor = query
        .cursor
        .as_deref()
        .map(|cursor| {
            cursor
                .split_once('|')
                .map(|(started_at, run_id)| (started_at.to_string(), run_id.to_string()))
                .ok_or_else(|| {
                    ApiHttpError::bad_request_field(
                        "cursor",
                        "cursor must have form `started_at|run_id`",
                    )
                })
        })
        .transpose()?;
    let response = state
        .service
        .list_run_page(service::RunPage {
            limit,
            since,
            cursor,
            state: query.state,
            generator_id: query.generator_id,
            descending: matches!(query.order, Some(api::RunListOrder::Desc)),
        })
        .await
        .map_err(|e| ApiHttpError::from_api("list_runs", e))?;
    // Count and reserve the exact JSON bytes before buffering this page; the
    // same aggregate budget covers concurrent list bodies. The reserved
    // conditional responder preserves the exact-body ETag/304 contract (E16).
    let (body, reservation) = super::artifact_response::serialize_json(
        &response,
        state.artifact_response_budget.limit(),
        &state.artifact_response_budget,
    )?;
    reserved_conditional_response(&headers, body, reservation, "application/json")
}

pub(crate) async fn start_run(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<StartRun>,
) -> Result<Response, ApiHttpError> {
    let package_sha256 = reviewed_package_sha256(&headers)?;
    let body = serde_json::to_vec(&req).map_err(|e| ApiHttpError::internal("start_run", e))?;
    let generator_id = req.generator_id.clone();
    let service = state.service.clone();
    let service_package_sha256 = package_sha256.clone();
    let mut call = IdempotentCall {
        state: &state,
        headers: &headers,
        scope: "start_run",
        target: "",
        body: &body,
        digest_context: Some(package_sha256.as_bytes()),
        created: true,
        reserved_run_id: None,
        // The reservation rides in the pending claim and the commit proves
        // `request run_id == reserved run_id` (E02). A missing reservation
        // fails closed instead of minting an unclaimed run.
        execute: move |context| async move {
            let reserved = context.reserved_run_id;
            let Some(reserved) = reserved else {
                return Err(api::ApiError::Internal {
                    detail: "idempotency reservation is missing; commit refused".into(),
                });
            };
            service
                .start_run_with_package_identity(req, Some(reserved), &service_package_sha256)
                .await
        },
    };
    // Exact Ready replays and live Pending retries are not new admissions:
    // return or wait for the original operation without consulting mutable
    // package content. Only absent/expired claims require package preflight.
    match lookup_start_idempotency(&call).await? {
        StartIdempotencyLookup::Ready(response) => return Ok(response),
        StartIdempotencyLookup::Pending => {}
        StartIdempotencyLookup::Absent => {
            let preflight = state.service.describe(&generator_id).await;
            let needs_recheck = match &preflight {
                Ok(detail) => !detail.package_sha256.eq_ignore_ascii_case(&package_sha256),
                Err(_) => true,
            };
            if needs_recheck {
                // A matching claim may have appeared while package detail was
                // being read. Let that exact retry join/replay; otherwise
                // preserve the original missing-package error or mismatch.
                match lookup_start_idempotency(&call).await? {
                    StartIdempotencyLookup::Ready(response) => return Ok(response),
                    StartIdempotencyLookup::Pending => {}
                    StartIdempotencyLookup::Absent => {
                        return match preflight {
                            Ok(_) => Err(ApiHttpError::from_api("start_run", api::ApiError::Conflict {
                                detail: "generator package identity does not match the reviewed identity".into(),
                            })),
                            Err(error) => Err(ApiHttpError::from_api("start_run", error)),
                        };
                    }
                }
            }
        }
    }
    // Reserve before the claim so a crash between creation and Ready commit
    // retries into the same run. Pending claims still use the normal waiter.
    call.reserved_run_id = Some(
        state
            .service
            .reserve_start_run_id(&generator_id)
            .map_err(|e| ApiHttpError::from_api("start_run", e))?,
    );
    with_idempotency(call).await
}

/// HTTP continuation of a terminally failed run. The source is never named
/// in a refusal: every category maps to its fixed redacted reason text.
pub(crate) async fn continue_run(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(source_id): Path<String>,
) -> Result<Response, ApiHttpError> {
    let reserved = state
        .service
        .reserve_fork_run_id(&source_id)
        .await
        .map_err(|e| ApiHttpError::from_api("continue_run", e))?;
    let service = state.service.clone();
    let source_id_query = source_id.clone();
    with_idempotency(IdempotentCall {
        state: &state,
        headers: &headers,
        scope: "continue_run",
        target: &source_id,
        body: &[],
        digest_context: None,
        created: true,
        reserved_run_id: Some(reserved),
        execute: |context| async move {
            let reserved_id = context.reserved_run_id;
            if reserved_id.is_none() {
                return Err(api::ApiError::Internal {
                    detail: "idempotency reservation is missing; commit refused".into(),
                });
            }
            service
                .continue_run_with_id(&source_id_query, reserved_id)
                .await
                .map_err(|refusal| api::ApiError::Conflict {
                    detail: refusal.reason().to_owned(),
                })
        },
    })
    .await
}

const PACKAGE_SHA256_HEADER: &str = "x-qcg-package-sha256";

fn reviewed_package_sha256(headers: &HeaderMap) -> Result<String, ApiHttpError> {
    let invalid = || {
        ApiHttpError::bad_request(
            "X-QCG-Package-SHA256 is required exactly once and must be a 64-character SHA-256 hex digest",
        )
    };
    let mut values = headers.get_all(PACKAGE_SHA256_HEADER).iter();
    let value = values.next().ok_or_else(invalid)?;
    if values.next().is_some() {
        return Err(invalid());
    }
    let value = value.to_str().map_err(|_| invalid())?;
    if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(ApiHttpError::bad_request(
            "X-QCG-Package-SHA256 is required exactly once and must be a 64-character SHA-256 hex digest",
        ));
    }
    Ok(value.to_ascii_lowercase())
}

pub(crate) fn respond_with_snapshot(
    body: Vec<u8>,
    reservation: Option<super::artifact_response::Reservation>,
    run_id: String,
    created: bool,
) -> Result<Response, ApiHttpError> {
    json_response_with_etag(
        if created {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        body,
        reservation,
        created.then(|| format!("/api/runs/{run_id}")),
    )
}
pub(crate) async fn fork_run(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(source_id): Path<String>,
    Json(request): Json<ForkRun>,
) -> Result<Response, ApiHttpError> {
    let body = serde_json::to_vec(&request).map_err(|e| ApiHttpError::internal("fork_run", e))?;
    let reserved = state
        .service
        .reserve_fork_run_id(&source_id)
        .await
        .map_err(|e| ApiHttpError::from_api("fork_run", e))?;
    let service = state.service.clone();
    let source_id_query = source_id.clone();
    with_idempotency(IdempotentCall {
        state: &state,
        headers: &headers,
        scope: "fork_run",
        target: &source_id,
        body: &body,
        digest_context: None,
        created: true,
        reserved_run_id: Some(reserved),
        // Reservation check mirrors `start_run` (E02): a missing
        // reservation fails closed instead of forking unclaimed.
        execute: |context| async move {
            let reserved = context.reserved_run_id;
            let Some(reserved) = reserved else {
                return Err(api::ApiError::Internal {
                    detail: "idempotency reservation is missing; commit refused".into(),
                });
            };
            service
                .fork_run_with_id(&source_id_query, request, Some(reserved))
                .await
        },
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use axum::http::{HeaderMap, StatusCode, header};
    use tokio_util::sync::CancellationToken;

    struct TempGuard(camino::Utf8PathBuf);

    impl Drop for TempGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn temp_root() -> (camino::Utf8PathBuf, TempGuard) {
        let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory should be UTF-8")
            .join(format!("run-list-response-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(root.join("generators")).unwrap();
        std::fs::create_dir_all(root.join("runs")).unwrap();
        (root.clone(), TempGuard(root))
    }

    fn test_state(root: &camino::Utf8Path) -> Arc<AppState> {
        let runs = root.join("runs");
        let service = crate::test_service(root.join("generators"), runs.clone(), None)
            .expect("service should initialize");
        Arc::new(crate::test_state(
            service,
            runs,
            None,
            CancellationToken::new(),
        ))
    }

    async fn list(state: &Arc<AppState>, headers: HeaderMap) -> Result<Response, ApiHttpError> {
        list_runs(
            State(state.clone()),
            Query(api::RunListQuery::default()),
            headers,
        )
        .await
    }

    #[tokio::test]
    async fn run_list_response_preserves_etag_and_releases_budget_on_304() {
        let (root, _temp) = temp_root();
        let mut state = test_state(&root);
        let response = list(&state, HeaderMap::new()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let etag = response.headers()[header::ETAG].clone();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            etag.as_bytes(),
            super::super::run_detail::body_etag(&body).as_bytes()
        );
        let page: api::RunListResponse =
            serde_json::from_slice(&body).expect("run list body should be valid JSON");
        assert!(page.items.is_empty());
        assert_eq!(page.next_cursor, None);
        let body_len = body.len() as u64;
        drop(body);

        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(body_len)).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::IF_NONE_MATCH, etag.clone());
        let response = list(&state, headers).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(response.headers()[header::ETAG], etag);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert!(
            to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
                .is_empty()
        );
        drop(
            state
                .artifact_response_budget
                .reserve(body_len)
                .expect("304 must release its temporary response reservation"),
        );
    }

    #[tokio::test]
    async fn run_list_response_rejects_oversize_and_shares_budget_until_drop() {
        let (root, _temp) = temp_root();
        let mut state = test_state(&root);
        let response = list(&state, HeaderMap::new()).await.unwrap();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body_len = body.len() as u64;
        drop(body);

        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(body_len - 1))
                .unwrap();
        assert_eq!(
            list(&state, HeaderMap::new())
                .await
                .unwrap_err()
                .problem
                .status,
            StatusCode::PAYLOAD_TOO_LARGE.as_u16()
        );

        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(body_len)).unwrap();
        let occupied = state.artifact_response_budget.reserve(body_len).unwrap();
        assert_eq!(
            list(&state, HeaderMap::new())
                .await
                .unwrap_err()
                .problem
                .status,
            StatusCode::SERVICE_UNAVAILABLE.as_u16()
        );
        drop(occupied);

        let response = list(&state, HeaderMap::new()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            list(&state, HeaderMap::new())
                .await
                .unwrap_err()
                .problem
                .status,
            StatusCode::SERVICE_UNAVAILABLE.as_u16(),
            "a response body must retain its reservation until it is dropped"
        );
        drop(response);
        drop(
            state
                .artifact_response_budget
                .reserve(body_len)
                .expect("dropping the response must release the full reservation"),
        );
    }
}
