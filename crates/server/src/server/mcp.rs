use anyhow::Result;
use axum::body::Body;
use axum::extract::{OriginalUri, Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use std::sync::Arc;

use super::config::AppState;
use super::error::ApiHttpError;
use super::middleware::require_mcp_oauth_origin;

fn mcp_json_response(
    value: &impl serde::Serialize,
    budget: &Arc<super::artifact_response::ArtifactResponseBudget>,
) -> Result<Response, ApiHttpError> {
    let (body, reservation) =
        super::artifact_response::serialize_json(value, budget.limit(), budget)?;
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(reservation.into_body(body))
        .map_err(ApiHttpError::internal)
}

pub(crate) async fn list_mcp_servers(
    State(state): State<Arc<AppState>>,
) -> Result<Response, ApiHttpError> {
    let servers = state
        .service
        .list_mcp_servers()
        .await
        .map_err(ApiHttpError::internal)?;
    mcp_json_response(&servers, &state.artifact_response_budget)
}

pub(crate) async fn start_mcp_authorization(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    require_mcp_oauth_origin(&state, &headers)?;
    let callback_url = state
        .oauth_callback_url
        .as_deref()
        .ok_or_else(|| ApiHttpError::forbidden("MCP OAuth is not available on this listener"))?;
    let authorization = state
        .service
        .start_mcp_authorization(&id, callback_url)
        .await
        .map_err(|error| ApiHttpError::bad_request(error.to_string()))?;
    mcp_json_response(&authorization, &state.artifact_response_budget)
}

pub(crate) async fn clear_mcp_authorization(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiHttpError> {
    require_mcp_oauth_origin(&state, &headers)?;
    state
        .service
        .clear_mcp_authorization(&id)
        .await
        .map_err(|error| ApiHttpError::bad_request(error.to_string()))?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn cancel_pending_mcp_authorization(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiHttpError> {
    require_mcp_oauth_origin(&state, &headers)?;
    state
        .service
        .cancel_pending_mcp_authorization(&id)
        .await
        .map_err(|error| ApiHttpError::bad_request(error.to_string()))?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn complete_mcp_authorization(
    State(state): State<Arc<AppState>>,
    OriginalUri(uri): OriginalUri,
) -> Result<Response, ApiHttpError> {
    let origin = state
        .oauth_origin
        .as_deref()
        .ok_or_else(|| ApiHttpError::forbidden("MCP OAuth is not available on this listener"))?;
    let path_and_query = uri
        .path_and_query()
        .map(|value| value.as_str())
        .unwrap_or(uri.path());
    let callback_url = format!("{origin}{path_and_query}");
    let server_id = state
        .service
        .complete_mcp_authorization(&callback_url)
        .await
        .map_err(|error| ApiHttpError::bad_request(error.to_string()))?;
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(format!(
            "<!doctype html><meta charset=\"utf-8\"><title>MCP connected</title><p>MCP server <code>{server_id}</code> is connected. You can close this window.</p>"
        )))
        .map_err(ApiHttpError::internal)
}

#[cfg(test)]
mod mcp_response_tests {
    use super::*;
    use api::McpAuthorizationStart;
    use axum::extract::State;

    fn test_workspace_root() -> camino::Utf8PathBuf {
        camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|path| path.parent())
            .expect("workspace root should exist")
            .to_path_buf()
    }

    fn temp_runs_dir(prefix: &str) -> camino::Utf8PathBuf {
        camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("{prefix}-{}", uuid::Uuid::now_v7()))
    }

    #[tokio::test]
    async fn mcp_authorization_start_response_is_json_and_reserves_shared_budget() {
        let value = McpAuthorizationStart {
            authorization_url: "https://auth.example.com/authorize?state=opaque".into(),
        };
        let expected = serde_json::to_vec(&value).expect("authorization response should serialize");
        let budget = super::super::artifact_response::ArtifactResponseBudget::new(Some(
            expected.len() as u64,
        ))
        .unwrap();
        let response = mcp_json_response(&value, &budget)
            .expect("authorization response within budget should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        assert!(!response.headers().contains_key(header::ETAG));
        assert!(!response.headers().contains_key(header::CACHE_CONTROL));
        let exhausted = mcp_json_response(&value, &budget)
            .expect_err("second body must wait for the shared response reservation");
        assert_eq!(
            exhausted.problem.status,
            StatusCode::SERVICE_UNAVAILABLE.as_u16()
        );
        let body = axum::body::to_bytes(response.into_body(), expected.len())
            .await
            .expect("authorization response body should be readable");
        assert_eq!(&body[..], &expected[..]);
        drop(body);
        let response = mcp_json_response(&value, &budget)
            .expect("dropping the response body must release its reservation");
        drop(response);

        let too_small = super::super::artifact_response::ArtifactResponseBudget::new(Some(
            expected.len() as u64 - 1,
        ))
        .unwrap();
        let oversize = mcp_json_response(&value, &too_small)
            .expect_err("response over its configured limit must fail");
        assert_eq!(
            oversize.problem.status,
            StatusCode::PAYLOAD_TOO_LARGE.as_u16()
        );
    }

    #[tokio::test]
    async fn mcp_servers_within_budget_serves_json_body() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("mcp-servers-ok");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let expected = service
            .list_mcp_servers()
            .await
            .expect("mcp servers should list");
        let expected_body = serde_json::to_vec(&expected).expect("servers should serialize");
        let state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        let response = list_mcp_servers(State(state.clone()))
            .await
            .expect("within-budget servers list should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/json",
            "mcp servers must keep its JSON content type"
        );
        assert!(
            !response.headers().contains_key(header::ETAG),
            "mcp servers keeps a plain 200 body without conditional ETag handling"
        );
        assert!(
            !response.headers().contains_key(header::CACHE_CONTROL),
            "mcp servers keeps its existing cache-control behavior"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("servers body should be readable");
        assert_eq!(&body[..], &expected_body[..]);
        let parsed: api::McpServerList =
            serde_json::from_slice(&body).expect("servers body must be valid JSON");
        assert_eq!(parsed.items.len(), expected.items.len());
        for (got, want) in parsed.items.iter().zip(expected.items.iter()) {
            assert_eq!(got.id, want.id);
            assert_eq!(got.transport, want.transport);
            assert_eq!(got.auth, want.auth);
            assert_eq!(got.authorized, want.authorized);
        }
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn mcp_servers_over_budget_fails_413_without_retaining_body() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("mcp-servers-413");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let listed = service
            .list_mcp_servers()
            .await
            .expect("mcp servers should list");
        let full_len = serde_json::to_vec(&listed)
            .expect("servers should serialize")
            .len() as u64;
        assert!(
            full_len > 1,
            "mcp servers fixture must serialize to more than one byte, got {full_len}"
        );
        let mut state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(full_len - 1))
                .unwrap();
        let error = list_mcp_servers(State(state.clone()))
            .await
            .expect_err("over-budget servers list must fail");
        assert_eq!(
            error.problem.status, 413,
            "oversize servers list must be 413, got {error:?}"
        );
        assert_eq!(error.problem.code, "payload_too_large");
        // The failed admission must not retain the large body: a 1-byte probe
        // still admits (proving `used` is back at zero), while the full
        // servers list still fails as a single response over the limit.
        let probe = state
            .artifact_response_budget
            .reserve(1)
            .expect("413 path must not retain body bytes");
        assert_eq!(
            state
                .artifact_response_budget
                .reserve(full_len)
                .unwrap_err()
                .problem
                .status,
            413
        );
        drop(probe);
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn mcp_servers_reservation_blocks_concurrent_response_until_drop() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("mcp-servers-held");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let expected = service
            .list_mcp_servers()
            .await
            .expect("mcp servers should list");
        let expected_body = serde_json::to_vec(&expected).expect("servers should serialize");
        let bytes = expected_body.len() as u64;
        assert!(bytes > 0, "mcp servers must serialize to a nonempty body");
        // Exact-fit budget so a held reservation is observable.
        let mut state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(bytes)).unwrap();
        let response = list_mcp_servers(State(state.clone()))
            .await
            .expect("exact-fit servers list should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        // The actual 200 body owns its reservation, so a second response
        // cannot fit while the first response is still held.
        let error = list_mcp_servers(State(state.clone()))
            .await
            .expect_err("aggregate exhaustion must fail while the body is held");
        assert_eq!(
            error.problem.status, 503,
            "aggregate exhaustion must be 503, got {error:?}"
        );
        drop(response);
        // Dropping the unpolled body releases the reservation and admits again.
        let recovered = list_mcp_servers(State(state.clone()))
            .await
            .expect("list should recover after its held body is dropped");
        assert_eq!(recovered.status(), StatusCode::OK);
        let body = axum::body::to_bytes(recovered.into_body(), usize::MAX)
            .await
            .expect("recovered servers body should be readable");
        assert_eq!(&body[..], &expected_body[..]);
        drop(body);
        drop(state.artifact_response_budget.reserve(bytes).unwrap());
        let _ = std::fs::remove_dir_all(&runs);
    }
}
