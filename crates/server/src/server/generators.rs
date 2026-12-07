use anyhow::Result;

use axum::Json;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use serde_json::{Value, json};
use std::sync::Arc;

use super::config::AppState;
use super::error::ApiHttpError;
use super::run_detail::content_type_for_name;

#[derive(Debug, serde::Deserialize)]
pub(crate) struct CatalogQuery {
    #[serde(default)]
    refresh: bool,
}

pub(crate) async fn healthz(State(state): State<Arc<AppState>>) -> Json<Value> {
    // Effective request body limit: the explicit flag when set, otherwise
    // the documented default. Never null/unlimited.
    Json(json!({
        "ok": true,
        "shared_store_recovery": state.service.shared_recovery_status(),
        "max_request_bytes": super::config::effective_max_request_bytes(state.max_request_bytes),
    }))
}

pub(crate) async fn openapi() -> Json<Value> {
    Json(api::openapi_document(env!("CARGO_PKG_VERSION")))
}

pub(crate) async fn list_generators(
    State(state): State<Arc<AppState>>,
) -> Result<Response, ApiHttpError> {
    let summaries = state
        .service
        .list_generators()
        .await
        .map_err(ApiHttpError::from_api)?;
    // Output-bound: count the list JSON without retaining it, then reserve
    // the exact size from the aggregate response budget. Responses within
    // the configured `max_artifact_response_bytes` budget keep the normal
    // 200 JSON body; oversize responses fail 413 before a large body is
    // retained.
    let (body, reservation) = super::artifact_response::serialize_json(
        &summaries,
        state.artifact_response_budget.limit(),
        &state.artifact_response_budget,
    )?;
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(reservation.into_body(body))
        .map_err(ApiHttpError::internal)
}

pub(crate) async fn llm_catalog(
    State(state): State<Arc<AppState>>,
    Query(query): Query<CatalogQuery>,
) -> Result<Response, ApiHttpError> {
    let catalog = state
        .service
        .llm_catalog(query.refresh)
        .await
        .map_err(ApiHttpError::from_api)?;
    // Output-bound: count the catalog JSON without retaining it, then reserve
    // the exact size from the aggregate response budget. Responses within the
    // configured `max_artifact_response_bytes` budget keep the normal 200
    // JSON body; oversize responses fail 413 before a large body is retained.
    let (body, reservation) = super::artifact_response::serialize_json(
        &catalog,
        state.artifact_response_budget.limit(),
        &state.artifact_response_budget,
    )?;
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(reservation.into_body(body))
        .map_err(ApiHttpError::internal)
}

pub(crate) async fn describe_generator(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    let detail = state
        .service
        .describe(&id)
        .await
        .map_err(ApiHttpError::from_api)?;
    // Single conditional entry point (E16): serialize once and let the
    // shared responder hash exactly once.
    let body = serde_json::to_vec(&detail).map_err(ApiHttpError::internal)?;
    super::run_detail::conditional_response(&headers, body, "application/json")
}

pub(crate) async fn read_generator_asset(
    State(state): State<Arc<AppState>>,
    Path((id, path)): Path<(String, String)>,
) -> Result<Response, ApiHttpError> {
    let bytes = state
        .service
        .read_generator_asset_with_limit(id, path.clone(), state.asset_limit)
        .await
        .map_err(ApiHttpError::from_api)?;
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type_for_name(&path))
        .header(header::CONTENT_DISPOSITION, "inline")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(bytes))
        .map_err(ApiHttpError::internal)
}

#[cfg(test)]
mod catalog_response_tests {
    use super::*;
    use axum::extract::{Query, State};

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
    async fn catalog_within_budget_serves_json_body() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("llm-catalog-ok");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let expected = service
            .llm_catalog(false)
            .await
            .expect("catalog should load");
        let expected_body = serde_json::to_vec(&expected).expect("catalog should serialize");
        let state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        let response = llm_catalog(State(state.clone()), Query(CatalogQuery { refresh: false }))
            .await
            .expect("within-budget catalog should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/json",
            "catalog must keep its JSON content type"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("catalog body should be readable");
        assert_eq!(&body[..], &expected_body[..]);
        let parsed: api::LlmCatalogResponse =
            serde_json::from_slice(&body).expect("catalog body must be valid JSON");
        assert_eq!(parsed.providers.len(), expected.providers.len());
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn catalog_over_budget_fails_413_without_retaining_body() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("llm-catalog-413");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let catalog = service
            .llm_catalog(false)
            .await
            .expect("catalog should load");
        let full_len = serde_json::to_vec(&catalog)
            .expect("catalog should serialize")
            .len() as u64;
        assert!(
            full_len > 1,
            "catalog fixture must serialize to more than one byte, got {full_len}"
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
        let error = llm_catalog(State(state.clone()), Query(CatalogQuery { refresh: false }))
            .await
            .expect_err("over-budget catalog must fail");
        assert_eq!(
            error.problem.status, 413,
            "oversize catalog must be 413, got {error:?}"
        );
        assert_eq!(error.problem.code, "payload_too_large");
        // The failed admission must not retain the large body: a 1-byte probe
        // still admits (proving `used` is back at zero), while the full
        // catalog still fails as a single response over the limit.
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
}

#[cfg(test)]
mod generators_list_response_tests {
    use super::*;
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
    async fn generators_list_within_budget_serves_json_body() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generators-list-ok");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let expected = service
            .list_generators()
            .await
            .expect("generators should list");
        let expected_body = serde_json::to_vec(&expected).expect("list should serialize");
        let state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        let response = list_generators(State(state.clone()))
            .await
            .expect("within-budget list should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/json",
            "generators list must keep its JSON content type"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("list body should be readable");
        assert_eq!(&body[..], &expected_body[..]);
        let parsed: Vec<api::GeneratorSummary> =
            serde_json::from_slice(&body).expect("list body must be valid JSON");
        assert_eq!(parsed.len(), expected.len());
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn generators_list_over_budget_fails_413_without_retaining_body() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generators-list-413");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let listed = service
            .list_generators()
            .await
            .expect("generators should list");
        let full_len = serde_json::to_vec(&listed)
            .expect("list should serialize")
            .len() as u64;
        assert!(
            full_len > 1,
            "generators fixture must serialize to more than one byte, got {full_len}"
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
        let error = list_generators(State(state.clone()))
            .await
            .expect_err("over-budget list must fail");
        assert_eq!(
            error.problem.status, 413,
            "oversize list must be 413, got {error:?}"
        );
        assert_eq!(error.problem.code, "payload_too_large");
        // The failed admission must not retain the large body: a 1-byte probe
        // still admits (proving `used` is back at zero), while the full
        // list still fails as a single response over the limit.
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
}
