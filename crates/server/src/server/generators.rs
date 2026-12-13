use anyhow::Result;

use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use serde_json::{Value, json};
use std::sync::{Arc, OnceLock};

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

static OPENAPI_RESPONSE_BYTES: OnceLock<Bytes> = OnceLock::new();

fn openapi_response_bytes() -> Bytes {
    OPENAPI_RESPONSE_BYTES
        .get_or_init(|| {
            serde_json::to_vec(&api::openapi_document(env!("CARGO_PKG_VERSION")))
                .expect("OpenAPI document must serialize")
                .into()
        })
        .clone()
}

pub(crate) async fn openapi() -> Result<Response, ApiHttpError> {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(openapi_response_bytes()))
        .map_err(|e| ApiHttpError::internal("openapi", e))
}

pub(crate) async fn list_generators(
    State(state): State<Arc<AppState>>,
) -> Result<Response, ApiHttpError> {
    let summaries = state
        .service
        .list_generators()
        .await
        .map_err(|e| ApiHttpError::from_api("list_generators", e))?;
    // Output-bound: count the list JSON without retaining it, then reserve
    // the exact size from the aggregate response budget. Responses within
    // the configured `max_artifact_response_bytes` budget keep the normal
    // plain 200 JSON body without conditional ETag handling (unlike the
    // generator detail route); oversize responses fail 413 before a large
    // body is retained.
    let (body, reservation) = super::artifact_response::serialize_json(
        &summaries,
        state.artifact_response_budget.limit(),
        &state.artifact_response_budget,
    )?;
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(reservation.into_body(body))
        .map_err(|e| ApiHttpError::internal("list_generators", e))
}

pub(crate) async fn llm_catalog(
    State(state): State<Arc<AppState>>,
    Query(query): Query<CatalogQuery>,
) -> Result<Response, ApiHttpError> {
    let catalog = state
        .service
        .llm_catalog(query.refresh)
        .await
        .map_err(|e| ApiHttpError::from_api("llm_catalog", e))?;
    // Output-bound: count the catalog JSON without retaining it, then reserve
    // the exact size from the aggregate response budget. Responses within the
    // configured `max_artifact_response_bytes` budget keep the normal plain
    // 200 JSON body without conditional ETag handling (unlike the generator
    // detail route); oversize responses fail 413 before a large body is
    // retained.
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
        .map_err(|e| ApiHttpError::internal("llm_catalog", e))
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
        .map_err(|e| ApiHttpError::from_api("describe_generator", e))?;
    // Output-bound like the list/catalog JSON: count without retaining, then
    // reserve the exact size from the aggregate `max_artifact_response_bytes`
    // budget; oversize fails 413 before a large body is retained. Unlike the
    // plain 200 list/catalog bodies, the detail keeps its exact-body ETag and
    // `If-None-Match` 304 path via the shared budget-guarded conditional
    // responder, which hashes exactly once and holds the reservation in the
    // 200 body while releasing it on 304/errors.
    let (body, reservation) = super::artifact_response::serialize_json(
        &detail,
        state.artifact_response_budget.limit(),
        &state.artifact_response_budget,
    )?;
    super::run_detail::reserved_conditional_response(
        &headers,
        body,
        reservation,
        "application/json",
    )
}

pub(crate) async fn read_generator_asset(
    State(state): State<Arc<AppState>>,
    Path((id, path)): Path<(String, String)>,
) -> Result<Response, ApiHttpError> {
    // Exact-size admission before response-byte allocation: open the declared
    // asset, enforce the per-asset limit against the open handle's metadata
    // length, then reserve exactly that length from the shared aggregate
    // response budget before allocating or reading. The complete
    // stable-length file is read on the same handle; a short or long read
    // fails before headers. The reservation stays attached to the body until
    // drop, so concurrent retained bodies share the aggregate bound.
    let open = state
        .service
        .open_generator_asset_with_limit(&id, &path, state.asset_limit)
        .await
        .map_err(|e| ApiHttpError::from_api("read_generator_asset", e))?;
    let reservation = state.artifact_response_budget.reserve(open.size_bytes())?;
    let bytes = open
        .read_stable()
        .await
        .map_err(|e| ApiHttpError::from_api("read_generator_asset", e))?;
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type_for_name(&path))
        .header(header::CONTENT_DISPOSITION, "inline")
        .header(header::CACHE_CONTROL, "no-store")
        .body(reservation.into_body(bytes))
        .map_err(|e| ApiHttpError::internal("read_generator_asset", e))
}

#[cfg(test)]
mod openapi_response_tests {
    use super::*;

    #[tokio::test]
    async fn openapi_response_matches_the_document_and_keeps_json_content_type() {
        let expected = serde_json::to_vec(&api::openapi_document(env!("CARGO_PKG_VERSION")))
            .expect("OpenAPI document should serialize");
        let response = openapi().await.expect("OpenAPI response should be built");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("OpenAPI body should be readable");
        assert_eq!(&body[..], &expected[..]);

        let first = openapi_response_bytes();
        let second = openapi_response_bytes();
        assert_eq!(first, second, "cached response bytes must be immutable");
        assert_eq!(
            first.as_ptr(),
            second.as_ptr(),
            "cached response clones share one allocation"
        );
    }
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

    fn os_cause(error: std::io::Error) -> String {
        format!(
            "{:?} (os error {})",
            error.kind(),
            error.raw_os_error().unwrap()
        )
    }

    fn check_failure(
        runtime: &tokio::runtime::Runtime,
        request: impl Future<Output = Result<Response, ApiHttpError>>,
        code: &str,
        operation: &str,
        path: &str,
        cause: &str,
    ) {
        let (result, logs) = crate::server::error::capture_logs(|| runtime.block_on(request));
        let error = result.unwrap_err();
        assert_eq!(error.problem.status, 500);
        assert_eq!(error.problem.detail, "An internal error occurred.");
        assert_eq!(logs.matches("diagnostic_code").count(), 1, "{logs}");
        for field in [
            format!("diagnostic_code={code:?}"),
            format!("operation={operation:?}"),
            format!("generator_path={path:?}"),
            format!("cause={cause:?}"),
        ] {
            assert!(logs.contains(&field), "missing {field}: {logs}");
        }
        assert!(!logs.contains("PRIVATE"));
    }

    #[test]
    fn package_identity_io_diagnostic_omits_arbitrary_error_text() {
        if crate::tests::isolate_environment_test(
            "server::generators::generators_list_response_tests::package_identity_io_diagnostic_omits_arbitrary_error_text",
        ) {
            return;
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for (error, cause) in [
            (
                std::io::Error::new(std::io::ErrorKind::PermissionDenied, "PRIVATE"),
                "open_file: PermissionDenied".to_string(),
            ),
            (
                std::io::Error::from_raw_os_error(2),
                format!(
                    "open_file: {:?} (os error 2)",
                    std::io::Error::from_raw_os_error(2).kind()
                ),
            ),
        ] {
            let error = api::ApiError::Generator {
                path: "credential-PRIVATE/demo/data.txt".into(),
                failure: api::GeneratorFailure::Identity(Box::new(api::IdentityFailure::Io {
                    operation: "open_file",
                    error,
                })),
            };
            check_failure(
                &runtime,
                async { Err(ApiHttpError::from_api("describe_generator", error)) },
                "generator_package_identity_error",
                "describe_generator",
                "[REDACTED]/demo/data.txt",
                &cause,
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn generator_lookup_distinguishes_absence_from_io_and_package_failures() {
        if crate::tests::isolate_environment_test(
            "server::generators::generators_list_response_tests::generator_lookup_distinguishes_absence_from_io_and_package_failures",
        ) {
            return;
        }
        use std::{fs, os::unix::fs::symlink};
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _guard = runtime.enter();
        let root = temp_runs_dir("generator-lookup");
        let generators = root.join("credential-PRIVATE");
        let package = generators.join("assets-demo");
        let manifest = package.join("qcg.toml");
        fs::create_dir_all(&package).unwrap();
        fs::write(generators.join("README"), "PRIVATE").unwrap();
        let runs = root.join("runs");
        let service = crate::test_service(generators, runs.clone(), None).unwrap();
        let state = Arc::new(crate::test_state(service, runs, None, Default::default()));
        let list = || list_generators(State(state.clone()));
        let detail = |id: &str| {
            describe_generator(State(state.clone()), Path(id.to_owned()), HeaderMap::new())
        };
        let asset = || {
            read_generator_asset(
                State(state.clone()),
                Path(("assets-demo".into(), "ui/index.html".into())),
            )
        };
        assert_eq!(runtime.block_on(list()).unwrap().status(), 200);
        for id in ["README", "assets-demo"] {
            assert_eq!(
                runtime.block_on(detail(id)).unwrap_err().problem.status,
                404
            );
        }
        symlink("qcg.toml", &manifest).unwrap();
        let logged = camino::Utf8PathBuf::from(policy::sanitize_diagnostic_value(root.as_str()))
            .join("[REDACTED]/assets-demo");
        let lookup_error = os_cause(fs::metadata(&manifest).unwrap_err());
        check_failure(
            &runtime,
            list(),
            "generator_manifest_lookup_error",
            "list_generators",
            logged.join("qcg.toml").as_str(),
            &lookup_error,
        );
        check_failure(
            &runtime,
            detail("assets-demo"),
            "generator_manifest_lookup_error",
            "describe_generator",
            logged.join("qcg.toml").as_str(),
            &lookup_error,
        );
        fs::remove_file(&manifest).unwrap();
        fs::create_dir(package.join("ui")).unwrap();
        fs::write(package.join("index.html"), "PRIVATE").unwrap();
        fs::copy(
            test_workspace_root().join("fixtures/generators/assets-demo/qcg.toml"),
            &manifest,
        )
        .unwrap();
        assert_eq!(runtime.block_on(asset()).unwrap_err().problem.status, 404);
        symlink("index.html", package.join("ui/index.html")).unwrap();
        check_failure(
            &runtime,
            asset(),
            "generator_asset_resolve_error",
            "read_generator_asset",
            logged.join("ui/index.html").as_str(),
            &os_cause(fs::canonicalize(package.join("ui/index.html")).unwrap_err()),
        );
        check_failure(
            &runtime,
            detail("assets-demo"),
            "generator_package_identity_error",
            "describe_generator",
            logged.join("ui/index.html").as_str(),
            "validate_entry: package source contains a symbolic link",
        );
        drop(state);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn generator_failures_log_one_safe_source_and_keep_generic_response() {
        if crate::tests::isolate_environment_test(
            "server::generators::generators_list_response_tests::generator_failures_log_one_safe_source_and_keep_generic_response",
        ) {
            return;
        }
        use std::fs;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _guard = runtime.enter();
        let root = temp_runs_dir("generator-log");
        let generators = root.join("credential-PRIVATE");
        let relative = camino::Utf8Path::new("daily-report").join("qcg.toml");
        let manifest = generators.join(&relative);
        let logged = camino::Utf8PathBuf::from(policy::sanitize_diagnostic_value(root.as_str()))
            .join("[REDACTED]")
            .join(relative);
        fs::create_dir_all(&manifest).unwrap();
        let runs = root.join("runs");
        let service = crate::test_service(generators, runs.clone(), None).unwrap();
        let state = Arc::new(crate::test_state(service, runs, None, Default::default()));
        let read_error = os_cause(fs::read(&manifest).unwrap_err());
        for (source, code, reason) in [
            (None, "generator_manifest_read_error", read_error.as_str()),
            (
                Some("PRIVATE = ["),
                "generator_manifest_parse_error",
                "toml at byte 11",
            ),
            (
                Some("[generator]\nid=''\nversion='PRIVATE'"),
                "generator_manifest_validation_error",
                "GeneratorMetadata",
            ),
            (
                Some(
                    "[generator]\nid='x'\nversion='1'\n[[flow]]\nid='a'\ntype='write.file'\nneeds=['PRIVATE']",
                ),
                "generator_graph_validation_error",
                "UnknownDependency",
            ),
        ] {
            if let Some(source) = source {
                fs::write(&manifest, source).unwrap();
            }
            check_failure(
                &runtime,
                async {
                    if source.is_none() {
                        describe_generator(
                            State(state.clone()),
                            Path("daily-report".into()),
                            HeaderMap::new(),
                        )
                        .await
                    } else {
                        list_generators(State(state.clone())).await
                    }
                },
                code,
                if source.is_none() {
                    "describe_generator"
                } else {
                    "list_generators"
                },
                logged.as_str(),
                reason,
            );
            if source.is_none() {
                fs::remove_dir(&manifest).unwrap();
            }
        }
        drop(state);
        fs::remove_dir_all(root).unwrap();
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

#[cfg(test)]
mod generator_detail_response_tests {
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
    async fn generator_detail_within_budget_serves_json_body_with_etag() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generator-detail-ok");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let expected = service
            .describe("hello-template")
            .await
            .expect("generator detail should load");
        let expected_body = serde_json::to_vec(&expected).expect("detail should serialize");
        let state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        let response = describe_generator(
            State(state.clone()),
            Path("hello-template".to_string()),
            HeaderMap::new(),
        )
        .await
        .expect("within-budget detail should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/json",
            "generator detail must keep its JSON content type"
        );
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "no-store",
            "generator detail must keep its cache headers"
        );
        assert_eq!(
            response.headers()[header::ETAG],
            super::super::run_detail::body_etag(&expected_body),
            "generator detail ETag must name the exact body bytes"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("detail body should be readable");
        assert_eq!(&body[..], &expected_body[..]);
        let parsed: api::GeneratorDetail =
            serde_json::from_slice(&body).expect("detail body must be valid JSON");
        assert_eq!(parsed.generator.id, expected.generator.id);
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn generator_detail_holds_reservation_while_body_is_alive() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generator-detail-held");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let expected = service
            .describe("hello-template")
            .await
            .expect("generator detail should load");
        let expected_body = serde_json::to_vec(&expected).expect("detail should serialize");
        let bytes = expected_body.len() as u64;
        assert!(
            bytes > 0,
            "detail fixture must serialize to a nonempty body"
        );
        // Exact-fit budget so a held reservation is observable.
        let mut state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(bytes)).unwrap();
        let response = describe_generator(
            State(state.clone()),
            Path("hello-template".to_string()),
            HeaderMap::new(),
        )
        .await
        .expect("exact-fit detail should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        // The 200 body still owns its reservation: no further byte admits.
        assert_eq!(
            state
                .artifact_response_budget
                .reserve(1)
                .unwrap_err()
                .problem
                .status,
            503
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("detail body should be readable");
        assert_eq!(&body[..], &expected_body[..]);
        drop(body);
        // Dropping the body releases the reservation.
        drop(state.artifact_response_budget.reserve(bytes).unwrap());
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn generator_detail_over_budget_fails_413_without_retaining_body() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generator-detail-413");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let detail = service
            .describe("hello-template")
            .await
            .expect("generator detail should load");
        let full_len = serde_json::to_vec(&detail)
            .expect("detail should serialize")
            .len() as u64;
        assert!(
            full_len > 1,
            "generator fixture must serialize to more than one byte, got {full_len}"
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
        let error = describe_generator(
            State(state.clone()),
            Path("hello-template".to_string()),
            HeaderMap::new(),
        )
        .await
        .expect_err("over-budget detail must fail");
        assert_eq!(
            error.problem.status, 413,
            "oversize detail must be 413, got {error:?}"
        );
        assert_eq!(error.problem.code, "payload_too_large");
        // The failed admission must not retain the body bytes: a 1-byte probe
        // still admits (proving `used` is back at zero), while the full
        // detail still fails as a single response over the limit.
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
    async fn generator_detail_conditional_304_releases_reservation() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generator-detail-304");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let expected = service
            .describe("hello-template")
            .await
            .expect("generator detail should load");
        let expected_body = serde_json::to_vec(&expected).expect("detail should serialize");
        let bytes = expected_body.len() as u64;
        let etag = super::super::run_detail::body_etag(&expected_body);
        let mut state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(bytes)).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::IF_NONE_MATCH, etag.parse().unwrap());
        let response = describe_generator(
            State(state.clone()),
            Path("hello-template".to_string()),
            headers,
        )
        .await
        .expect("conditional detail should succeed");
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(
            response.headers()[header::ETAG],
            etag,
            "304 must repeat the exact-body validator"
        );
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "no-store",
            "304 must keep cache headers"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("304 body should be readable");
        assert!(body.is_empty(), "304 must carry no body");
        // The 304 released its reservation: the full body still admits.
        drop(state.artifact_response_budget.reserve(bytes).unwrap());
        let _ = std::fs::remove_dir_all(&runs);
    }
    #[tokio::test]
    async fn generator_detail_invalid_precondition_releases_reservation() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generator-detail-invalid-precondition");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let expected = service
            .describe("hello-template")
            .await
            .expect("generator detail should load");
        let bytes = serde_json::to_vec(&expected)
            .expect("detail should serialize")
            .len() as u64;
        let mut state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(bytes)).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            header::IF_NONE_MATCH,
            axum::http::HeaderValue::from_static("not-an-entity-tag"),
        );
        let error = describe_generator(
            State(state.clone()),
            Path("hello-template".to_string()),
            headers,
        )
        .await
        .expect_err("malformed conditional header must fail");
        assert_eq!(error.problem.status, 400);
        // Conditional validation failed after serialization/admission; dropping
        // that error path must release the body's reservation.
        drop(state.artifact_response_budget.reserve(bytes).unwrap());
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn internal_manifest_parse_error_does_not_disclose_fixture_path() {
        use axum::response::IntoResponse as _;

        let generators = temp_runs_dir("generator-detail-private");
        let manifest_dir = generators.join("private-generator");
        std::fs::create_dir_all(&manifest_dir).expect("generator directory should be created");
        let manifest_path = manifest_dir.join("qcg.toml");
        std::fs::write(&manifest_path, "not = [valid TOML")
            .expect("invalid manifest should be written");
        let runs = temp_runs_dir("generator-detail-private-runs");
        let service = crate::test_service(generators.clone(), runs.clone(), None)
            .expect("service should initialize");
        let state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));

        let error = describe_generator(
            State(state),
            Path("private-generator".to_string()),
            HeaderMap::new(),
        )
        .await
        .expect_err("malformed manifest should fail internally");
        assert_eq!(
            error.problem.status,
            StatusCode::INTERNAL_SERVER_ERROR.as_u16()
        );
        assert_eq!(error.problem.code, "internal_error");

        let response = error.into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/problem+json"
        );
        let body = axum::body::to_bytes(response.into_body(), 16 * 1024)
            .await
            .expect("problem body should be readable");
        let problem: serde_json::Value =
            serde_json::from_slice(&body).expect("problem body should be valid JSON");
        assert_eq!(
            problem["type"],
            "https://example.invalid/problems/internal_error"
        );
        assert_eq!(problem["title"], "Internal server error");
        assert_eq!(
            problem["status"],
            StatusCode::INTERNAL_SERVER_ERROR.as_u16()
        );
        assert_eq!(problem["detail"], "An internal error occurred.");
        assert_eq!(problem["instance"], "");
        assert_eq!(problem["code"], "internal_error");
        assert_eq!(problem["errors"], serde_json::json!([]));
        assert!(
            !String::from_utf8_lossy(&body).contains(manifest_path.as_str()),
            "internal errors must not expose local manifest paths"
        );

        let _ = std::fs::remove_dir_all(&generators);
        let _ = std::fs::remove_dir_all(&runs);
    }
}

#[cfg(test)]
mod generator_asset_response_tests {
    use super::*;
    use axum::extract::State;

    fn test_workspace_root() -> camino::Utf8PathBuf {
        camino::Utf8PathBuf::from_path_buf(
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .and_then(|path| path.parent())
                .expect("workspace root should exist")
                .to_path_buf(),
        )
        .expect("workspace root should be UTF-8")
    }

    fn temp_runs_dir(prefix: &str) -> camino::Utf8PathBuf {
        camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("{prefix}-{}", uuid::Uuid::now_v7()))
    }

    fn asset_fixture_len(asset: &str) -> u64 {
        let root = test_workspace_root().join("fixtures/generators/assets-demo");
        std::fs::metadata(root.join(asset))
            .unwrap_or_else(|_| panic!("asset fixture `{asset}` should exist"))
            .len()
    }

    fn asset_fixture_bytes(asset: &str) -> Vec<u8> {
        let root = test_workspace_root().join("fixtures/generators/assets-demo");
        std::fs::read(root.join(asset))
            .unwrap_or_else(|_| panic!("asset fixture `{asset}` should be readable"))
    }

    #[tokio::test]
    async fn asset_within_budget_serves_exact_body_with_headers() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generator-asset-ok");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let expected = asset_fixture_bytes("index.html");
        assert!(!expected.is_empty(), "asset fixture must be nonempty");
        let state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        let response = read_generator_asset(
            State(state.clone()),
            Path(("assets-demo".to_string(), "index.html".to_string())),
        )
        .await
        .expect("within-budget asset should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/html; charset=utf-8",
            "asset must keep its content type"
        );
        assert_eq!(
            response.headers()[header::CONTENT_DISPOSITION],
            "inline",
            "asset must keep its inline disposition"
        );
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "no-store",
            "asset must keep its cache headers"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("asset body should be readable");
        assert_eq!(&body[..], &expected[..]);
        drop(body);
        // Dropping the body releases the reservation: the full asset still admits.
        drop(
            state
                .artifact_response_budget
                .reserve(expected.len() as u64)
                .unwrap(),
        );
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn asset_holds_reservation_while_body_is_alive() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generator-asset-held");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let len = asset_fixture_len("index.html");
        assert!(len > 0, "asset fixture must be nonempty");
        // Exact-fit budget so a held reservation is observable.
        let mut state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(len)).unwrap();
        let response = read_generator_asset(
            State(state.clone()),
            Path(("assets-demo".to_string(), "index.html".to_string())),
        )
        .await
        .expect("exact-fit asset should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        // The 200 body still owns its reservation: no further byte admits.
        assert_eq!(
            state
                .artifact_response_budget
                .reserve(1)
                .unwrap_err()
                .problem
                .status,
            503
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("asset body should be readable");
        assert_eq!(body.len() as u64, len);
        drop(body);
        // Dropping the body releases the reservation.
        drop(state.artifact_response_budget.reserve(len).unwrap());
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn concurrent_retained_asset_bodies_exhaust_budget_with_503() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generator-asset-503");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let len = asset_fixture_len("index.html");
        assert!(len > 1, "asset fixture must exceed one byte, got {len}");
        // One retained asset body fills the budget exactly.
        let mut state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(len)).unwrap();
        let first = read_generator_asset(
            State(state.clone()),
            Path(("assets-demo".to_string(), "index.html".to_string())),
        )
        .await
        .expect("first asset should succeed while budget is free");
        assert_eq!(first.status(), StatusCode::OK);
        // A concurrent retained body cannot admit: aggregate exhaustion is 503.
        let error = read_generator_asset(
            State(state.clone()),
            Path(("assets-demo".to_string(), "ui/app.js".to_string())),
        )
        .await
        .expect_err("second asset must fail while the first body is retained");
        assert_eq!(
            error.problem.status, 503,
            "concurrent retained asset must be 503, got {error:?}"
        );
        assert_eq!(error.problem.code, "service_unavailable");
        // The failed admission retained nothing beyond the first body: it still
        // holds the whole budget.
        assert_eq!(
            state
                .artifact_response_budget
                .reserve(1)
                .unwrap_err()
                .problem
                .status,
            503
        );
        // Releasing the first body frees the exact budget for the next asset.
        let body = axum::body::to_bytes(first.into_body(), usize::MAX)
            .await
            .expect("first body should be readable");
        assert_eq!(body.len() as u64, len);
        drop(body);
        let second = read_generator_asset(
            State(state.clone()),
            Path(("assets-demo".to_string(), "ui/app.js".to_string())),
        )
        .await
        .expect("asset should succeed after the retained body is dropped");
        assert_eq!(second.status(), StatusCode::OK);
        let second_body = axum::body::to_bytes(second.into_body(), usize::MAX)
            .await
            .expect("second body should be readable");
        assert_eq!(&second_body[..], &asset_fixture_bytes("ui/app.js")[..]);
        drop(second_body);
        // Dropping the second body releases its reservation.
        drop(state.artifact_response_budget.reserve(len).unwrap());
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn asset_over_per_asset_limit_fails_413_without_retaining() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generator-asset-limit-413");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let len = asset_fixture_len("index.html");
        assert!(len > 1, "asset fixture must exceed one byte, got {len}");
        let mut state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        Arc::get_mut(&mut state).unwrap().asset_limit = Some((len - 1) as usize);
        let error = read_generator_asset(
            State(state.clone()),
            Path(("assets-demo".to_string(), "index.html".to_string())),
        )
        .await
        .expect_err("over-limit asset must fail");
        assert_eq!(
            error.problem.status, 413,
            "per-asset over-limit must be 413, got {error:?}"
        );
        assert_eq!(error.problem.code, "payload_too_large");
        // The failed admission must not retain body bytes: a 1-byte probe
        // still admits (proving `used` is back at zero).
        drop(
            state
                .artifact_response_budget
                .reserve(1)
                .expect("413 path must not retain body bytes"),
        );
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn asset_over_aggregate_budget_fails_413_without_retaining() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generator-asset-budget-413");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let len = asset_fixture_len("index.html");
        assert!(len > 1, "asset fixture must exceed one byte, got {len}");
        let mut state = Arc::new(crate::test_state(
            service,
            runs.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        ));
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(len - 1)).unwrap();
        let error = read_generator_asset(
            State(state.clone()),
            Path(("assets-demo".to_string(), "index.html".to_string())),
        )
        .await
        .expect_err("over-budget asset must fail");
        assert_eq!(
            error.problem.status, 413,
            "oversize asset must be 413, got {error:?}"
        );
        assert_eq!(error.problem.code, "payload_too_large");
        // The failed admission must not retain the large body: a 1-byte probe
        // still admits (proving `used` is back at zero), while the full
        // asset still fails as a single response over the limit.
        let probe = state
            .artifact_response_budget
            .reserve(1)
            .expect("413 path must not retain body bytes");
        assert_eq!(
            state
                .artifact_response_budget
                .reserve(len)
                .unwrap_err()
                .problem
                .status,
            413
        );
        drop(probe);
        let _ = std::fs::remove_dir_all(&runs);
    }

    #[tokio::test]
    async fn asset_open_reports_exact_stable_length_and_limit_semantics() {
        let workspace = test_workspace_root();
        let runs = temp_runs_dir("generator-asset-open");
        let service =
            crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize");
        let expected = asset_fixture_bytes("index.html");
        let open = service
            .open_generator_asset_with_limit("assets-demo", "index.html", None)
            .await
            .expect("asset should open");
        assert_eq!(
            open.size_bytes(),
            expected.len() as u64,
            "open handle must report the exact metadata length"
        );
        // The compat read path serves the same stable bytes.
        let bytes = service
            .read_generator_asset_with_limit(
                "assets-demo".to_string(),
                "index.html".to_string(),
                None,
            )
            .await
            .expect("compat read should succeed");
        assert_eq!(bytes, expected);
        // A per-asset limit one byte short of the exact size fails 413 with
        // the stable length, and an exact-fit limit admits.
        let limit_err = service
            .open_generator_asset_with_limit("assets-demo", "index.html", Some(expected.len() - 1))
            .await
            .expect_err("one-byte-short limit must fail");
        match limit_err {
            api::ApiError::TooLarge {
                actual_bytes,
                limit_bytes,
            } => {
                assert_eq!(actual_bytes, expected.len());
                assert_eq!(limit_bytes, expected.len() - 1);
            }
            other => panic!("expected TooLarge, got {other:?}"),
        }
        let exact = service
            .open_generator_asset_with_limit("assets-demo", "index.html", Some(expected.len()))
            .await
            .expect("exact-fit limit should admit");
        assert_eq!(exact.size_bytes(), expected.len() as u64);
        drop(exact);
        let _ = std::fs::remove_dir_all(&runs);
    }
}
