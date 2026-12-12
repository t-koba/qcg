use anyhow::Result;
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
        .map_err(|e| ApiHttpError::internal("mcp_json_response", e))
}

const MCP_OAUTH_CALLBACK_PREFIX: &str =
    "<!doctype html><meta charset=\"utf-8\"><title>MCP connected</title><p>MCP server <code>";
const MCP_OAUTH_CALLBACK_SUFFIX: &str = "</code> is connected. You can close this window.</p>";

fn mcp_oauth_callback_response(
    server_id: &str,
    budget: &Arc<super::artifact_response::ArtifactResponseBudget>,
) -> Result<Response, ApiHttpError> {
    let body_len = MCP_OAUTH_CALLBACK_PREFIX
        .len()
        .checked_add(server_id.len())
        .and_then(|len| len.checked_add(MCP_OAUTH_CALLBACK_SUFFIX.len()))
        .ok_or_else(|| {
            ApiHttpError::internal(
                "mcp_oauth_callback_response",
                "MCP OAuth callback body size overflow",
            )
        })?;
    let reserved_bytes = u64::try_from(body_len)
        .map_err(|_| ApiHttpError::internal("mcp_oauth_callback_response", "size_overflow"))?;
    let reservation = budget.reserve(reserved_bytes)?;

    let mut body = Vec::with_capacity(body_len);
    body.extend_from_slice(MCP_OAUTH_CALLBACK_PREFIX.as_bytes());
    body.extend_from_slice(server_id.as_bytes());
    body.extend_from_slice(MCP_OAUTH_CALLBACK_SUFFIX.as_bytes());
    debug_assert_eq!(body.len(), body_len);

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .body(reservation.into_body(body))
        .map_err(|e| ApiHttpError::internal("mcp_oauth_callback_response", e))
}

pub(crate) async fn list_mcp_servers(
    State(state): State<Arc<AppState>>,
) -> Result<Response, ApiHttpError> {
    let servers = state
        .service
        .list_mcp_servers()
        .await
        .map_err(|e| ApiHttpError::internal("list_mcp_servers", e))?;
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
    let prepared = state
        .service
        .prepare_mcp_authorization(&id, callback_url)
        .await
        .map_err(|error| ApiHttpError::bad_request(error.to_string()))?;
    prepared
        .commit_with(|authorization| {
            mcp_json_response(authorization, &state.artifact_response_budget)
        })
        .await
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
        .pending_mcp_authorization_server_id(&callback_url)
        .await
        .map_err(|error| ApiHttpError::bad_request(error.to_string()))?;
    let response = mcp_oauth_callback_response(&server_id, &state.artifact_response_budget)?;
    let completed_server_id = state
        .service
        .complete_mcp_authorization(&callback_url)
        .await
        .map_err(|error| ApiHttpError::bad_request(error.to_string()))?;
    if completed_server_id != server_id {
        return Err(ApiHttpError::internal(
            "complete_mcp_authorization",
            "MCP OAuth callback completed for a different server than prepared",
        ));
    }
    Ok(response)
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
    async fn mcp_oauth_callback_html_reserves_exact_bytes_and_releases_on_drop() {
        let server_id = "a".repeat(65_536);
        let expected = format!("{MCP_OAUTH_CALLBACK_PREFIX}{server_id}{MCP_OAUTH_CALLBACK_SUFFIX}")
            .into_bytes();
        let expected_len = expected.len() as u64;
        let budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(expected_len))
                .unwrap();
        let response = mcp_oauth_callback_response(&server_id, &budget)
            .expect("body exactly at the response limit should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/html; charset=utf-8"
        );
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");

        let body = axum::body::to_bytes(response.into_body(), expected.len())
            .await
            .expect("callback body should be readable");
        assert_eq!(&body[..], &expected[..]);
        let exhausted = mcp_oauth_callback_response(&server_id, &budget)
            .expect_err("body bytes held by the response must consume the aggregate budget");
        assert_eq!(
            exhausted.problem.status,
            StatusCode::SERVICE_UNAVAILABLE.as_u16()
        );
        drop(body);
        let response = mcp_oauth_callback_response(&server_id, &budget)
            .expect("dropping response bytes must release the reservation");
        drop(response);

        let too_small =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(expected_len - 1))
                .unwrap();
        let oversize = mcp_oauth_callback_response(&server_id, &too_small)
            .expect_err("callback output above the per-response limit should fail");
        assert_eq!(
            oversize.problem.status,
            StatusCode::PAYLOAD_TOO_LARGE.as_u16()
        );
    }

    struct TempRunsDir(camino::Utf8PathBuf);

    impl Drop for TempRunsDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(self.0.as_std_path());
        }
    }

    #[tokio::test]
    async fn mcp_oauth_budget_refusals_keep_pending_flow_usable() {
        use axum::routing::post;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let origin = format!("http://localhost:{}", address.port());
        let resource = format!("{origin}/mcp");
        let issuer = format!("{origin}/issuer");
        let metadata_resource = resource.clone();
        let metadata_issuer = issuer.clone();
        let app = axum::Router::new()
            .route(
                "/.well-known/oauth-protected-resource/mcp",
                axum::routing::get(move || {
                    let resource = metadata_resource.clone();
                    let issuer = metadata_issuer.clone();
                    async move {
                        axum::Json(serde_json::json!({
                            "resource": resource,
                            "authorization_servers": [issuer]
                        }))
                    }
                }),
            )
            .route(
                "/.well-known/oauth-authorization-server/issuer",
                axum::routing::get({
                    let issuer = issuer.clone();
                    move || {
                        let issuer = issuer.clone();
                        async move {
                            axum::Json(serde_json::json!({
                                "issuer": issuer,
                                "authorization_endpoint": format!("{issuer}/authorize"),
                                "token_endpoint": format!("{issuer}/token"),
                                "registration_endpoint": format!("{issuer}/register")
                            }))
                        }
                    }
                }),
            )
            .route(
                "/issuer/register",
                post({
                    let callback_origin = origin.clone();
                    move || {
                        let callback_origin = callback_origin.clone();
                        async move {
                            axum::Json(serde_json::json!({
                                "client_id": "test-client",
                                "redirect_uris": [format!("{callback_origin}/callback")]
                            }))
                        }
                    }
                }),
            )
            .route(
                "/issuer/token",
                post(|| async {
                    axum::Json(serde_json::json!({
                        "access_token": "test-token",
                        "token_type": "Bearer"
                    }))
                }),
            );
        let oauth_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let runs = TempRunsDir(temp_runs_dir("mcp-oauth-start-transaction"));
        std::fs::create_dir_all(runs.0.as_std_path()).unwrap();
        let providers = runs.0.join("providers.toml");
        std::fs::write(
            providers.as_std_path(),
            format!(
                r#"
                [[mcp_server]]
                id = "oauth-transaction-test"
                transport = "streamable_http"
                lifecycle = "initialize"
                url = "{resource}"
                auth = "oauth"
                oauth_store = "memory"
                allowed_hosts = ["localhost"]
                timeout_seconds = 5
                "#
            ),
        )
        .unwrap();
        let service = crate::test_service(
            test_workspace_root().join("fixtures/generators"),
            runs.0.clone(),
            Some(providers),
        )
        .expect("service with the local OAuth provider should initialize");
        let callback_url = format!("{origin}/callback");
        // Determine the stable serialized size before creating the aggregate
        // budget. OAuth state and PKCE values have fixed encoded lengths.
        let sizing_response = service
            .prepare_mcp_authorization("oauth-transaction-test", &callback_url)
            .await
            .expect("the local OAuth fixture should prepare")
            .commit_with(|authorization| Ok::<_, std::convert::Infallible>(authorization.clone()))
            .await
            .expect("the local OAuth fixture should authorize");
        let response_bytes = serde_json::to_vec(&sizing_response).unwrap().len() as u64;

        let mut app_state = crate::test_state(
            service,
            runs.0.clone(),
            None,
            tokio_util::sync::CancellationToken::new(),
        );
        app_state.oauth_origin = Some(origin.clone());
        app_state.oauth_allowed_origins.insert(origin.clone());
        app_state.oauth_callback_url = Some(callback_url.clone());
        app_state.artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(response_bytes))
                .unwrap();
        let mut state = Arc::new(app_state);
        let headers = HeaderMap::from_iter([(
            header::ORIGIN,
            origin
                .parse()
                .expect("loopback origin should be a valid header"),
        )]);

        let first = start_mcp_authorization(
            State(state.clone()),
            Path("oauth-transaction-test".into()),
            headers.clone(),
        )
        .await
        .expect("first authorization response fits the shared budget");
        assert_eq!(first.status(), StatusCode::OK);
        let first_body = axum::body::to_bytes(first.into_body(), response_bytes as usize)
            .await
            .expect("authorization body should be readable");
        assert_eq!(first_body.len() as u64, response_bytes);
        let first_start: McpAuthorizationStart =
            serde_json::from_slice(&first_body).expect("authorization response should be JSON");

        let sizing_state = url::Url::parse(&sizing_response.authorization_url)
            .unwrap()
            .query_pairs()
            .find_map(|(name, value)| (name == "state").then(|| value.into_owned()))
            .unwrap();
        let callback_uri = |state: &str| {
            let mut callback = url::Url::parse(&callback_url).unwrap();
            callback.query_pairs_mut().extend_pairs([
                ("code", "test-code"),
                ("state", state),
                ("iss", issuer.as_str()),
            ]);
            callback.as_str().parse::<axum::http::Uri>().unwrap()
        };
        let superseded = complete_mcp_authorization(
            State(state.clone()),
            axum::extract::OriginalUri(callback_uri(&sizing_state)),
        )
        .await
        .expect_err("successful response publication should replace the older flow");
        assert_eq!(superseded.problem.status, StatusCode::BAD_REQUEST.as_u16());

        let refused = start_mcp_authorization(
            State(state.clone()),
            Path("oauth-transaction-test".into()),
            headers,
        )
        .await
        .expect_err("the in-flight first body should exhaust the shared budget");
        assert_eq!(
            refused.problem.status,
            StatusCode::SERVICE_UNAVAILABLE.as_u16()
        );

        let first_state = url::Url::parse(&first_start.authorization_url)
            .unwrap()
            .query_pairs()
            .find_map(|(name, value)| (name == "state").then(|| value.into_owned()))
            .unwrap();
        state
            .service
            .expire_pending_mcp_authorization_for_test(&callback_uri(&first_state).to_string())
            .await
            .expect("test hook should expire only this pending callback state");
        let expired = complete_mcp_authorization(
            State(state.clone()),
            axum::extract::OriginalUri(callback_uri(&first_state)),
        )
        .await
        .expect_err("expiry must be checked before the saturated response budget");
        assert_eq!(expired.problem.status, StatusCode::BAD_REQUEST.as_u16());

        let live_start = state
            .service
            .prepare_mcp_authorization("oauth-transaction-test", &callback_url)
            .await
            .expect("a live flow can be prepared after expiry cleanup")
            .commit_with(|authorization| Ok::<_, std::convert::Infallible>(authorization.clone()))
            .await
            .expect("the live test flow should commit");
        let live_state = url::Url::parse(&live_start.authorization_url)
            .unwrap()
            .query_pairs()
            .find_map(|(name, value)| (name == "state").then(|| value.into_owned()))
            .unwrap();
        let callback_bytes = (MCP_OAUTH_CALLBACK_PREFIX.len()
            + "oauth-transaction-test".len()
            + MCP_OAUTH_CALLBACK_SUFFIX.len()) as u64;
        assert!(callback_bytes < response_bytes);
        let exhausted = complete_mcp_authorization(
            State(state.clone()),
            axum::extract::OriginalUri(callback_uri(&live_state)),
        )
        .await
        .expect_err("callback must not consume state when aggregate admission is exhausted");
        assert_eq!(
            exhausted.problem.status,
            StatusCode::SERVICE_UNAVAILABLE.as_u16()
        );
        drop(first_body);

        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(callback_bytes - 1))
                .unwrap();
        let oversize = complete_mcp_authorization(
            State(state.clone()),
            axum::extract::OriginalUri(callback_uri(&live_state)),
        )
        .await
        .expect_err("callback must not consume state when its body exceeds the per-response limit");
        assert_eq!(
            oversize.problem.status,
            StatusCode::PAYLOAD_TOO_LARGE.as_u16()
        );
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            super::super::artifact_response::ArtifactResponseBudget::new(Some(callback_bytes))
                .unwrap();
        let completed = complete_mcp_authorization(
            State(state.clone()),
            axum::extract::OriginalUri(callback_uri(&live_state)),
        )
        .await
        .expect("the flow whose response was delivered must remain usable after refusal");
        assert_eq!(completed.status(), StatusCode::OK);
        assert_eq!(
            completed.headers()[header::CONTENT_TYPE],
            "text/html; charset=utf-8"
        );
        assert_eq!(completed.headers()[header::CACHE_CONTROL], "no-store");
        state.shutdown.cancel();
        drop(state);
        oauth_server.abort();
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
