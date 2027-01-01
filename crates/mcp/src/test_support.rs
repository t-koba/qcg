//! Minimal shared OAuth issuer plus 401 MCP fixture for contract tests.
//!
//! Test-only; gated behind `test-support` (or `cfg(test)` for this crate's
//! own tests) so normal production builds never include the local issuer.
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use serde_json::{Value, json};

/// How the local issuer answers a `refresh_token` grant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OAuthRefresh {
    InvalidGrant,
    Transient,
}

/// Local issuer plus a 401 MCP endpoint, with request counters.
///
/// The server task is aborted on drop so no test leaves a background listener.
pub struct OAuthFixture {
    server: tokio::task::JoinHandle<()>,
    /// Runtime authorized against the local issuer via public OAuth APIs.
    pub mcp: crate::McpRuntime,
    /// Count of `POST /mcp` requests.
    pub mcp_posts: Arc<AtomicU64>,
    /// Count of `POST /issuer/token` requests.
    pub token_posts: Arc<AtomicU64>,
    server_id: String,
}

impl Drop for OAuthFixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl OAuthFixture {
    /// Start the issuer and build a runtime whose `server_id` server points at it.
    pub async fn start(server_id: &str, initial_expires_in: u64, refresh: OAuthRefresh) -> Self {
        Self::start_with_authorization_host(server_id, initial_expires_in, refresh, "127.0.0.1")
            .await
    }

    /// Start the fixture with an authorization endpoint on the named host.
    /// The host changes only the advertised browser endpoint; the local issuer
    /// and token endpoint remain on the fixture listener.
    pub async fn start_with_authorization_host(
        server_id: &str,
        initial_expires_in: u64,
        refresh: OAuthRefresh,
        authorization_host: &str,
    ) -> Self {
        use axum::response::IntoResponse as _;

        let mcp_posts = Arc::new(AtomicU64::new(0));
        let token_posts = Arc::new(AtomicU64::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let base = format!("http://{address}");
        let resource = format!("{base}/mcp");
        let issuer = format!("{base}/issuer");
        let authorization_endpoint = format!(
            "http://{authorization_host}:{}/issuer/authorize",
            address.port()
        );
        let mut allowed_hosts = vec!["127.0.0.1".to_owned(), authorization_host.to_owned()];
        allowed_hosts.sort();
        allowed_hosts.dedup();
        let app = axum::Router::new()
            .route(
                "/mcp",
                axum::routing::post({
                    let mcp_posts = mcp_posts.clone();
                    let base = base.clone();
                    move |_headers: axum::http::HeaderMap, body: axum::body::Bytes| async move {
                        mcp_posts.fetch_add(1, Ordering::SeqCst);
                        let request: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                        if request.get("method").and_then(|method| method.as_str())
                            == Some("notifications/initialized")
                        {
                            return axum::http::StatusCode::ACCEPTED.into_response();
                        }
                        (
                            axum::http::StatusCode::UNAUTHORIZED,
                            [(
                                "www-authenticate",
                                format!(
                                    "Bearer resource_metadata=\"{base}/.well-known/oauth-protected-resource/mcp\", error=\"invalid_token\""
                                ),
                            )],
                            "private-challenge-canary",
                        )
                            .into_response()
                    }
                }),
            )
            .route(
                "/.well-known/oauth-protected-resource/mcp",
                axum::routing::get({
                    let resource = resource.clone();
                    let issuer = issuer.clone();
                    move || async move {
                        axum::Json(json!({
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
                    let authorization_endpoint = authorization_endpoint.clone();
                    move || async move {
                        axum::Json(json!({
                            "issuer": issuer,
                            "authorization_endpoint": authorization_endpoint,
                            "token_endpoint": format!("{issuer}/token"),
                            "registration_endpoint": format!("{issuer}/register")
                        }))
                    }
                }),
            )
            .route(
                "/issuer/register",
                axum::routing::post(move |_body: axum::body::Bytes| async move {
                    axum::Json(json!({
                        "client_id": "registered-client",
                        "redirect_uris": ["http://127.0.0.1/callback"]
                    }))
                    .into_response()
                }),
            )
            .route(
                "/issuer/token",
                axum::routing::post({
                    let token_posts = token_posts.clone();
                    move |body: axum::body::Bytes| async move {
                        token_posts.fetch_add(1, Ordering::SeqCst);
                        let body = String::from_utf8_lossy(&body).into_owned();
                        if !body.contains("grant_type=refresh_token") {
                            return (
                                axum::http::StatusCode::OK,
                                axum::Json(json!({
                                    "access_token": "synthetic-initial-access-token",
                                    "token_type": "Bearer",
                                    "expires_in": initial_expires_in,
                                    "refresh_token": "private-seeded-refresh-token"
                                })),
                            )
                                .into_response();
                        }
                        match refresh {
                            OAuthRefresh::InvalidGrant => (
                                axum::http::StatusCode::BAD_REQUEST,
                                axum::Json(json!({
                                    "error": "invalid_grant",
                                    "error_description": "private-provider-text expired-or-rejected"
                                })),
                            )
                                .into_response(),
                            OAuthRefresh::Transient => (
                                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                                axum::Json(json!({
                                    "error": "server_error",
                                    "error_description": "private-transient-canary"
                                })),
                            )
                                .into_response(),
                        }
                    }
                }),
            );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let spec = serde_json::from_value(json!({
            "id": server_id,
            "transport": "streamable_http",
            "lifecycle": "discover",
            "url": resource,
            "auth": "oauth",
            "oauth_store": "memory",
            "allowed_hosts": allowed_hosts,
            "timeout_seconds": 10
        }))
        .unwrap();
        let mcp = crate::McpRuntime::from_specs(vec![spec]).unwrap();
        Self {
            server,
            mcp,
            mcp_posts,
            token_posts,
            server_id: server_id.to_owned(),
        }
    }

    /// Server id this fixture was started for.
    pub fn server_id(&self) -> &str {
        &self.server_id
    }

    /// Extract the OAuth `state` from an authorization URL.
    pub fn authorization_state(authorization_url: &str) -> String {
        authorization_url
            .split("state=")
            .nth(1)
            .and_then(|rest| rest.split('&').next())
            .and_then(|rest| rest.split('#').next())
            .unwrap_or_default()
            .to_owned()
    }

    /// Run the public prepare/commit/complete login against the local issuer.
    pub async fn login(&self) {
        let prepared = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            self.mcp
                .prepare_authorization(&self.server_id, "http://127.0.0.1/callback"),
        )
        .await
        .expect("OAuth preparation must finish before the watchdog")
        .expect("OAuth preparation must succeed against the local issuer");
        let state = Self::authorization_state(prepared.authorization_url());
        assert!(!state.is_empty(), "authorization URL must carry state");
        prepared
            .commit_with(|_| Ok::<(), std::convert::Infallible>(()))
            .await
            .expect("OAuth commit must succeed");
        let callback = format!("http://127.0.0.1/callback?code=test-code&state={state}");
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            self.mcp.complete_authorization(&callback),
        )
        .await
        .expect("OAuth completion must finish before the watchdog")
        .expect("OAuth completion must succeed against the local issuer");
    }
}
