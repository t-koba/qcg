use super::*;
use crate::http_egress::GlobalDns;
use crate::mcp::McpRuntime;
use crate::mcp::session::mcp_http_client;
use axum::Router;
use axum::body::Body;
use axum::response::Redirect;
use axum::routing::{any, get};
use bytes::Bytes;
use futures_util::stream;
use reqwest::{Method, StatusCode};
use rmcp::transport::streamable_http_client::{StreamableHttpClient, StreamableHttpError};
use std::{
    convert::Infallible,
    sync::atomic::{AtomicUsize, Ordering},
};

fn runtime(url: &str, opt_in: &str) -> McpRuntime {
    let spec = toml::from_str(&format!(
        r#"
        id = "egress"
        auth = "oauth"
        oauth_store = "memory"
        url = "{url}"
        allowed_hosts = ["localhost", "127.0.0.1", "[::ffff:7f00:1]", "[2001:10::1]"]
        timeout_seconds = 2
        {opt_in}
        "#
    ))
    .unwrap();
    McpRuntime::from_config(Some(vec![]), vec![spec]).unwrap()
}

fn request(url: &str, method: Method) -> oauth2::HttpRequest {
    oauth2::http::Request::builder()
        .method(method)
        .uri(url)
        .body(Vec::new())
        .unwrap()
}

fn streamed_body(chunks: &'static [&'static [u8]]) -> Body {
    Body::from_stream(stream::iter(
        chunks
            .iter()
            .map(|chunk| Ok::<_, Infallible>(Bytes::from_static(chunk))),
    ))
}

#[tokio::test]
async fn oauth_response_body_limit_accepts_exact_size_and_rejects_chunked_overflow() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Router::new()
        .route("/exact", get(|| async { streamed_body(&[b"abc", b"def"]) }))
        .route(
            "/oversized",
            get(|| async { streamed_body(&[b"abcd", b"efg"]) }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    let exact = client
        .get(format!("http://{addr}/exact"))
        .send()
        .await
        .unwrap();
    let exact = bounded_oauth_response(exact, 6).await.unwrap();
    assert_eq!(exact.body(), b"abcdef");

    let oversized = client
        .get(format!("http://{addr}/oversized"))
        .send()
        .await
        .unwrap();
    let error = bounded_oauth_response(oversized, 6).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("OAuth response exceeded 6 bytes")
    );

    server.abort();
}

async fn loopback_server() -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Router::new()
        .route("/mcp", any(|| async { Redirect::temporary("/next") }))
        .route("/next", any(|| async { StatusCode::NO_CONTENT }))
        .route(
            "/cross-host",
            get(move || async move { Redirect::temporary(&format!("http://{addr}/next")) }),
        );
    (
        addr,
        tokio::spawn(async move { axum::serve(listener, server).await.unwrap() }),
    )
}

#[tokio::test]
async fn mcp_egress_default_off_and_oauth_redirect_limits_are_preserved() {
    let (addr, server) = loopback_server().await;
    let base = format!("http://localhost:{}", addr.port());
    let uri = format!("{base}/mcp");
    let runtime = runtime(&uri, "");
    let profile = runtime.resolve("egress").unwrap();
    let ordinary = mcp_http_client(profile).unwrap();
    let oauth = AllowedOAuthHttpClient::new(profile).unwrap();
    let message =
        serde_json::from_value(serde_json::json!({"jsonrpc":"2.0", "id":1, "method":"ping"}))
            .unwrap();
    let error = ordinary
        .post_message(uri.clone().into(), message, None, None, Default::default())
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("HTTP 307"), "{error}");
    for (target, policy, status) in [
        (
            uri.clone(),
            OAuthHttpRedirectPolicy::Stop,
            StatusCode::TEMPORARY_REDIRECT,
        ),
        (uri, OAuthHttpRedirectPolicy::Follow, StatusCode::NO_CONTENT),
        (
            format!("{base}/cross-host"),
            OAuthHttpRedirectPolicy::Follow,
            StatusCode::TEMPORARY_REDIRECT,
        ),
    ] {
        let response = oauth
            .execute_request(request(&target, Method::GET), policy, None)
            .await
            .unwrap();
        assert_eq!(response.status(), status);
    }
    server.abort();
}

#[tokio::test]
async fn mcp_egress_blocks_dns_and_literals_in_regular_and_oauth_clients() {
    // Local hostname resolution only. All attempts must fail before connecting.
    let runtime = runtime("https://localhost/mcp", "deny_private_ips = true");
    let profile = runtime.resolve("egress").unwrap();
    let ordinary = mcp_http_client(profile).unwrap();
    let oauth = AllowedOAuthHttpClient::new(profile).unwrap();
    for url in [
        "https://localhost/mcp",
        "https://0x7f000001/mcp",
        "https://[::ffff:127.0.0.1]/mcp",
        "https://[2001:10::1]/mcp",
    ] {
        let message =
            serde_json::from_value(serde_json::json!({"jsonrpc":"2.0", "id":1, "method":"ping"}))
                .unwrap();
        let uri: Arc<str> = url.into();
        let session: Arc<str> = "session".into();
        for error in [
            ordinary
                .get_stream(uri.clone(), None, None, None, Default::default())
                .await
                .err()
                .unwrap(),
            ordinary
                .post_message(uri.clone(), message, None, None, Default::default())
                .await
                .err()
                .unwrap(),
            ordinary
                .delete_session(uri, session, None, Default::default())
                .await
                .unwrap_err(),
        ] {
            match error {
                StreamableHttpError::Client(error) => assert_denied(&error),
                StreamableHttpError::Io(error) => assert_denied(&error),
                other => panic!("expected IP denial, got {other}"),
            }
        }
        for policy in [
            OAuthHttpRedirectPolicy::Stop,
            OAuthHttpRedirectPolicy::Follow,
        ] {
            let error = oauth
                .execute_request(request(url, Method::POST), policy, None)
                .await
                .unwrap_err();
            assert_denied(error.as_ref());
        }
    }
}

fn assert_denied(mut error: &(dyn std::error::Error + 'static)) {
    loop {
        if error.downcast_ref::<std::io::Error>().is_some_and(|error| {
            error.kind() == std::io::ErrorKind::PermissionDenied
                && error.to_string().contains("MCP deny_private_ips")
        }) {
            return;
        }
        error = error
            .source()
            .unwrap_or_else(|| panic!("expected MCP IP denial, got {error}"));
    }
}

#[tokio::test]
async fn mcp_egress_resolves_again_on_permitted_oauth_redirect() {
    let (addr, server) = loopback_server().await;
    let uri = format!("http://localhost:{}/mcp", addr.port());
    let runtime = runtime(&uri, "deny_private_ips = true");
    let profile = runtime.resolve("egress").unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let client = AllowedOAuthHttpClient::with_builder(profile, || {
        let calls = calls.clone();
        let checked = GlobalDns(move |name: String| {
            assert_eq!(name, "localhost");
            std::future::ready(Ok(if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                vec!["8.8.8.8:0".parse().unwrap()]
            } else {
                vec![addr]
            }))
        });
        client_builder(profile.timeout_seconds(), true).dns_resolver(OfflineRoute(checked, addr))
    })
    .unwrap();
    let error = client
        .execute_request(
            request(&uri, Method::GET),
            OAuthHttpRedirectPolicy::Follow,
            None,
        )
        .await
        .unwrap_err();
    assert_denied(error.as_ref());
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    server.abort();
}

// Stand in for the public route without sending any traffic outside the
// fixture. Only a successful, checked resolution can reach this adapter.
struct OfflineRoute<R>(R, std::net::SocketAddr);

impl<R: reqwest::dns::Resolve> reqwest::dns::Resolve for OfflineRoute<R> {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let resolving = self.0.resolve(name);
        let addr = self.1;
        Box::pin(async move {
            assert_eq!(
                resolving.await?.collect::<Vec<_>>(),
                ["8.8.8.8:0".parse().unwrap()]
            );
            Ok(Box::new(std::iter::once(addr)) as reqwest::dns::Addrs)
        })
    }
}
