use super::cancel_observation::ObservationDiagnostics;
use super::support::{TempGuard, temp_run_dir};
use crate::{LocalService, RunStoreMode, ServiceDeploymentPolicy};
use camino::Utf8PathBuf;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};
use tokio_util::sync::CancellationToken;

async fn read_request(stream: &mut TcpStream) {
    let mut request = Vec::new();
    let mut chunk = [0; 1024];
    loop {
        let read = stream.read(&mut chunk).await.unwrap();
        assert_ne!(read, 0, "catalog client closed before sending its request");
        request.extend_from_slice(&chunk[..read]);
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
            return;
        }
    }
}

#[tokio::test]
async fn public_catalog_diagnostics_redact_local_paths_and_errors() {
    let dir = temp_run_dir("catalog-diagnostic-redaction");
    let _cleanup = TempGuard(dir.clone());
    std::fs::create_dir_all(&dir).unwrap();
    let cache = dir.join("private-cache-path-sentinel.json");
    let source = dir.join("password=private-source-path-sentinel.json");
    let providers = dir.join("providers.toml");
    std::fs::write(&cache, b"private-cache-content-sentinel").unwrap();
    std::fs::write(
        &providers,
        format!(
            r#"
[catalog]
cache = {:?}
refresh_seconds = 3600

[[catalog.source]]
kind = "models_dev"
file = {:?}

[[provider]]
id = "openai"
api = "chat_completions"
base_url = "https://example.test/v1"
"#,
            cache.as_str(),
            source.as_str()
        ),
    )
    .unwrap();
    let service = LocalService::with_generator_roots_policy_and_store_mode(
        Vec::<Utf8PathBuf>::new(),
        dir.join("runs"),
        Some(providers),
        1,
        1,
        RunStoreMode::Exclusive,
        ServiceDeploymentPolicy::default(),
    )
    .unwrap();

    let cache_response = service.llm_catalog(false).await.unwrap();
    assert_eq!(cache_response.sources[0].location, "<catalog cache>");
    assert_eq!(
        cache_response.sources[0].error.as_deref(),
        Some("catalog cache unavailable or invalid")
    );
    let cache_json = serde_json::to_string(&cache_response).unwrap();
    assert!(
        !cache_json.contains("private-cache-path-sentinel")
            && !cache_json.contains("private-cache-content-sentinel"),
        "public cache status leaked a path or cache content: {cache_json}"
    );

    let diagnostics = ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(diagnostics.clone());
    let source_response = service.llm_catalog(true).await.unwrap();
    assert_eq!(source_response.sources[0].location, "<local file>");
    assert_eq!(
        source_response.sources[0].error.as_deref(),
        Some("catalog source unavailable or invalid")
    );
    let source_json = serde_json::to_string(&source_response).unwrap();
    assert!(
        !source_json.contains("private-source-path-sentinel")
            && !source_json.contains("could not be read"),
        "public source status leaked a path or dynamic error: {source_json}"
    );
    // A usable source with a bad tier still reaches cache publication.
    std::fs::write(
        &source,
        r#"{"provider_MARKER":{"models":{"model_MARKER":{"cost":{"tiers":[{}]}}}}}"#,
    )
    .unwrap();
    std::fs::remove_file(&cache).unwrap();
    std::fs::create_dir(&cache).unwrap();
    service.llm_catalog(true).await.unwrap();
    let events = diagnostics.0.lock().unwrap();
    assert_eq!(events.len(), 3, "{events:?}");
    for field in [
        "model_catalog_refresh_failed",
        "operation=\"refresh_catalog\"",
        "source_index=0",
        "object=",
        "read_file",
        "failure_kind=Some(NotFound)",
        "os_code=Some(",
    ] {
        assert!(events[0].contains(field), "{events:?}");
    }
    assert!(
        events[1].contains("catalog_model_metadata_unusable")
            && events[1].contains("invalid_context_tier_schedule")
            && events[1].contains("affected_models=1")
    );
    assert!(
        events[2].contains("rename_cache")
            && events[2].contains("private-cache-path-sentinel.json")
    );
    assert!(!events.join(" ").contains("private-source-path-sentinel"));
    assert!(!events.join(" ").contains("_MARKER"));
}

#[tokio::test]
async fn periodic_catalog_refresh_is_canceled_by_shutdown() {
    let dir = temp_run_dir("catalog-refresh-shutdown");
    let _cleanup = TempGuard(dir.clone());
    std::fs::create_dir_all(&dir).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (second_request_tx, second_request_rx) = std::sync::mpsc::channel();
    let (retry_armed_tx, retry_armed_rx) = std::sync::mpsc::channel();
    let (release_response_tx, release_response_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        read_request(&mut first).await;
        first
            .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();

        let (mut second, _) = listener.accept().await.unwrap();
        read_request(&mut second).await;
        let _ = second_request_tx.send(());
        let _ = release_response_rx.await;
        let _ = second
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
            .await;
    });

    let providers = dir.join("providers.toml");
    std::fs::write(
        &providers,
        format!(
            r#"
[catalog]
refresh_seconds = 1
cache = {:?}

[[catalog.source]]
kind = "models_dev"
url = "http://USER_MARKER@{address}/PATH_MARKER?key=QUERY_MARKER"

[[provider]]
id = "openai"
api = "chat_completions"
base_url = "https://example.test/v1"
chat_token_limit_field = "max_completion_tokens"
capabilities = {{ tool_use = true }}
"#,
            dir.join("catalog.json").as_str()
        ),
    )
    .unwrap();
    let service = LocalService::with_generator_roots_policy_and_store_mode(
        Vec::<Utf8PathBuf>::new(),
        dir.join("runs"),
        Some(providers),
        1,
        1,
        RunStoreMode::Exclusive,
        ServiceDeploymentPolicy::default(),
    )
    .unwrap();
    let shutdown = CancellationToken::new();
    let diagnostics = ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(diagnostics.clone());
    let mut refresh = service
        .start_catalog_refresh_with_retry_signal(shutdown.clone(), retry_armed_tx)
        .expect("configured catalog starts a refresh task");

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if service
                .llm_catalog(false)
                .await
                .unwrap()
                .sources
                .first()
                .is_some_and(|source| source.error.is_some())
            {
                break;
            }
            // This real-time timeout bounds the initial network wait without
            // advancing virtual time ahead of socket readiness.
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("initial failure remains visible and leaves the cache stale");

    {
        let events = diagnostics.0.lock().unwrap();
        assert_eq!(events.len(), 1, "{events:?}");
        assert!(
            events[0].contains("http_status=503")
                && events[0].contains(&format!("http://{address}"))
        );
        assert!(!events[0].contains("_MARKER"));
    }

    // Wait until the periodic ticker's next deadline is established while
    // the clock is running. Advance only that armed interval, then resume
    // before awaiting real TCP readiness so virtual time cannot race the I/O.
    tokio::task::spawn_blocking(move || retry_armed_rx.recv_timeout(Duration::from_secs(2)))
        .await
        .expect("retry timer signal task does not panic")
        .expect("periodic refresh timer is armed");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    tokio::task::spawn_blocking(move || second_request_rx.recv_timeout(Duration::from_secs(2)))
        .await
        .expect("retry request wait task does not panic")
        .expect("the stale catalog is retried on the interval");
    shutdown.cancel();
    let mut release_response = Some(release_response_tx);
    let (finished_before_grace, result) =
        match tokio::time::timeout(Duration::from_secs(1), &mut refresh).await {
            Ok(result) => (true, result.expect("catalog refresh task does not panic")),
            Err(_) => {
                let _ = release_response.take().unwrap().send(());
                let result = tokio::time::timeout(Duration::from_secs(2), &mut refresh)
                    .await
                    .expect("catalog refresh task joins after the response is released")
                    .expect("catalog refresh task does not panic");
                (false, result)
            }
        };
    if let Some(release) = release_response.take() {
        let _ = release.send(());
    }
    server.await.unwrap();
    let catalog = service.llm_catalog(false).await.unwrap();

    assert!(
        finished_before_grace,
        "shutdown must cancel a periodic fetch instead of waiting for its request timeout"
    );
    assert!(result.is_ok(), "shutdown is a clean refresh-task exit");
    assert!(catalog.stale, "canceled refresh leaves the catalog stale");
    assert!(
        catalog
            .sources
            .first()
            .is_some_and(|source| source.error.is_some()),
        "canceled refresh does not erase the last source error"
    );
}
