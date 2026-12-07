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

#[tokio::test(start_paused = true)]
async fn periodic_catalog_refresh_is_canceled_by_shutdown() {
    let dir = temp_run_dir("catalog-refresh-shutdown");
    let _cleanup = TempGuard(dir.clone());
    std::fs::create_dir_all(&dir).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (second_request_tx, mut second_request_rx) = oneshot::channel();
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
url = "http://{address}/models.json"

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
    let mut refresh = service
        .start_catalog_refresh(shutdown.clone())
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
            // Sleeping lets the paused clock advance and the timeout fire if
            // the initial source error is never published.
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("initial failure remains visible and leaves the cache stale");

    // The service clamps catalog refreshes to at least one minute. Advance
    // paused time explicitly so the retry timer is driven before the bounded
    // network wait, rather than racing Tokio's auto-advance against the socket.
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::task::yield_now().await;
    tokio::time::timeout(Duration::from_secs(2), &mut second_request_rx)
        .await
        .expect("the stale catalog is retried on the interval")
        .expect("periodic catalog request reaches the local server");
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
