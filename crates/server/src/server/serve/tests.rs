use super::*;
use crate::server::middleware::{allowed_hosts_from_origins, sha256_bytes};
use crate::test_state;

/// Boots a service that admits exactly one active run, so a queueing or
/// drain assertion observes the concurrency bound instead of racing the
/// default. Exclusive store mode, no explicit providers file, and the
/// default deployment policy match `crate::test_service`; only the
/// active-run slot differs.
///
/// The runs directory is also the run store, so a refused boot means a
/// contended lock. The raw `Result` is returned rather than unwrapped so
/// a caller that polls for the release can retry instead of panicking.
fn try_single_run_service(
    generators_dir: &camino::Utf8Path,
    runs_dir: &camino::Utf8Path,
) -> Result<LocalService, service::ServiceError> {
    LocalService::with_generator_roots_policy_and_store_mode(
        vec![generators_dir.to_owned()],
        runs_dir.to_owned(),
        None,
        1,
        policy::DEFAULT_MAX_TRACKED_RUNS,
        service::RunStoreMode::Exclusive,
        service::ServiceDeploymentPolicy::default(),
    )
}

/// `try_single_run_service` for a test that expects the boot to succeed.
fn single_run_service(
    generators_dir: &camino::Utf8Path,
    runs_dir: &camino::Utf8Path,
) -> LocalService {
    try_single_run_service(generators_dir, runs_dir).expect("service should initialize")
}

/// Acquires the exclusive run store, waiting for a refused boot to release
/// it.
///
/// A dropped `AppState` frees the lock only when the last clone of the
/// service is gone, and a task that was already resident observes
/// cancellation asynchronously, so the release is waited for instead of
/// raced. The constructor is its own probe, so this asserts the real
/// precondition and still fails when the store is never released.
async fn acquire_store_after_release(
    generators: &camino::Utf8Path,
    runs: &camino::Utf8Path,
) -> LocalService {
    for _ in 0..200 {
        match try_single_run_service(generators, runs) {
            Ok(service) => return service,
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
        }
    }
    panic!("the refused boot must release the runs directory `{runs}`");
}

/// Removes the temp root on drop so a failed assertion cannot leak test
/// directories (E04).
struct TempGuard(camino::Utf8PathBuf);
impl Drop for TempGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(self.0.as_std_path());
    }
}

#[tokio::test]
async fn shutdown_gate_precedes_authentication() {
    // E05: draining must return 503 for unauthenticated mutating
    // requests, never 401, so shutdown timing does not leak credential
    // validity.
    use tower::ServiceExt as _;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("e05-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    let service = single_run_service(&generators, &runs);
    let state = Arc::new(test_state(
        service,
        runs.clone(),
        Some(sha256_bytes("secret")),
        shutdown.clone(),
    ));
    let config = ServerConfig {
        generators_dir: generators.clone(),
        providers_path: None,
        extra_generators_dirs: Vec::new(),
        runs_dir: runs.clone(),
        max_active_runs: 1,
        max_tracked_runs: policy::DEFAULT_MAX_TRACKED_RUNS,
        run_store_mode: service::RunStoreMode::Exclusive,
        cors_origins: Vec::new(),
        api_token: Some("secret".into()),
        max_request_bytes: None,
        max_artifact_bytes: None,
        max_artifact_response_bytes: None,
        max_artifact_entries: None,
        max_asset_bytes: None,
        max_total_steps: None,
    };
    let validated_cors = parse_cors_origins(&config.cors_origins).expect("test CORS should parse");
    let app = build_router(&state, &config, &validated_cors, None).expect("router should build");
    let request = axum::http::Request::builder()
        .method(Method::POST)
        .uri("/api/runs")
        .header("content-type", "application/json")
        .body(axum::body::Body::from("{}"))
        .expect("request should build");
    let response = app
        .clone()
        .oneshot(request)
        .await
        .expect("shutdown request should respond");
    assert_eq!(
        response.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "unauthenticated mutating request during drain must be 503, not 401"
    );
    let request = axum::http::Request::builder()
        .method(Method::POST)
        .uri("/api/runs")
        .header("content-type", "application/json")
        .header("authorization", "Bearer wrong")
        .body(axum::body::Body::from("{}"))
        .expect("request should build");
    let response = app
        .oneshot(request)
        .await
        .expect("shutdown request should respond");
    assert_eq!(
        response.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "wrong credential during drain must still be 503, not 401"
    );
}

#[tokio::test]
async fn shutdown_gate_covers_the_full_mutating_set() {
    // E05/Q3: every mutating route (start, fork, answer, confirm,
    // cancel, delete) must 503 during drain, including idempotent
    // replays that would otherwise report Ok without new work. Reads
    // stay admissible (never 503 for GET). The gate runs before auth
    // and handlers, so dummy ids still 503 without touching runs.
    use tower::ServiceExt as _;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("e05-gate-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    let service = single_run_service(&generators, &runs);
    let state = Arc::new(test_state(service, runs.clone(), None, shutdown.clone()));
    let config = boot_config(&generators, &runs);
    let validated_cors = parse_cors_origins(&config.cors_origins).expect("test CORS should parse");
    let app = build_router(&state, &config, &validated_cors, None).expect("router should build");
    // (method, uri, body) for every mutating route.
    let mutating = vec![
        (Method::POST, "/api/runs".to_string(), Some("{}")),
        (Method::POST, "/api/runs/x/fork".to_string(), Some("{}")),
        (
            Method::PUT,
            "/api/runs/x/questions/q".to_string(),
            Some(r#"{"values":{}}"#),
        ),
        (
            Method::PUT,
            "/api/runs/x/confirmations/c".to_string(),
            Some(r#"{"decision":"approve"}"#),
        ),
        (Method::POST, "/api/runs/x:cancel".to_string(), None),
        (Method::DELETE, "/api/runs/x".to_string(), None),
    ];
    for (method, uri, body) in mutating {
        let mut builder = axum::http::Request::builder()
            .method(method.clone())
            .uri(&uri);
        if body.is_some() {
            builder = builder.header("content-type", "application/json");
        }
        let request = builder
            .body(axum::body::Body::from(body.unwrap_or_default()))
            .expect("request should build");
        let response = app
            .clone()
            .oneshot(request)
            .await
            .expect("drain request should respond");
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "{method} {uri} must 503 during drain"
        );
    }
    // Reads stay admissible: GET is never gated to 503 (the run may
    // 404, but the gate must not convert it to 503).
    let request = axum::http::Request::builder()
        .method(Method::GET)
        .uri("/api/runs/x")
        .body(axum::body::Body::empty())
        .expect("request should build");
    let response = app
        .oneshot(request)
        .await
        .expect("read during drain should respond");
    assert_ne!(
        response.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "reads must stay admissible during drain"
    );
}

#[test]
fn cors_rejects_path_query_and_non_http_origins() {
    // E04: semantic validation beyond header syntax.
    for bad in [
        "https://example.com/evil",
        "https://example.com?q=1",
        "https://example.com#x",
        "ftp://example.com",
        "example.com",
        "https://",
        "https://evil@example.com",
        "https://example.com:abc",
        "https://[::1",
        "HTTPS://EXAMPLE.COM/EVIL",
    ] {
        assert!(
            parse_cors_origins(&[bad.to_string()]).is_err(),
            "must reject {bad}"
        );
    }
    // Without the server-cors feature every configured origin is
    // refused (the layer cannot be built); with it, well-formed
    // origins parse and only malformed ones fail.
    #[cfg(not(feature = "server-cors"))]
    assert!(
        parse_cors_origins(&["https://example.com:8080".to_string()])
            .expect_err("origins must be refused without the server-cors feature")
            .contains("server-cors"),
        "refusal must name the disabled feature"
    );
    #[cfg(feature = "server-cors")]
    assert!(parse_cors_origins(&["https://example.com:8080".to_string()]).is_ok());
    // Uppercase scheme/host parses (case-insensitive) and duplicates
    // collapse after normalization so the layer holds each origin once
    // (E04).
    #[cfg(feature = "server-cors")]
    assert!(parse_cors_origins(&["HTTPS://EXAMPLE.COM".to_string()]).is_ok());
    #[cfg(feature = "server-cors")]
    assert_eq!(
        parse_cors_origins(&[
            "https://example.com".to_string(),
            "https://example.com".to_string()
        ])
        .expect("duplicates should collapse")
        .len(),
        1
    );
    #[cfg(feature = "server-cors")]
    assert_eq!(
        parse_cors_origins(&[
            "HTTPS://EXAMPLE.COM".to_string(),
            "https://example.com".to_string(),
            "https://example.com:8080".to_string(),
        ])
        .expect("case-duplicates should collapse")
        .len(),
        2
    );
}

#[test]
#[cfg(feature = "server-cors")]
fn cors_errors_redact_origin_values() {
    // Startup refusals must never echo configured origin material
    // (credentials, paths, query tokens, or header bytes) nor the
    // header parser detail; each refusal stays a static category.
    let cases: &[(&str, &str, &[&str])] = &[
        (
            "https://sentinel-user:sentinel-pass-9f3k@example.com",
            "userinfo is not allowed",
            &["sentinel-user", "sentinel-pass-9f3k"],
        ),
        (
            "https://example.com/sentinel-path-abc123",
            "path, query, fragment",
            &["sentinel-path-abc123"],
        ),
        (
            "https://example.com?token=sentinel-query-token-xyz789",
            "path, query, fragment",
            &["sentinel-query-token-xyz789"],
        ),
        (
            "https://example.com#sentinel-fragment-qrs456",
            "path, query, fragment",
            &["sentinel-fragment-qrs456"],
        ),
        (
            "https://example.com/sentinel-header-abc\n",
            "invalid header syntax",
            &["sentinel-header-abc"],
        ),
        (
            "ftp://sentinel-scheme-abc.example.com",
            "unsupported scheme",
            &["sentinel-scheme-abc"],
        ),
        (
            "https://[::1sentinel-ipv6-xyz",
            "malformed IPv6 literal",
            &["sentinel-ipv6-xyz"],
        ),
        (
            "https://example.com:sentinel-port-abc",
            "port must be numeric",
            &["sentinel-port-abc"],
        ),
    ];
    for (origin, category, sentinels) in cases {
        let error = parse_cors_origins(&[(*origin).to_string()])
            .expect_err("sentinel origin must be refused");
        assert!(
            error.contains(category),
            "safe category `{category}` must remain for {origin:?}: {error}"
        );
        assert!(
            error.starts_with("invalid CORS origin:"),
            "refusal must stay a static category: {error}"
        );
        assert!(
            !error.contains(origin),
            "refusal must not echo the configured origin: {error}"
        );
        for sentinel in *sentinels {
            assert!(
                !error.contains(sentinel),
                "refusal must not leak `{sentinel}`: {error}"
            );
        }
    }
}

#[tokio::test]
async fn resident_task_panic_fails_shutdown() {
    // E05: a panicking resident task must fail shutdown as an error,
    // never vanish as a clean success.
    let handle = tokio::spawn(async {
        panic!("resident task panic");
        #[allow(unreachable_code)]
        Ok::<(), service::ServiceError>(())
    });
    let mut tasks = ResidentTasks {
        handles: vec![handle],
        abort_handles: vec![],
        waiters: tokio::task::JoinSet::new(),
        service: None,
        otlp_handle: None,
        otlp_abort: None,
    };
    let error = tasks
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .expect_err("a panicking task must fail shutdown");
    assert!(
        error.to_string().contains("resident task failed"),
        "the panic must propagate: {error}"
    );
}

#[derive(Clone)]
struct ShutdownCapturedLogs(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for ShutdownCapturedLogs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("log buffer should not be poisoned")
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for ShutdownCapturedLogs {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[tokio::test]
// Holding the log-capture lock across awaits is the serialization
// mechanism itself; see error::log_capture_lock.
#[allow(clippy::await_holding_lock)]
async fn resident_gc_shutdown_boundary_redacts_path_bearing_errors() {
    // Outer shutdown boundary: a path-bearing retention-GC failure must
    // not leak through protected logs or returned shutdown diagnostics,
    // while still failing shutdown with a static category. Drives the
    // production shutdown helper with auto-GC enabled and a sentinel GC
    // error so the real `ResidentTasks::shutdown` boundary is exercised.
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("gc-shutdown-redact-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let service = single_run_service(&generators, &runs);
    let shutdown = CancellationToken::new();
    // Auto-GC enabled: the real resident set (queued resumer plus
    // retention GC) starts here; the sentinel below rides the same
    // shutdown join as a stand-in for an exhausted path-bearing GC pass.
    let mut tasks = ResidentTasks::start(&service, &shutdown, true);
    assert!(
        tasks.handles.len() >= 2,
        "auto-GC must start resident tasks: {}",
        tasks.handles.len()
    );
    let sentinel = "SENTINEL_UNTRUSTED_GC_PATH_9f3a";
    let detail = format!(
        "cannot scan {}/{sentinel}: permission denied",
        runs.as_str()
    );
    let detail_for_task = detail.clone();
    let sentinel_handle = tokio::spawn(async move {
        Err::<(), service::ServiceError>(service::ServiceError::Invalid(detail_for_task))
    });
    tasks.abort_handles.push(sentinel_handle.abort_handle());
    tasks.handles.push(sentinel_handle);
    // Converge like production: the shared token is already cancelled
    // before the resident join, so healthy residents (including the real
    // GC sweep) exit cleanly and only the sentinel fails.
    shutdown.cancel();
    let buffer = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .without_time()
        .with_writer(ShutdownCapturedLogs(std::sync::Arc::clone(&buffer)))
        .finish();
    let _capture_guard = crate::server::error::log_capture_lock();
    let _subscriber_guard = tracing::subscriber::set_default(subscriber);
    tracing::callsite::rebuild_interest_cache();
    let outcome = settle_shutdown_with_deadline(
        tasks,
        std::time::Duration::from_secs(5),
        std::time::Duration::from_secs(30),
        async { Ok::<(), anyhow::Error>(()) },
    )
    .await;
    drop(_subscriber_guard);
    tracing::callsite::rebuild_interest_cache();
    drop(_capture_guard);
    let logs = String::from_utf8(
        buffer
            .lock()
            .expect("log buffer should not be poisoned")
            .clone(),
    )
    .expect("log output should be UTF-8");
    let error = outcome.expect_err("a GC task failure must still fail shutdown");
    let rendered = error.to_string();
    // Failure detection with a useful static category.
    assert!(
        rendered.contains("resident task ended with an error"),
        "shutdown must keep the static failure category: {rendered}"
    );
    assert!(
        logs.contains("resident_task_failed")
            && logs.contains("shutdown_resident_task")
            && logs.contains("task_id=")
            && logs.contains("invalid")
            && logs.contains("resident task ended with an error"),
        "shutdown logs must keep the static category: {logs}"
    );
    // The path-bearing detail must appear in neither surface.
    assert!(
        !rendered.contains(sentinel),
        "path-bearing GC error leaked into shutdown error: {rendered}"
    );
    assert!(
        !rendered.contains(runs.as_str()),
        "private runs path leaked into shutdown error: {rendered}"
    );
    assert!(
        !logs.contains(sentinel),
        "path-bearing GC error leaked into shutdown logs: {logs}"
    );
    assert!(
        !logs.contains(runs.as_str()),
        "private runs path leaked into shutdown logs: {logs}"
    );
}

#[tokio::test(start_paused = true)]
async fn resident_and_otlp_tasks_obey_grace_concurrently() {
    async fn finish_later() {
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    }
    // Short/zero grace aborts all three together; long grace permits work
    // beyond the former fixed five seconds to finish without an error.
    for grace_secs in [0, 1, 30] {
        let handles: Vec<_> = (0..2)
            .map(|_| {
                tokio::spawn(async {
                    finish_later().await;
                    Ok::<(), service::ServiceError>(())
                })
            })
            .collect();
        let abort_handles = handles.iter().map(|h| h.abort_handle()).collect();
        let mut tasks = ResidentTasks {
            handles,
            abort_handles,
            waiters: tokio::task::JoinSet::new(),
            service: None,
            otlp_handle: None,
            otlp_abort: None,
        };
        tasks.spawn_otlp(finish_later());
        let started = tokio::time::Instant::now();
        let result = tasks
            .shutdown(std::time::Duration::from_secs(grace_secs))
            .await;
        if grace_secs < 10 {
            let error = result.unwrap_err().to_string();
            assert!(error.contains("3 resident tasks failed"), "{error}");
            assert!(
                error.contains("resident task exceeded the shutdown grace period"),
                "{error}"
            );
            assert!(
                error.contains("OTLP exporter exceeded the shutdown grace period"),
                "{error}"
            );
        } else {
            result.expect("long grace permits all tasks to complete");
        }
        assert_eq!(
            started.elapsed(),
            std::time::Duration::from_secs(grace_secs.min(10))
        );
        assert!(tasks.abort_handles.iter().all(|h| h.is_finished()));
        assert!(tasks.otlp_abort.as_ref().unwrap().is_finished());
        assert!(tasks.waiters.is_empty());
    }
}

#[tokio::test]
async fn abort_path_releases_engine_tasks_and_the_store_lock() {
    // E05: aborting the serve future must not strand per-run engine
    // tasks holding service clones and the run-store lock: after
    // abort-all plus drop, the same directory rebuilds cleanly.
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("e05-abort-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(generators.join("slow")).expect("slow generator dir");
    std::fs::write(
            generators.join("slow/qcg.toml"),
            r#"
[generator]
id = "slow"
name = "Slow"
version = "0.1.0"

[permissions]
fs_read = []
fs_write = []
network = []
side_effects_scope = "invocation"
side_effects = "allowed"
commands = [{ bin = "sh", args = ["-c", "sleep 30"], purpose = "abort test", isolation = "trusted_host" }]


[permissions.containers]
enabled = false
[[flow]]
id = "sleep"
type = "command"
[flow.params]
command = ["sh", "-c", "sleep 30"]"#,
        )
        .expect("slow manifest");
    let service = single_run_service(&generators, &runs);
    let run_id = service
        .start_run(api::StartRun {
            generator_id: "slow".into(),
            inputs: Default::default(),
            ..Default::default()
        })
        .await
        .expect("slow run should start");
    // Wait until the engine task is live (not merely registered).
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let live = service
                .snapshot(run_id.clone())
                .await
                .is_ok_and(|snapshot| snapshot.state == api::RunStatus::Running);
            if live {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the engine task should go live");
    service.abort_all_engine_tasks();
    drop(service);
    // Cancellation and task-drop cleanup are asynchronous; bounded
    // constructor polling separates delayed release from a retained lock.
    let _reacquired = acquire_store_after_release(&generators, &runs).await;
}

#[tokio::test]
async fn aborted_serve_future_releases_the_store_lock() {
    // E05: aborting `serve_with_listener` itself (not graceful
    // shutdown) must still free the run-store lock via drop cleanup,
    // so an embedding host can rebuild on the same directory.
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("e05-serve-abort-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener should bind");
    let addr = listener
        .local_addr()
        .expect("listener should have an address");
    let config = ServerConfig {
        generators_dir: generators.clone(),
        providers_path: None,
        extra_generators_dirs: Vec::new(),
        runs_dir: runs.clone(),
        max_active_runs: 1,
        max_tracked_runs: policy::DEFAULT_MAX_TRACKED_RUNS,
        run_store_mode: service::RunStoreMode::Exclusive,
        cors_origins: Vec::new(),
        api_token: None,
        max_request_bytes: None,
        max_artifact_bytes: None,
        max_artifact_response_bytes: None,
        max_artifact_entries: None,
        max_asset_bytes: None,
        max_total_steps: None,
    };
    let server = tokio::spawn(serve_with_listener(config, listener));
    // Wait until the listener accepts: the serve future owns the
    // service (and its store lock) from here on. The probe uses
    // `Connection: close` and drains to EOF so no idle keep-alive
    // connection of ours pins the service after the abort below.
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        loop {
            if let Ok(mut stream) = tokio::net::TcpStream::connect(addr).await {
                let _ = stream
                    .write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                    .await;
                let mut body = Vec::new();
                if stream.read_to_end(&mut body).await.is_ok() && !body.is_empty() {
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the server should start listening");
    server.abort();
    let _ = server.await;
    // The abort drops every service clone synchronously with task
    // teardown except detached HTTP connection tasks, which release
    // theirs as they observe EOF. Poll for the reacquire so a still
    // draining probe connection cannot flake the assertion, while a
    // genuine leak still fails loudly at the deadline (E05).
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            match try_single_run_service(&generators, &runs) {
                Ok(_) => break,
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
            }
        }
    })
    .await
    .expect("the run-store lock must be reacquirable after aborting serve");
}

#[tokio::test]
async fn dropped_resident_tasks_abort_wedged_loops() {
    // E05: dropping the task owner (panic/abort path) must not leak a
    // detached maintenance loop: every owned handle is aborted.
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        std::future::pending::<()>().await;
        let _ = done_tx.send(());
        Ok::<(), service::ServiceError>(())
    });
    let abort = handle.abort_handle();
    {
        let _tasks = ResidentTasks {
            handles: vec![handle],
            abort_handles: vec![abort],
            waiters: tokio::task::JoinSet::new(),
            service: None,
            otlp_handle: None,
            otlp_abort: None,
        };
        // Drop aborts the wedged loop here.
    }
    assert!(
        done_rx.await.is_err(),
        "the wedged loop must be aborted on drop, not detached"
    );
}

#[tokio::test(start_paused = true)]
async fn abort_handles_survive_graceful_drain() {
    // The outer deadline wins over a longer per-task grace, even after
    // handles have moved into waiters. Drop must abort both task types.
    let handle = tokio::spawn(async {
        std::future::pending::<()>().await;
        Ok::<(), service::ServiceError>(())
    });
    let abort = handle.abort_handle();
    let mut tasks = ResidentTasks {
        handles: vec![handle],
        abort_handles: vec![abort.clone()],
        waiters: tokio::task::JoinSet::new(),
        service: None,
        otlp_handle: None,
        otlp_abort: None,
    };
    tasks.spawn_otlp(std::future::pending());
    let otlp_abort = tasks.otlp_abort.clone().unwrap();
    let started = tokio::time::Instant::now();
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(1), async move {
        tasks.shutdown(std::time::Duration::from_secs(30)).await
    })
    .await;
    assert!(outcome.is_err(), "the outer deadline must win");
    assert_eq!(started.elapsed(), std::time::Duration::from_secs(1));
    tokio::task::yield_now().await;
    assert!(abort.is_finished(), "resident task must not detach");
    assert!(otlp_abort.is_finished(), "OTLP exporter must not detach");
}

#[tokio::test]
async fn h04_graceful_join_keeps_guard_until_both_sides_done() {
    // H04-01/H04-02: oneshot gates make each side finish in the named
    // order; between the two completions the coordinator probes the run
    // store and requires the guard to still hold its lock. Both orders
    // go through the production `settle_shutdown_with_deadline` helper,
    // which owns `tasks` and its disarm, so a regression in the
    // production ordering fails this test.
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("h04-graceful-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir");
    for order in ["resident-first", "run-first"] {
        // Fresh service per iteration: once cloned into the guard, the
        // local is dropped so the guard is the only store-lock holder.
        let service = single_run_service(&generators, &runs);
        let (resident_release_tx, resident_release_rx) = tokio::sync::oneshot::channel::<()>();
        let (run_release_tx, run_release_rx) = tokio::sync::oneshot::channel::<()>();
        let (resident_done_tx, resident_done_rx) = tokio::sync::oneshot::channel::<()>();
        let (run_done_tx, run_done_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            resident_release_rx
                .await
                .expect("resident release gate must not be dropped");
            let _ = resident_done_tx.send(());
            Ok::<(), service::ServiceError>(())
        });
        let abort = handle.abort_handle();
        let tasks = ResidentTasks {
            handles: vec![handle],
            abort_handles: vec![abort],
            waiters: tokio::task::JoinSet::new(),
            service: Some(service.clone()),
            otlp_handle: None,
            otlp_abort: None,
        };
        drop(service);

        let fake_run_settlement = async {
            run_release_rx
                .await
                .expect("run release gate must not be dropped");
            run_done_tx
                .send(())
                .expect("run completion must be observed");
            Ok::<(), anyhow::Error>(())
        };
        let coordinator = async {
            if order == "resident-first" {
                resident_release_tx
                    .send(())
                    .expect("resident task must be waiting for release");
                resident_done_rx
                    .await
                    .expect("resident side must finish first");
                assert!(
                    try_single_run_service(&generators, &runs).is_err(),
                    "H04 ({order}): the guard must still hold the run-store lock between completions"
                );
                run_release_tx
                    .send(())
                    .expect("run settlement must be waiting for release");
                run_done_rx
                    .await
                    .expect("run side must finish after the guard release");
            } else {
                run_release_tx
                    .send(())
                    .expect("run settlement must be waiting for release");
                run_done_rx.await.expect("run side must finish first");
                assert!(
                    try_single_run_service(&generators, &runs).is_err(),
                    "H04 ({order}): the guard must still hold the run-store lock between completions"
                );
                resident_release_tx
                    .send(())
                    .expect("resident task must be waiting for release");
                resident_done_rx
                    .await
                    .expect("resident side must finish after the guard release");
            }
        };
        let (result, ()) = tokio::join!(
            settle_shutdown_with_deadline(
                tasks,
                std::time::Duration::from_secs(5),
                std::time::Duration::from_secs(5),
                fake_run_settlement,
            ),
            coordinator
        );
        result.expect("the shared helper must finish before its deadline");
        // The helper disarmed and dropped its `tasks`, so the guard can
        // no longer hold the run-store lock: a later boot reacquires it.
        drop(acquire_store_after_release(&generators, &runs).await);
    }
    // Graceful drain (join + disarm + dropping the last service clone)
    // must leave the run-store lock reacquirable for a later boot (F01).
    acquire_store_after_release(&generators, &runs).await;
}

#[tokio::test]
async fn h04_abort_path_still_armed_without_disarm() {
    // H04-03: the abort path (outer deadline, serve abort) never disarms,
    // so Drop must still fire forced recovery. Assert the guard stays
    // armed when shutdown is abandoned mid-wait and that Drop aborts
    // resident handles.
    let handle = tokio::spawn(async move {
        std::future::pending::<()>().await;
        Ok::<(), service::ServiceError>(())
    });
    let abort = handle.abort_handle();
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("h04-abort-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir");
    let service = single_run_service(&generators, &runs);
    {
        let _tasks = ResidentTasks {
            handles: vec![handle],
            abort_handles: vec![abort.clone()],
            waiters: tokio::task::JoinSet::new(),
            service: Some(service.clone()),
            otlp_handle: None,
            otlp_abort: None,
        };
        // Drop without disarm = abort path.
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        abort.is_finished(),
        "H04-03: abort-path Drop must still force recovery"
    );
    drop(service);
}

#[tokio::test]
async fn wedged_shutdown_surfaces_an_error_through_the_deadline_path() {
    // E05: a wedged resident task plus a never-settling run future must
    // surface an error through the shared helper's outer deadline instead
    // of reporting clean success. Production and this test run the same
    // join/disarm/timeout sequence; only the run future is replaced.
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("e05-deadline-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(generators.join("slow")).expect("slow generator dir");
    std::fs::write(
            generators.join("slow/qcg.toml"),
            r#"
[generator]
id = "slow"
name = "Slow"
version = "0.1.0"

[permissions]
fs_read = []
fs_write = []
network = []
side_effects_scope = "invocation"
side_effects = "allowed"
commands = [{ bin = "sh", args = ["-c", "sleep 30"], purpose = "deadline test", isolation = "trusted_host" }]


[permissions.containers]
enabled = false
[[flow]]
id = "sleep"
type = "command"
[flow.params]
command = ["sh", "-c", "sleep 30"]"#,
        )
        .expect("slow manifest");
    let service = single_run_service(&generators, &runs);
    let run_id = service
        .start_run(api::StartRun {
            generator_id: "slow".into(),
            inputs: Default::default(),
            ..Default::default()
        })
        .await
        .expect("slow run should start");
    // Wait until the engine task is live.
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if service
                .snapshot(run_id.clone())
                .await
                .is_ok_and(|snapshot| snapshot.state == api::RunStatus::Running)
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the engine task should go live");
    // A wedged resident task that never exits on its own.
    let wedged = tokio::spawn(async move {
        std::future::pending::<()>().await;
        Ok::<(), service::ServiceError>(())
    });
    let wedged_abort = wedged.abort_handle();
    let tasks = ResidentTasks {
        handles: vec![wedged],
        abort_handles: vec![wedged_abort.clone()],
        waiters: tokio::task::JoinSet::new(),
        service: Some(service.clone()),
        otlp_handle: None,
        otlp_abort: None,
    };
    service.mark_shutting_down();
    // The outer deadline from serve (short for the test) covers both
    // resident join time and run convergence: a wedged task plus a
    // never-settling run cannot fit in 200 ms, so the timeout path must
    // surface an error instead of clean success (E05).
    let outcome = settle_shutdown_with_deadline(
        tasks,
        std::time::Duration::from_secs(5),
        std::time::Duration::from_millis(200),
        std::future::pending::<Result<()>>(),
    )
    .await;
    let error = outcome.expect_err("a wedged shutdown must surface an error, not clean success");
    assert!(
        error.downcast_ref::<ShutdownDeadline>().is_some(),
        "the shared helper must report a deadline failure: {error}"
    );
    assert!(
        error.to_string().contains("deadline"),
        "the error must name the deadline: {error}"
    );
    tokio::task::yield_now().await;
    assert!(
        wedged_abort.is_finished(),
        "the deadline path must abort residents, not detach them"
    );
    let _ = std::fs::remove_dir_all(&root);
}

// Async-aware mutex: tests mutate process-global environment, so the
// guard is held across awaits by design and must not block the executor.
static BOOT_ENV_GUARD: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn boot_config(generators: &camino::Utf8PathBuf, runs: &camino::Utf8PathBuf) -> ServerConfig {
    ServerConfig {
        generators_dir: generators.clone(),
        providers_path: None,
        extra_generators_dirs: Vec::new(),
        runs_dir: runs.clone(),
        max_active_runs: 1,
        max_tracked_runs: policy::DEFAULT_MAX_TRACKED_RUNS,
        run_store_mode: service::RunStoreMode::Exclusive,
        cors_origins: Vec::new(),
        api_token: None,
        max_request_bytes: None,
        max_artifact_bytes: None,
        max_artifact_response_bytes: None,
        max_artifact_entries: None,
        max_asset_bytes: None,
        max_total_steps: None,
    }
}

#[tokio::test]
async fn container_timeout_env_is_resolved_once_and_fail_closed() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::container_timeout_env_is_resolved_once_and_fail_closed",
    ) {
        return;
    }
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("container-policy-{}", uuid::Uuid::now_v7()));
    let config = boot_config(&root.join("generators"), &root.join("runs"));
    // SAFETY: this test runs alone in a subprocess under the boot guard.
    unsafe {
        for name in policy::ContainerTimeouts::ENV_NAMES {
            std::env::remove_var(name);
        }
    }
    assert_eq!(
        resolve_server_policy(&config).unwrap().container_timeouts,
        policy::ContainerTimeouts::default()
    );
    // SAFETY: same isolated subprocess as above.
    unsafe {
        for (index, name) in policy::ContainerTimeouts::ENV_NAMES.iter().enumerate() {
            std::env::set_var(name, (index + 1).to_string());
        }
    }
    let frozen = resolve_server_policy(&config).unwrap();
    assert_eq!(
        frozen.container_timeouts,
        policy::ContainerTimeouts::from_seconds([1, 2, 3, 4, 5]).unwrap()
    );
    for name in policy::ContainerTimeouts::ENV_NAMES {
        for value in ["bad", "0", "3601", "18446744073709551616"] {
            // SAFETY: same isolated subprocess as above.
            unsafe {
                std::env::set_var(name, value);
            }
            let error = resolve_server_policy(&config).unwrap_err();
            assert!(error.contains(name), "{error}");
            assert_eq!(
                frozen.container_timeouts,
                policy::ContainerTimeouts::from_seconds([1, 2, 3, 4, 5]).unwrap()
            );
        }
        // SAFETY: same isolated subprocess as above.
        unsafe {
            std::env::remove_var(name);
        }
    }
    assert!(!root.exists(), "resolution must precede filesystem work");
}

#[tokio::test]
async fn rate_limit_env_knobs_are_resolved_strictly() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::rate_limit_env_knobs_are_resolved_strictly",
    ) {
        return;
    }
    // E04: rate limit knobs are fail-closed. Zero, garbage, fractional,
    // negative, and empty values refuse boot, and so does a burst without
    // an rps; valid values freeze into the resolved policy.
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("e04-rate-limit-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let config = boot_config(&generators, &runs);
    let unset = |variable: &str| {
        // SAFETY: the guard serializes environment mutation across tests.
        unsafe {
            std::env::remove_var(variable);
        }
    };
    let set = |variable: &str, value: &str| {
        // SAFETY: the guard serializes environment mutation across tests.
        unsafe {
            std::env::set_var(variable, value);
        }
    };
    unset("RATE_LIMIT_RPS");
    unset("RATE_LIMIT_BURST");
    assert_eq!(
        resolve_server_policy(&config)
            .expect("unset rate limit should resolve")
            .rate_limit,
        None,
        "an unset rps must leave the server unthrottled"
    );
    for (rps, burst, part) in [
        (Some("0"), None, "RATE_LIMIT_RPS"),
        (Some("fast"), None, "RATE_LIMIT_RPS"),
        (Some(""), None, "RATE_LIMIT_RPS"),
        (Some("-1"), None, "RATE_LIMIT_RPS"),
        (Some("1.5"), None, "RATE_LIMIT_RPS"),
        (Some("10"), Some("0"), "RATE_LIMIT_BURST"),
        (Some("10"), Some("many"), "RATE_LIMIT_BURST"),
        (Some("10"), Some(""), "RATE_LIMIT_BURST"),
        (None, Some("5"), "RATE_LIMIT_RPS"),
    ] {
        match rps {
            Some(value) => set("RATE_LIMIT_RPS", value),
            None => unset("RATE_LIMIT_RPS"),
        }
        match burst {
            Some(value) => set("RATE_LIMIT_BURST", value),
            None => unset("RATE_LIMIT_BURST"),
        }
        let error =
            resolve_server_policy(&config).expect_err("invalid rate limit env must refuse boot");
        assert!(
            error.contains("rate limit") && error.contains(part),
            "refusal must name {part}: {error}"
        );
    }
    // A companion knob without RATE_LIMIT_RPS is refused whatever its own
    // value: an invalid one names itself, a valid one names the missing rps.
    for (name, value, part) in [
        (
            "RATE_LIMIT_MAX_IDENTITIES",
            "many",
            "RATE_LIMIT_MAX_IDENTITIES",
        ),
        ("RATE_LIMIT_OVERFLOW", "sometimes", "RATE_LIMIT_OVERFLOW"),
        (
            "RATE_LIMIT_IDENTITY_HEADER",
            "authorization",
            "RATE_LIMIT_IDENTITY_HEADER",
        ),
        ("RATE_LIMIT_MAX_IDENTITIES", "64", "RATE_LIMIT_RPS"),
        ("RATE_LIMIT_OVERFLOW", "reject", "RATE_LIMIT_RPS"),
        (
            "RATE_LIMIT_IDENTITY_HEADER",
            "x-client-id",
            "RATE_LIMIT_RPS",
        ),
    ] {
        unset("RATE_LIMIT_RPS");
        unset("RATE_LIMIT_BURST");
        unset("RATE_LIMIT_IDENTITY_HEADER");
        unset("RATE_LIMIT_MAX_IDENTITIES");
        unset("RATE_LIMIT_OVERFLOW");
        set(name, value);
        let error = resolve_server_policy(&config)
            .expect_err("a companion knob without RATE_LIMIT_RPS must refuse boot");
        assert!(
            error.contains("rate limit") && error.contains(part),
            "refusal must name {part}: {error}"
        );
    }
    unset("RATE_LIMIT_IDENTITY_HEADER");
    unset("RATE_LIMIT_MAX_IDENTITIES");
    unset("RATE_LIMIT_OVERFLOW");
    set("RATE_LIMIT_RPS", "10");
    unset("RATE_LIMIT_BURST");
    assert_eq!(
        resolve_server_policy(&config)
            .expect("a positive rps should resolve")
            .rate_limit,
        Some(RateLimitPolicy {
            rps: 10,
            burst: 10,
            trusted_identity_header: None,
            max_identities: policy::DEFAULT_RATE_LIMIT_MAX_IDENTITIES,
            overflow: RateLimitOverflow::FoldAnonymous,
        }),
        "an unset burst must default to the rps value"
    );
    set("RATE_LIMIT_BURST", "25");
    assert_eq!(
        resolve_server_policy(&config)
            .expect("a positive burst should resolve")
            .rate_limit,
        Some(RateLimitPolicy {
            rps: 10,
            burst: 25,
            trusted_identity_header: None,
            max_identities: policy::DEFAULT_RATE_LIMIT_MAX_IDENTITIES,
            overflow: RateLimitOverflow::FoldAnonymous,
        })
    );
    // Identity capacity and overflow default to the bounded fold policy.
    unset("RATE_LIMIT_MAX_IDENTITIES");
    unset("RATE_LIMIT_OVERFLOW");
    let resolved = resolve_server_policy(&config).expect("defaults should resolve");
    let limited = resolved.rate_limit.expect("rate limit should resolve");
    assert_eq!(
        limited.max_identities,
        policy::DEFAULT_RATE_LIMIT_MAX_IDENTITIES
    );
    assert_eq!(limited.overflow, RateLimitOverflow::FoldAnonymous);
    // Out-of-range budgets and unknown overflow modes refuse boot.
    for bad in [
        "0",
        "fast",
        "",
        "-1",
        "1.5",
        "65537",
        "99999999999999999999",
    ] {
        set("RATE_LIMIT_MAX_IDENTITIES", bad);
        let error =
            resolve_server_policy(&config).expect_err("invalid identity budget must refuse boot");
        assert!(
            error.contains("RATE_LIMIT_MAX_IDENTITIES"),
            "refusal must name the budget: {error}"
        );
    }
    unset("RATE_LIMIT_MAX_IDENTITIES");
    set("RATE_LIMIT_OVERFLOW", "evict");
    let error = resolve_server_policy(&config).expect_err("unknown overflow must refuse boot");
    assert!(error.contains("RATE_LIMIT_OVERFLOW"), "{error}");
    // A nondefault budget with explicit reject resolves.
    set("RATE_LIMIT_MAX_IDENTITIES", "2");
    set("RATE_LIMIT_OVERFLOW", "reject");
    // The trusted identity header must be a name HTTP can carry, since the
    // limiter looks it up on real requests.
    for (value, expected) in [("X-Client-Id", "x-client-id"), ("x_trace", "x_trace")] {
        set("RATE_LIMIT_IDENTITY_HEADER", value);
        let resolved = resolve_server_policy(&config).expect("a usable header name should resolve");
        assert_eq!(
            resolved
                .rate_limit
                .expect("rate limit should resolve")
                .trusted_identity_header
                .as_deref(),
            Some(expected)
        );
    }
    for value in ["authorization", "", "x y", "x:y", "x,y", "x(client-id)"] {
        set("RATE_LIMIT_IDENTITY_HEADER", value);
        let error = resolve_server_policy(&config)
            .expect_err("an unusable identity header must refuse boot");
        assert!(
            error.contains("RATE_LIMIT_IDENTITY_HEADER"),
            "refusal must name the header: {error}"
        );
    }
    unset("RATE_LIMIT_IDENTITY_HEADER");
    let resolved = resolve_server_policy(&config).expect("valid capacity knobs should resolve");
    let limited = resolved.rate_limit.expect("rate limit should resolve");
    assert_eq!(limited.max_identities, 2);
    assert_eq!(limited.overflow, RateLimitOverflow::RejectNew);
    unset("RATE_LIMIT_RPS");
    unset("RATE_LIMIT_BURST");
    unset("RATE_LIMIT_MAX_IDENTITIES");
    unset("RATE_LIMIT_OVERFLOW");
}

#[tokio::test]
async fn metrics_cardinality_env_knobs_are_resolved_strictly() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::metrics_cardinality_env_knobs_are_resolved_strictly",
    ) {
        return;
    }
    // E04: metrics cardinality knobs are fail-closed. Zero, garbage,
    // out-of-range, and malformed pin lists refuse boot; valid values
    // freeze into the resolved policy with deterministic pin order.
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("e04-metrics-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let config = boot_config(&generators, &runs);
    let unset = |variable: &str| {
        // SAFETY: the guard serializes environment mutation across tests.
        unsafe {
            std::env::remove_var(variable);
        }
    };
    let set = |variable: &str, value: &str| {
        // SAFETY: the guard serializes environment mutation across tests.
        unsafe {
            std::env::set_var(variable, value);
        }
    };
    unset("METRICS_GENERATOR_LIMIT");
    unset("METRICS_PINNED_GENERATORS");
    let resolved = resolve_server_policy(&config).expect("unset metrics knobs should resolve");
    assert_eq!(
        resolved.metrics_policy.generator_limit,
        policy::DEFAULT_METRICS_GENERATOR_LIMIT
    );
    assert!(resolved.metrics_policy.pinned_generators.is_empty());
    for bad in ["0", "fast", "", "-1", "1.5", "257", "99999999999999999999"] {
        set("METRICS_GENERATOR_LIMIT", bad);
        let error =
            resolve_server_policy(&config).expect_err("invalid metrics budget must refuse boot");
        assert!(
            error.contains("METRICS_GENERATOR_LIMIT"),
            "refusal must name the budget: {error}"
        );
    }
    unset("METRICS_GENERATOR_LIMIT");
    for bad in ["a,,b", ",", "a, ,b", " "] {
        // " " trims to empty and means unset, so it resolves; the rest
        // must refuse. Handle the whitespace-only case explicitly.
        if bad.trim().is_empty() {
            set("METRICS_PINNED_GENERATORS", bad);
            assert!(
                resolve_server_policy(&config)
                    .expect("whitespace-only pins should resolve empty")
                    .metrics_policy
                    .pinned_generators
                    .is_empty()
            );
            continue;
        }
        set("METRICS_PINNED_GENERATORS", bad);
        let error =
            resolve_server_policy(&config).expect_err("malformed pin list must refuse boot");
        assert!(
            error.contains("METRICS_PINNED_GENERATORS"),
            "refusal must name the pin list: {error}"
        );
    }
    // Too many pins refuse boot.
    let many = (0..65)
        .map(|i| format!("gen-{i}"))
        .collect::<Vec<_>>()
        .join(",");
    set("METRICS_PINNED_GENERATORS", &many);
    let error = resolve_server_policy(&config).expect_err("oversized pin list must refuse boot");
    assert!(error.contains("METRICS_PINNED_GENERATORS"), "{error}");
    // A nondefault budget with pins resolves and pins sort
    // deterministically.
    set("METRICS_GENERATOR_LIMIT", "2");
    set("METRICS_PINNED_GENERATORS", "b,a,b");
    let resolved = resolve_server_policy(&config).expect("valid metrics knobs should resolve");
    assert_eq!(resolved.metrics_policy.generator_limit, 2);
    assert_eq!(
        resolved.metrics_policy.pinned_generators,
        vec!["a".to_string(), "b".to_string()]
    );
    unset("METRICS_GENERATOR_LIMIT");
    unset("METRICS_PINNED_GENERATORS");
}

#[test]
fn oauth_public_origin_accepts_only_strict_https_origins() {
    for (value, expected) in [
        ("https://qcg.example.com", "https://qcg.example.com"),
        ("https://qcg.example.com/", "https://qcg.example.com"),
        (
            "https://qcg.example.com:8443",
            "https://qcg.example.com:8443",
        ),
        ("https://QCG.example.com", "https://qcg.example.com"),
    ] {
        assert_eq!(parse_oauth_public_origin(value).as_deref(), Ok(expected));
    }
    for invalid in [
        "http://qcg.example.com",
        "https://user@qcg.example.com",
        "https://user:pw@qcg.example.com",
        "https://qcg.example.com?x=1",
        "https://qcg.example.com#frag",
        "https://qcg.example.com/path",
        "https://qcg.example.com//",
        "",
        "   ",
        " https://qcg.example.com",
        "https://qcg.example.com ",
        "qcg.example.com",
        "not a url",
    ] {
        let error = parse_oauth_public_origin(invalid).unwrap_err();
        assert!(error.contains("OAUTH_PUBLIC_ORIGIN"), "{invalid}: {error}");
    }
}

#[test]
fn oauth_public_origin_errors_never_echo_values() {
    // Startup errors name the variable but never echo the raw origin,
    // which may carry credentials, tokens, or internal paths.
    for secret in [
        "https://user:pw-secret-123@qcg.example.com",
        "https://qcg.example.com/sensitive-path-abc",
        "https://qcg.example.com?token=secret-token-123",
        "https://qcg.example.com#fragment-secret-456",
        "not a url ::: secret-marker-789",
    ] {
        let error = parse_oauth_public_origin(secret).unwrap_err();
        assert!(error.contains("OAUTH_PUBLIC_ORIGIN"), "{secret}: {error}");
        assert!(
            !error.contains(secret),
            "{secret}: startup error must not echo the raw origin: {error}"
        );
    }
    for marker in [
        "pw-secret-123",
        "sensitive-path-abc",
        "secret-token-123",
        "fragment-secret-456",
        "secret-marker-789",
    ] {
        let error =
            parse_oauth_public_origin(&format!("https://qcg.example.com/{marker}")).unwrap_err();
        assert!(
            !error.contains(marker),
            "path marker must not leak into the error: {error}"
        );
    }
    // Parse errors never embed `VarError`'s `Display` text either.
    for secret in [
        "https://user:pw-secret-123@qcg.example.com",
        "https://qcg.example.com?token=secret-token-123",
    ] {
        let error = parse_oauth_public_origin(secret).unwrap_err();
        assert!(!error.contains("environment variable"), "{secret}: {error}");
    }
}

#[tokio::test]
async fn oauth_public_origin_non_unicode_refuses_without_env_display() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::oauth_public_origin_non_unicode_refuses_without_env_display",
    ) {
        return;
    }
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    // SAFETY: this test runs alone in a subprocess under the boot guard.
    unsafe {
        std::env::remove_var("OAUTH_PUBLIC_ORIGIN");
    }
    assert_eq!(
        resolve_oauth_public_origin().expect("unset must keep the loopback default"),
        None
    );
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        // SAFETY: isolated child process and guard as above.
        unsafe {
            std::env::set_var(
                "OAUTH_PUBLIC_ORIGIN",
                std::ffi::OsString::from_vec(vec![0xff]),
            );
        }
        let error = resolve_oauth_public_origin().expect_err("non-Unicode origin must refuse boot");
        assert!(error.contains("OAUTH_PUBLIC_ORIGIN"), "{error}");
        assert!(error.contains("Unicode"), "{error}");
        assert!(
            !error.contains("environment variable"),
            "raw VarError Display must not reach startup errors: {error}"
        );
        let display =
            std::env::VarError::NotUnicode(std::ffi::OsString::from_vec(vec![0xff])).to_string();
        assert!(
            !error.contains(&display),
            "raw VarError Display must not reach startup errors: {error}"
        );
        // SAFETY: isolated process and guard as above.
        unsafe {
            std::env::remove_var("OAUTH_PUBLIC_ORIGIN");
        }
        assert_eq!(
            resolve_oauth_public_origin().expect("cleanup must restore the loopback default"),
            None
        );
    }
}

#[test]
fn oauth_state_uses_public_origin_without_dropping_the_loopback_fallback() {
    let addr: SocketAddr = "127.0.0.1:43123".parse().expect("loopback addr");
    let public = "https://qcg.example.com:8443";
    let callback = "https://qcg.example.com:8443/api/mcp/oauth/callback";

    let (origin, allowed, url) = oauth_state_for_listener(addr, Some(public));
    assert_eq!(origin.as_deref(), Some(public));
    assert_eq!(url.as_deref(), Some(callback));
    assert!(allowed.contains(public));
    for alias in loopback_oauth_origins(addr) {
        assert!(allowed.contains(&alias), "{alias} must stay accepted");
    }
    let hosts = allowed_hosts_from_origins(&allowed);
    assert!(hosts.contains("qcg.example.com:8443"));
    assert!(
        !hosts.contains("evil.example"),
        "no arbitrary Host: {hosts:?}"
    );

    let (origin, allowed, url) = oauth_state_for_listener(addr, None);
    assert_eq!(origin.as_deref(), Some("http://127.0.0.1:43123"));
    assert_eq!(allowed, loopback_oauth_origins(addr));
    assert_eq!(
        url.as_deref(),
        Some("http://127.0.0.1:43123/api/mcp/oauth/callback")
    );

    let remote: SocketAddr = "192.0.2.1:43123".parse().expect("remote addr");
    let (origin, allowed, url) = oauth_state_for_listener(remote, None);
    assert_eq!((origin, url), (None, None));
    assert!(allowed.is_empty());
    let (origin, allowed, _) = oauth_state_for_listener(remote, Some(public));
    assert_eq!(origin.as_deref(), Some(public));
    assert_eq!(allowed, BTreeSet::from([public.to_string()]));
}

#[test]
fn bounded_policy_envs_refuse_out_of_range_values() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::bounded_policy_envs_refuse_out_of_range_values",
    ) {
        return;
    }
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("env-bounds-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let config = boot_config(&generators, &runs);
    let unset = |variable: &str| {
        // SAFETY: the guard serializes environment mutation across tests.
        unsafe { std::env::remove_var(variable) };
    };
    let set = |variable: &str, value: &str| {
        // SAFETY: the guard serializes environment mutation across tests.
        unsafe { std::env::set_var(variable, value) };
    };
    // Defaults resolve to the documented values.
    for variable in [
        "READ_CACHE_MAX_BYTES",
        "LIVE_EVENT_CHANNEL_CAPACITY",
        "JOURNAL_POLL_INTERVAL_MS",
        "MAX_DIRECTORY_SCAN_ENTRIES",
        "SHARED_RESCAN_SECS",
        "QUEUED_RESUMER_SECS",
        "SHUTDOWN_DRAIN_SECS",
        "SHUTDOWN_SETTLE_SECS",
        "SHUTDOWN_TASK_GRACE_SECS",
    ] {
        unset(variable);
    }
    unset("GC_RETRY_ATTEMPTS");
    unset("GC_RETRY_DELAY_MS");
    unset("OAUTH_PUBLIC_ORIGIN");
    let policy = resolve_server_policy(&config).expect("defaults should resolve");
    assert_eq!(
        policy.live_event_channel_capacity,
        policy::LIVE_EVENT_CHANNEL_CAPACITY
    );
    assert_eq!(
        policy.journal_poll_interval_millis,
        policy::JOURNAL_POLL_INTERVAL_MILLIS
    );
    assert_eq!(
        policy.shared_store_rescan_secs,
        policy::DEFAULT_STORE_RESCAN_SECS
    );
    assert_eq!(
        policy.queued_resumer_secs,
        policy::DEFAULT_QUEUED_RESUMER_SECS
    );
    assert_eq!(policy.gc_retry_attempts, 3);
    assert_eq!(policy.gc_retry_delay_ms, 200);
    for (name, invalid) in [
        (
            "GC_RETRY_ATTEMPTS",
            vec!["0", "-1", "", "1.5", "no", "4294967296"],
        ),
        (
            "GC_RETRY_DELAY_MS",
            vec!["-1", "", "1.5", "no", "4294967296"],
        ),
    ] {
        for value in invalid {
            set(name, value);
            let error = resolve_server_policy(&config).unwrap_err();
            assert!(error.contains(name), "{error}");
        }
        unset(name);
    }
    for (attempts, delay_ms) in [(1, 0), (7, 1234), (u32::MAX, u32::MAX)] {
        set("GC_RETRY_ATTEMPTS", &attempts.to_string());
        set("GC_RETRY_DELAY_MS", &delay_ms.to_string());
        let frozen = resolve_server_policy(&config).unwrap();
        unset("GC_RETRY_ATTEMPTS");
        unset("GC_RETRY_DELAY_MS");
        assert_eq!(frozen.gc_retry_attempts, attempts);
        assert_eq!(frozen.gc_retry_delay_ms, delay_ms);
    }
    assert_eq!(policy.shutdown_drain.as_secs(), 30);
    assert_eq!(policy.shutdown_settle.as_secs(), 150);
    assert_eq!(policy.shutdown_task_grace.as_secs(), 5);
    assert_eq!(policy.oauth_public_origin, None);
    set("OAUTH_PUBLIC_ORIGIN", "https://qcg.example.com:8443/");
    assert_eq!(
        resolve_server_policy(&config)
            .expect("valid public origin should resolve")
            .oauth_public_origin
            .as_deref(),
        Some("https://qcg.example.com:8443")
    );
    set("OAUTH_PUBLIC_ORIGIN", "http://qcg.example.com");
    assert!(
        resolve_server_policy(&config)
            .unwrap_err()
            .contains("OAUTH_PUBLIC_ORIGIN")
    );
    unset("OAUTH_PUBLIC_ORIGIN");
    for value in ["-1", "3601", "no", "18446744073709551616"] {
        set("SHUTDOWN_TASK_GRACE_SECS", value);
        let error = resolve_server_policy(&config).unwrap_err();
        assert!(error.contains("SHUTDOWN_TASK_GRACE_SECS"), "{error}");
    }
    for seconds in [0, 1, 3600] {
        set("SHUTDOWN_TASK_GRACE_SECS", &seconds.to_string());
        let frozen = resolve_server_policy(&config).unwrap();
        unset("SHUTDOWN_TASK_GRACE_SECS");
        assert_eq!(frozen.shutdown_task_grace.as_secs(), seconds);
    }

    unset("READ_CACHE_MAX_BYTES");
    assert_eq!(
        resolve_server_policy(&config).unwrap().read_cache_max_bytes,
        policy::DEFAULT_READ_CACHE_BYTES
    );
    set("READ_CACHE_MAX_BYTES", "0");
    assert!(
        resolve_server_policy(&config)
            .unwrap_err()
            .contains("READ_CACHE_MAX_BYTES")
    );
    set("READ_CACHE_MAX_BYTES", "268435456");
    assert_eq!(
        resolve_server_policy(&config).unwrap().read_cache_max_bytes,
        256 * 1024 * 1024
    );
    unset("READ_CACHE_MAX_BYTES");

    // Out-of-range values refuse boot with the variable named.
    set("LIVE_EVENT_CHANNEL_CAPACITY", "1");
    let error = resolve_server_policy(&config).expect_err("below-minimum capacity must refuse");
    assert!(error.contains("LIVE_EVENT_CHANNEL_CAPACITY"), "{error}");
    unset("LIVE_EVENT_CHANNEL_CAPACITY");
    set("JOURNAL_POLL_INTERVAL_MS", "5001");
    let error = resolve_server_policy(&config).expect_err("above-maximum cadence must refuse");
    assert!(error.contains("JOURNAL_POLL_INTERVAL_MS"), "{error}");
    unset("JOURNAL_POLL_INTERVAL_MS");

    // A settle deadline shorter than the drain refuses boot.
    set("SHUTDOWN_DRAIN_SECS", "60");
    set("SHUTDOWN_SETTLE_SECS", "30");
    let error = resolve_server_policy(&config).expect_err("settle < drain must refuse");
    assert!(error.contains("SHUTDOWN_SETTLE_SECS"), "{error}");
    // A valid explicit pair resolves.
    set("SHUTDOWN_SETTLE_SECS", "120");
    let policy = resolve_server_policy(&config).expect("valid shutdown phases should resolve");
    assert_eq!(policy.shutdown_drain.as_secs(), 60);
    assert_eq!(policy.shutdown_settle.as_secs(), 120);

    // The configured upper bounds may exceed the old fixed 180 s total;
    // runtime shutdown uses this resolved pair as its single source.
    set("SHUTDOWN_DRAIN_SECS", "3600");
    set("SHUTDOWN_SETTLE_SECS", "3600");
    let policy = resolve_server_policy(&config).expect("maximum phase values should resolve");
    assert_eq!(policy.shutdown_drain.as_secs(), 3600);
    assert_eq!(policy.shutdown_settle.as_secs(), 3600);
    unset("SHUTDOWN_DRAIN_SECS");
    unset("SHUTDOWN_SETTLE_SECS");
}

#[tokio::test]
async fn rate_limit_answers_429_only_inside_the_shutdown_gate() {
    // The limiter is layered inside the shutdown gate: outside drain the
    // second request over the burst is answered with 429 and an integer
    // Retry-After, while a draining server still answers 503 before the
    // limiter can answer 429 (E05).
    use tower::ServiceExt as _;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("rate-limit-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let shutdown = CancellationToken::new();
    let service = single_run_service(&generators, &runs);
    let state = Arc::new(test_state(service, runs.clone(), None, shutdown.clone()));
    let config = boot_config(&generators, &runs);
    let validated_cors = parse_cors_origins(&config.cors_origins).expect("test CORS should parse");
    let policy = RateLimitPolicy {
        rps: 1,
        burst: 1,
        trusted_identity_header: None,
        max_identities: policy::DEFAULT_RATE_LIMIT_MAX_IDENTITIES,
        overflow: RateLimitOverflow::FoldAnonymous,
    };
    let app =
        build_router(&state, &config, &validated_cors, Some(policy)).expect("router should build");
    let read = || {
        axum::http::Request::builder()
            .uri("/api/openapi.json")
            .body(axum::body::Body::empty())
            .expect("request should build")
    };
    let response = app.clone().oneshot(read()).await.expect("first read");
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    let response = app.clone().oneshot(read()).await.expect("second read");
    assert_eq!(
        response.status(),
        axum::http::StatusCode::TOO_MANY_REQUESTS,
        "the second read must exceed the one-token burst"
    );
    assert!(
        response
            .headers()
            .contains_key(axum::http::header::RETRY_AFTER),
        "the 429 must carry Retry-After"
    );
    shutdown.cancel();
    let response = app
        .oneshot(
            axum::http::Request::builder()
                .method(Method::POST)
                .uri("/api/runs")
                .header("content-type", "application/json")
                .body(axum::body::Body::from("{}"))
                .expect("request should build"),
        )
        .await
        .expect("draining request should respond");
    assert_eq!(
        response.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "draining must answer 503 before the limiter can answer 429"
    );
}

#[tokio::test]
async fn elapsed_budget_env_is_strict_shared_and_independent() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::elapsed_budget_env_is_strict_shared_and_independent",
    ) {
        return;
    }
    let _guard = BOOT_ENV_GUARD.lock().await;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("elapsed-env-{}", uuid::Uuid::now_v7()));
    let _temp = TempGuard(root.clone());
    let config = boot_config(&root.join("generators"), &root.join("runs"));
    // SAFETY: isolated child process, serialized by the boot env guard.
    unsafe {
        std::env::remove_var("ELAPSED_BUDGET_MODE");
    }
    assert_eq!(
        resolve_server_policy(&config).unwrap().elapsed_budget_mode,
        policy::ElapsedBudgetMode::WallClock
    );
    for preemption in ["true", "false"] {
        for mode in ["step_boundary", "interrupt"] {
            for queue in ["preserve", "tail"] {
                // SAFETY: isolated child process and guard as above.
                unsafe {
                    std::env::set_var("PREEMPTION", preemption);
                    std::env::set_var("PREEMPTION_MODE", mode);
                    std::env::set_var("PREEMPTION_QUEUE_POSITION", queue);
                    std::env::set_var("ELAPSED_BUDGET_MODE", "active_execution");
                }
                let server = resolve_server_policy(&config).unwrap();
                let host = service::ServiceDeploymentPolicy::default()
                    .with_scheduling_env()
                    .unwrap();
                assert_eq!(
                    server.elapsed_budget_mode,
                    policy::ElapsedBudgetMode::ActiveExecution
                );
                assert_eq!(host.elapsed_budget_mode, server.elapsed_budget_mode);
            }
        }
    }
    for bad in [
        "",
        "active",
        "WALL_CLOCK",
        " wall_clock",
        "active_execution ",
    ] {
        // SAFETY: isolated child process and guard as above.
        unsafe {
            std::env::set_var("ELAPSED_BUDGET_MODE", bad);
        }
        assert!(
            resolve_server_policy(&config)
                .unwrap_err()
                .contains("ELAPSED_BUDGET_MODE")
        );
        assert!(
            service::ServiceDeploymentPolicy::default()
                .with_scheduling_env()
                .is_err()
        );
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        // SAFETY: isolated child process and guard as above.
        unsafe {
            std::env::set_var(
                "ELAPSED_BUDGET_MODE",
                std::ffi::OsString::from_vec(vec![0xff]),
            );
        }
        assert!(
            resolve_server_policy(&config)
                .unwrap_err()
                .contains("Unicode")
        );
        assert!(
            service::ServiceDeploymentPolicy::default()
                .with_scheduling_env()
                .is_err()
        );
    }
}

#[tokio::test]
async fn preemption_queue_position_env_is_shared_strict_and_independent() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::preemption_queue_position_env_is_shared_strict_and_independent",
    ) {
        return;
    }
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("preemption-queue-policy-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let config = boot_config(&root.join("generators"), &root.join("runs"));
    // SAFETY: this test runs in an isolated child process under the env guard.
    unsafe {
        std::env::remove_var("PREEMPTION_QUEUE_POSITION");
        std::env::set_var("PREEMPTION", "false");
        std::env::set_var("PREEMPTION_MODE", "interrupt");
    }
    for (value, expected) in [
        (None, policy::PreemptionQueuePosition::Preserve),
        (Some("tail"), policy::PreemptionQueuePosition::Tail),
        (Some("preserve"), policy::PreemptionQueuePosition::Preserve),
    ] {
        // SAFETY: isolated process and guard as above.
        unsafe {
            if let Some(value) = value {
                std::env::set_var("PREEMPTION_QUEUE_POSITION", value);
            }
        }
        let server = resolve_server_policy(&config).unwrap();
        let host = service::ServiceDeploymentPolicy::default()
            .with_scheduling_env()
            .unwrap();
        assert_eq!(server.preemption_queue_position, expected);
        assert_eq!(host.preemption_queue_position, expected);
        assert!(!server.preemption_enabled && !host.preemption_enabled);
        assert_eq!(server.preemption_mode, policy::PreemptionMode::Interrupt);
        assert_eq!(host.preemption_mode, policy::PreemptionMode::Interrupt);
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        // SAFETY: isolated process and guard as above.
        unsafe {
            std::env::set_var(
                "PREEMPTION_QUEUE_POSITION",
                std::ffi::OsString::from_vec(vec![0xff]),
            );
        }
        assert!(
            resolve_server_policy(&config)
                .unwrap_err()
                .contains("PREEMPTION_QUEUE_POSITION")
        );
        assert!(
            service::ServiceDeploymentPolicy::default()
                .with_scheduling_env()
                .unwrap_err()
                .contains("PREEMPTION_QUEUE_POSITION")
        );
    }
}

#[tokio::test]
async fn invalid_boot_policy_refuses_serve_with_listener() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::invalid_boot_policy_refuses_serve_with_listener",
    ) {
        return;
    }
    // E04: every deployment knob refuses boot before the run-store lock
    // or recovery, with zero side effects and a released lock.
    // Covers env knobs, total-step ceiling, and capacity bounds. Provider
    // path and lock contention fail later at service construction, still
    // before router/resume/resident start (see
    // service_construction_failure_starts_no_resident_tasks).
    //
    // Every case refuses in the policy resolution that
    // `serve_with_listener` runs before it touches the run store, so each
    // case asserts its own refusal against that gate, and the serve
    // wrapper plus lock release (which do not depend on the knob) are
    // asserted once per group through a representative boot.
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("e04-boot-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let config = boot_config(&generators, &runs);

    /// Boots one representative invalid config through the public serve
    /// entry point: the refusal must name its cause and must not pin the
    /// run-store lock.
    async fn assert_serve_refuses(
        config: ServerConfig,
        generators: &camino::Utf8Path,
        runs: &camino::Utf8Path,
        label: &str,
        parts: &[&str],
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let error = serve_with_listener(config, listener)
            .await
            .expect_err(&format!("{label} must refuse boot"))
            .to_string();
        assert!(
            error.starts_with("invalid server configuration")
                && parts.iter().any(|part| error.contains(part)),
            "{label} refusal must name its cause: {error}"
        );
        // A refused boot must not pin the run-store lock.
        try_single_run_service(generators, runs)
            .expect("the run-store lock must be released after a refused boot");
    }

    let cases: Vec<(&str, &str, &str)> = vec![
        ("AUTO_GC", "maybe", "GC"),
        ("PREEMPTION", "maybe", "preemption"),
        ("PREEMPTION_MODE", "fast", "PREEMPTION_MODE"),
        ("PREEMPTION_MODE", "", "PREEMPTION_MODE"),
        ("PREEMPTION_QUEUE_POSITION", "", "PREEMPTION_QUEUE_POSITION"),
        (
            "PREEMPTION_QUEUE_POSITION",
            "Tail",
            "PREEMPTION_QUEUE_POSITION",
        ),
        ("RATE_LIMIT_RPS", "0", "rate limit"),
        ("RATE_LIMIT_RPS", "fast", "rate limit"),
        ("IDEMPOTENCY_TTL_SECS", "0", "idempotency"),
        ("IDEMPOTENCY_TTL_SECS", "soon", "idempotency"),
        ("IDEMPOTENCY_MAX_ENTRIES", "0", "idempotency"),
        ("IDEMPOTENCY_MAX_ENTRIES", "many", "idempotency"),
        (
            "IDEMPOTENCY_PENDING_LEASE_SECS",
            "0",
            "IDEMPOTENCY_PENDING_LEASE_SECS",
        ),
        (
            "IDEMPOTENCY_PEER_WAIT_SECS",
            "soon",
            "IDEMPOTENCY_PEER_WAIT_SECS",
        ),
        ("IDEMPOTENCY_PEER_POLL_MS", "0", "IDEMPOTENCY_PEER_POLL_MS"),
    ];
    for (variable, value, part) in cases {
        // SAFETY: the guard serializes environment mutation across tests.
        unsafe {
            std::env::set_var(variable, value);
            if matches!(variable, "PREEMPTION_MODE" | "PREEMPTION_QUEUE_POSITION") {
                // Scheduling choices are validated even with preemption disabled.
                std::env::set_var("PREEMPTION", "false");
            }
        }
        let error = resolve_server_policy(&config)
            .expect_err(&format!("invalid {variable} must refuse boot"));
        assert!(
            error.contains(part),
            "refusal must name its cause for {variable}: {error}"
        );
        // SAFETY: still holding the guard.
        unsafe {
            std::env::remove_var(variable);
            if matches!(variable, "PREEMPTION_MODE" | "PREEMPTION_QUEUE_POSITION") {
                std::env::remove_var("PREEMPTION");
            }
        }
    }
    // One env knob still refuses through serve itself.
    // SAFETY: still holding the guard.
    unsafe { std::env::set_var("AUTO_GC", "maybe") };
    assert_serve_refuses(
        config.clone(),
        &generators,
        &runs,
        "invalid AUTO_GC",
        &["GC"],
    )
    .await;
    // SAFETY: still holding the guard.
    unsafe { std::env::remove_var("AUTO_GC") };

    // Inconsistent run limits refuse at the same gate.
    for (active, tracked) in [(0usize, 10usize), (4usize, 2usize)] {
        let mut limits = config.clone();
        limits.max_active_runs = active;
        limits.max_tracked_runs = tracked;
        let error =
            resolve_server_policy(&limits).expect_err("inconsistent run limits must refuse boot");
        assert!(
            error.contains("max_active_runs") || error.contains("max_tracked_runs"),
            "limit refusal must name its cause: {error}"
        );
    }
    let mut limits = config.clone();
    limits.max_active_runs = 0;
    limits.max_tracked_runs = 10;
    assert_serve_refuses(
        limits,
        &generators,
        &runs,
        "inconsistent run limits",
        &["max_active_runs", "max_tracked_runs"],
    )
    .await;

    // Invalid CORS origins refuse at the same gate.
    let mut cors = config.clone();
    cors.cors_origins = vec!["not a valid origin \n".to_string()];
    let error = resolve_server_policy(&cors).expect_err("invalid CORS origins must refuse boot");
    assert!(
        error.contains("CORS") || error.contains("origin"),
        "CORS refusal must name its cause: {error}"
    );
    assert_serve_refuses(
        cors,
        &generators,
        &runs,
        "invalid CORS origins",
        &["CORS", "origin"],
    )
    .await;
}

#[tokio::test]
async fn service_construction_failure_starts_no_resident_tasks() {
    // E04: provider path and lock contention fail at service
    // construction, still before router, resume, and resident start.
    // No marker journal or resident task may exist afterwards.
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("e04-construction-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    // Bad provider path fails service construction.
    let mut bad_provider = boot_config(&generators, &runs);
    bad_provider.providers_path = Some(root.join("missing-providers.toml"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener should bind");
    serve_with_listener(bad_provider, listener)
        .await
        .expect_err("bad provider path must refuse boot");
    assert!(
        !runs.join("idempotency").exists(),
        "failed construction must not leave idempotency state"
    );
    // Lock contention fails the same way with no resident start. The
    // refused boot above must release the runs directory first.
    let _holder = acquire_store_after_release(&generators, &runs).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener should bind");
    serve_with_listener(boot_config(&generators, &runs), listener)
        .await
        .expect_err("contended lock must refuse boot");
}

#[tokio::test]
async fn every_server_config_knob_has_an_explicit_fail_closed_bound() {
    // E04: every `ServerConfig` field refuses boot with an explicit
    // bound instead of degrading silently. One case per knob, all
    // through the single `resolve_server_policy` gate.
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let root = camino::Utf8PathBuf::from_path_buf(
        std::env::temp_dir().join(format!("e04-knobs-{}", uuid::Uuid::now_v7())),
    )
    .expect("temp path must be UTF-8");
    let generators = root.join("generators");
    let runs = root.join("runs");
    let mut config = boot_config(&generators, &runs);
    // Valid baseline resolves.
    resolve_server_policy(&config).expect("baseline config should resolve");
    // Zero explicit-max knobs refuse. Named alias keeps the
    // `Vec<fn + str>` shape below the type-complexity lint (E04).
    type KnobCase = (fn(&mut ServerConfig), &'static str);
    let zero_cases: Vec<KnobCase> = vec![
        (
            |config: &mut ServerConfig| config.max_artifact_response_bytes = Some(0),
            "max_artifact_response_bytes",
        ),
        (
            |config: &mut ServerConfig| config.max_request_bytes = Some(0),
            "max_request_bytes",
        ),
        (
            |config: &mut ServerConfig| config.max_artifact_bytes = Some(0),
            "max_artifact_bytes",
        ),
        (
            (|config: &mut ServerConfig| config.max_artifact_entries = Some(0))
                as fn(&mut ServerConfig),
            "max_artifact_entries",
        ),
        (
            |config: &mut ServerConfig| config.max_asset_bytes = Some(0),
            "max_asset_bytes",
        ),
        (
            |config: &mut ServerConfig| config.max_total_steps = Some(0),
            "max_total_steps",
        ),
        (
            |config: &mut ServerConfig| config.max_active_runs = 0,
            "max_active_runs",
        ),
        (
            |config: &mut ServerConfig| config.max_tracked_runs = 0,
            "max_tracked_runs",
        ),
    ];
    for (set, name) in zero_cases {
        let mut bad = config.clone();
        set(&mut bad);
        let error = resolve_server_policy(&bad).expect_err(&format!("{name} must refuse boot"));
        assert!(error.contains(name), "refusal must name {name}: {error}");
    }
    // Upper bounds refuse.
    {
        let mut bad = config.clone();
        bad.max_active_runs = 65_537;
        assert!(
            resolve_server_policy(&bad)
                .expect_err("oversized max_active_runs must refuse")
                .contains("max_active_runs")
        );
    }
    {
        let mut bad = config.clone();
        bad.max_active_runs = 4;
        bad.max_tracked_runs = 2;
        assert!(
            resolve_server_policy(&bad)
                .expect_err("inconsistent limits must refuse")
                .contains("max_tracked_runs")
        );
    }
    {
        let mut bad = config.clone();
        bad.max_tracked_runs = 1_000_001;
        assert!(
            resolve_server_policy(&bad)
                .expect_err("oversized max_tracked_runs must refuse")
                .contains("max_tracked_runs")
        );
    }
    // Directory knobs refuse empty paths (would silently resolve to cwd).
    {
        let mut bad = config.clone();
        bad.generators_dir = camino::Utf8PathBuf::new();
        assert!(
            resolve_server_policy(&bad)
                .expect_err("empty generators_dir must refuse")
                .contains("generators_dir")
        );
    }
    {
        let mut bad = config.clone();
        bad.runs_dir = camino::Utf8PathBuf::new();
        assert!(
            resolve_server_policy(&bad)
                .expect_err("empty runs_dir must refuse")
                .contains("runs_dir")
        );
    }
    {
        let mut bad = config.clone();
        bad.extra_generators_dirs = vec![camino::Utf8PathBuf::new()];
        assert!(
            resolve_server_policy(&bad)
                .expect_err("empty extra dir must refuse")
                .contains("extra_generators_dirs")
        );
    }
    {
        let mut bad = config.clone();
        bad.providers_path = Some(camino::Utf8PathBuf::new());
        assert!(
            resolve_server_policy(&bad)
                .expect_err("empty providers_path must refuse")
                .contains("providers_path")
        );
    }
    {
        let mut bad = config.clone();
        bad.api_token = Some(String::new());
        assert!(
            resolve_server_policy(&bad)
                .expect_err("empty api_token must refuse")
                .contains("api_token")
        );
    }
    // Non-zero explicit maxima resolve (omitted request bytes fall
    // back to the documented default, never unlimited).
    config.max_request_bytes = Some(1024);
    config.max_artifact_bytes = Some(1024);
    config.max_artifact_entries = Some(10);
    config.max_asset_bytes = Some(1024);
    config.api_token = Some("secret".into());
    resolve_server_policy(&config).expect("non-zero maxima should resolve");
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn resolved_policy_freeze_survives_mid_boot_env_change() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::resolved_policy_freeze_survives_mid_boot_env_change",
    ) {
        return;
    }
    // E04 single freeze: the main path resolves once before bind and
    // serves with the frozen policy. A mid-boot environment change must
    // not move the served values: the resolved path proceeds past policy
    // (failing later at service construction for the bad providers path),
    // while a fresh resolve refuses with the env error.
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("e04-freeze-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let mut config = boot_config(&generators, &runs);
    let registry = root.join("providers.toml");
    std::fs::write(&registry, "").expect("empty providers registry should be valid");
    config.providers_path = Some(registry);
    unsafe {
        std::env::set_var("IDEMPOTENCY_PENDING_LEASE_SECS", "17");
        std::env::set_var("IDEMPOTENCY_PEER_WAIT_SECS", "3");
        std::env::set_var("IDEMPOTENCY_PEER_POLL_MS", "11");
    }
    let boot = resolve_server_boot(&config).expect("full server boot should resolve cleanly");
    let policy = boot.policy().clone();
    assert_eq!(policy.idempotency_timing.pending_lease_secs, 17);
    assert_eq!(
        policy.idempotency_timing.peer_wait,
        std::time::Duration::from_secs(3)
    );
    assert_eq!(
        policy.idempotency_timing.peer_poll,
        std::time::Duration::from_millis(11)
    );
    let again = resolve_server_policy(&config).expect("second policy resolve should agree");
    assert_eq!(policy.idempotency_ttl, again.idempotency_ttl);
    assert_eq!(policy, again, "frozen policy must equal a fresh resolve");

    // A later environment change cannot change the resolved policy or
    // force the provider registry to be loaded a second time.
    unsafe {
        std::env::set_var("AUTO_GC", "maybe");
        std::env::set_var("IDEMPOTENCY_PENDING_LEASE_SECS", "0");
        std::env::set_var("IDEMPOTENCY_PEER_WAIT_SECS", "invalid");
        std::env::set_var("IDEMPOTENCY_PEER_POLL_MS", "0");
    }
    assert!(
        resolve_server_policy(&config).is_err(),
        "fresh resolve with poisoned env must refuse"
    );
    let mut changed_config = config.clone();
    changed_config.providers_path = Some(root.join("changed-after-preflight.toml"));
    let service = build_service_from_resolved_boot(&boot, &changed_config)
        .expect("service must use the exact preflighted provider runtime");
    drop(service);

    unsafe {
        std::env::remove_var("AUTO_GC");
        std::env::remove_var("IDEMPOTENCY_PENDING_LEASE_SECS");
        std::env::remove_var("IDEMPOTENCY_PEER_WAIT_SECS");
        std::env::remove_var("IDEMPOTENCY_PEER_POLL_MS");
    }
}

#[tokio::test]
async fn router_failure_starts_zero_recovery_and_releases_the_lock() {
    // E04: service construction (lock + directories) happens before
    // router build by design, but no recovery or resident task starts
    // until the router succeeds. A router refusal (here: a real zero
    // explicit-max that the router re-checks defense-in-depth
    // post-service) must start zero recovery, release the lock, and
    // journal no markers. Directories are intentionally left (they may
    // hold foreign runs); only the lock is released.
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("e04-router-fail-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let service = try_single_run_service(&generators, &runs)
        .expect("service should initialize and hold the lock");
    let state = Arc::new(test_state(
        service,
        runs.clone(),
        None,
        CancellationToken::new(),
    ));
    let mut bad = boot_config(&generators, &runs);
    bad.max_request_bytes = Some(0);
    let validated: Vec<HeaderValue> = Vec::new();
    build_router(&state, &bad, &validated, None)
        .expect_err("zero max_request_bytes must refuse the router post-service");
    // Zero recovery: no idempotency state, no run journals, no markers.
    assert!(
        !runs.join("idempotency").exists(),
        "a refused router must start zero recovery"
    );
    // Construction side effects are explicit (E04): the runs directory
    // and the `.service.lock` file exist even on refusal — they may hold
    // foreign runs, so refusal never removes them. Only the lock fd is
    // released by drop, which the rebuild below proves.
    assert!(
        runs.exists(),
        "service construction creates the runs dir even on refused router"
    );
    assert!(
        runs.join(".service.lock").exists(),
        "the lock file remains on refusal; only the fd is released"
    );
    let journals: Vec<_> = std::fs::read_dir(&runs)
        .map(|entries| {
            entries
                .flatten()
                .filter(|entry| {
                    entry.file_name().to_string_lossy().ends_with(".jsonl")
                        || entry.file_name().to_string_lossy().contains("marker")
                })
                .collect()
        })
        .unwrap_or_default();
    assert!(
        journals.is_empty(),
        "a refused router must journal no markers: {journals:?}"
    );
    // Lock released: dropping the refused state frees the store.
    drop(state);
    acquire_store_after_release(&generators, &runs).await;
}

#[tokio::test]
async fn omitted_request_body_limit_enforces_documented_default() {
    // Fail-closed: omitted `max_request_bytes` enforces
    // `policy::DEFAULT_MAX_REQUEST_BYTES` (never unlimited), and an
    // explicit flag overrides it.
    use tower::ServiceExt as _;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("e04-body-default-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let service = single_run_service(&generators, &runs);
    let state = Arc::new(test_state(
        service,
        runs.clone(),
        None,
        CancellationToken::new(),
    ));
    let validated: Vec<HeaderValue> = Vec::new();
    // Explicit small bound rejects an oversized JSON body with 413.
    let mut explicit = boot_config(&generators, &runs);
    explicit.max_request_bytes = Some(32);
    let app = build_router(&state, &explicit, &validated, None).expect("router should build");
    let big = "x".repeat(1024);
    let body = format!(r#"{{"generator_id":"g","inputs":{{"f":"{big}"}}}}"#);
    let request = axum::http::Request::builder()
        .method(Method::POST)
        .uri("/api/runs")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body))
        .expect("request should build");
    let response = app.oneshot(request).await.expect("request should respond");
    assert_eq!(
        response.status(),
        axum::http::StatusCode::PAYLOAD_TOO_LARGE,
        "explicit max_request_bytes must reject oversized bodies"
    );
    // Omitted flag enforces the documented default: a body just over
    // the default is rejected even though no explicit bound was set.
    let default_config = boot_config(&generators, &runs);
    assert_eq!(default_config.max_request_bytes, None);
    let app = build_router(&state, &default_config, &validated, None).expect("router should build");
    let over = "x".repeat(policy::DEFAULT_MAX_REQUEST_BYTES + 1024);
    let request = axum::http::Request::builder()
        .method(Method::POST)
        .uri("/api/runs")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(over))
        .expect("request should build");
    let response = app.oneshot(request).await.expect("request should respond");
    assert_eq!(
        response.status(),
        axum::http::StatusCode::PAYLOAD_TOO_LARGE,
        "omitted max_request_bytes must enforce the documented default"
    );
    // /healthz reports the effective bound: the default when omitted,
    // never null/unlimited.
    let health = crate::server::generators::healthz(axum::extract::State(Arc::clone(&state))).await;
    let value = serde_json::to_value(health.0).expect("healthz should serialize");
    assert_eq!(value["ok"], true);
    assert_eq!(value["shared_store_recovery"], "disabled");
    assert_eq!(
        value["max_request_bytes"],
        serde_json::json!(policy::DEFAULT_MAX_REQUEST_BYTES),
        "/healthz must report the default when omitted"
    );
}
#[tokio::test]
async fn healthz_reports_degraded_recovery_without_failing_liveness_or_leaking_details() {
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("health-recovery-{}", uuid::Uuid::now_v7()));
    let _guard = TempGuard(root.clone());
    let runs = root.join("runs");
    let service = LocalService::with_generator_roots_policy_and_store_mode(
        vec![root.join("generators")],
        runs.clone(),
        None,
        1,
        10,
        service::RunStoreMode::SharedFilesystem,
        service::ServiceDeploymentPolicy {
            max_directory_scan_entries: 1,
            ..service::ServiceDeploymentPolicy::default()
        },
    )
    .unwrap();
    let stop = CancellationToken::new();
    let state = Arc::new(test_state(
        service.clone(),
        runs.clone(),
        None,
        stop.clone(),
    ));
    let health = crate::server::generators::healthz(axum::extract::State(state.clone()))
        .await
        .0;
    assert_eq!(health["shared_store_recovery"], "starting");
    // Exceed the configured global scan cap without renaming an open
    // store directory (which is not portable to Windows). A store-wide
    // error does not turn process liveness into readiness.
    std::fs::write(runs.join("first-entry"), b"one").unwrap();
    std::fs::write(runs.join("second-entry"), b"two").unwrap();
    let handle = service.start_shared_store_recovery(stop.clone()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while service.shared_recovery_status() != service::SharedRecoveryStatus::Degraded {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("initial scan should report degraded");
    let health = crate::server::generators::healthz(axum::extract::State(state))
        .await
        .0;
    assert_eq!(
        health,
        serde_json::json!({
            "ok": true,
            "max_request_bytes": policy::DEFAULT_MAX_REQUEST_BYTES,
            "shared_store_recovery": "degraded",
        })
    );
    stop.cancel();
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn policy_registry_parse_failure_reports_static_category() {
    // Server-boundary redaction: the service layer has already
    // stringified the registry error, so its Display would carry the
    // explicit path and the TOML parser message. Boot must refuse with
    // one static actionable category instead.
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let path_sentinel = format!("qcg-leak-path-{}", uuid::Uuid::now_v7());
    let parser_sentinel = format!("qcg-leak-parser-{}", uuid::Uuid::now_v7());
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("policy-registry-leak-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(generators.as_std_path()).expect("generators dir should create");
    // Sentinel directory fragment proves a leaked path would be
    // detected; the invalid TOML line proves a leaked parser message
    // would be too.
    let registry_dir = root.join(&path_sentinel);
    std::fs::create_dir_all(registry_dir.as_std_path()).expect("sentinel dir should create");
    let registry = registry_dir.join("providers.toml");
    std::fs::write(
        registry.as_std_path(),
        format!("{parser_sentinel} = [[[not-toml\n"),
    )
    .expect("sentinel registry should write");
    let mut config = boot_config(&generators, &runs);
    config.providers_path = Some(registry.clone());
    let error = resolve_server_policy_with_container_timeouts(
        &config,
        policy::ContainerTimeouts::default(),
    )
    .expect_err("invalid registry must refuse boot fail-closed");
    assert!(
        error.contains("invalid providers registry"),
        "refusal must keep the safe category: {error}"
    );
    assert!(
        !error.contains(&path_sentinel),
        "refusal must not leak the registry path: {error}"
    );
    assert!(
        !error.contains(registry.as_str()),
        "refusal must not leak the full registry path: {error}"
    );
    assert!(
        !error.contains(&parser_sentinel),
        "refusal must not leak parser text: {error}"
    );
    assert!(
        !error.contains("failed to parse"),
        "refusal must not leak registry parser detail: {error}"
    );
    let boot_error =
        resolve_server_boot_with_container_timeouts(&config, policy::ContainerTimeouts::default())
            .expect_err("full registry loader must refuse invalid TOML too");
    assert_eq!(boot_error, ServerBootError::InvalidProvidersRegistry);
    assert!(
        !boot_error.to_string().contains(&parser_sentinel)
            && !boot_error.to_string().contains(&path_sentinel),
        "full loader refusal must keep path and parser details private: {boot_error}"
    );
    assert!(
        !runs.exists(),
        "invalid registry must not create the run store"
    );
}

#[tokio::test]
async fn missing_explicit_registry_refuses_preflight_without_run_store_or_path_disclosure() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::missing_explicit_registry_refuses_preflight_without_run_store_or_path_disclosure",
    ) {
        return;
    }
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("missing-registry-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let path_sentinel = format!("private-provider-path-{}", uuid::Uuid::now_v7());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let mut config = boot_config(&generators, &runs);
    config.providers_path = Some(root.join(format!("{path_sentinel}.toml")));

    let error =
        resolve_server_boot_with_container_timeouts(&config, policy::ContainerTimeouts::default())
            .expect_err("missing explicit registry must refuse before serving");
    assert_eq!(error, ServerBootError::InvalidProvidersRegistry);
    assert!(!error.to_string().contains(&path_sentinel));
    assert!(
        !runs.exists(),
        "registry refusal must precede run-store creation"
    );
}

#[tokio::test]
async fn missing_providers_environment_registry_refuses_preflight_before_run_store() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::missing_providers_environment_registry_refuses_preflight_before_run_store",
    ) {
        return;
    }
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("missing-providers-env-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let path_sentinel = format!("private-env-provider-path-{}", uuid::Uuid::now_v7());
    let registry = root.join(format!("{path_sentinel}.toml"));
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    let config = boot_config(&generators, &runs);
    let previous = std::env::var_os("PROVIDERS");
    // SAFETY: this test runs in an isolated child process under the boot guard.
    unsafe { std::env::set_var("PROVIDERS", registry.as_str()) };

    let result =
        resolve_server_boot_with_container_timeouts(&config, policy::ContainerTimeouts::default());
    // SAFETY: restore the inherited value before asserting or returning.
    unsafe {
        match previous {
            Some(value) => std::env::set_var("PROVIDERS", value),
            None => std::env::remove_var("PROVIDERS"),
        }
    }
    let error = result.expect_err("missing PROVIDERS registry must refuse preflight");
    assert_eq!(error, ServerBootError::InvalidProvidersRegistry);
    assert!(!error.to_string().contains(&path_sentinel));
    assert!(
        !runs.exists(),
        "environment registry refusal must precede run-store creation"
    );
}

#[tokio::test]
async fn full_registry_loader_refusal_is_not_hidden_by_policy_resolution() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::full_registry_loader_refusal_is_not_hidden_by_policy_resolution",
    ) {
        return;
    }
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("full-registry-loader-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let path_sentinel = format!("provider-directory-sentinel-{}", uuid::Uuid::now_v7());
    let generators = root.join("generators");
    let runs = root.join("runs");
    let registry_dir = root.join(&path_sentinel);
    std::fs::create_dir_all(&generators).expect("generators dir should create");
    std::fs::create_dir_all(&registry_dir).expect("registry directory should create");
    let mut config = boot_config(&generators, &runs);
    config.providers_path = Some(registry_dir.clone());

    // Policy-only resolution only parses a regular registry file and
    // intentionally treats a non-file path as absent. Only the full
    // registry loader establishes that this explicit path is not a
    // registry and must refuse server startup.
    resolve_server_policy_with_container_timeouts(&config, policy::ContainerTimeouts::default())
        .expect("policy-only resolution treats a non-file registry path as absent");
    let error =
        resolve_server_boot_with_container_timeouts(&config, policy::ContainerTimeouts::default())
            .expect_err("full registry loader must refuse the explicit directory");
    assert_eq!(error, ServerBootError::InvalidProvidersRegistry);
    assert!(!error.to_string().contains(&path_sentinel));
    assert!(
        !runs.exists(),
        "full registry refusal must precede run-store creation"
    );
}

#[tokio::test]
async fn policy_registry_invalid_bytes_report_static_category() {
    // Non-UTF8 registry bytes surface as an `Invalid` registry error
    // naming the path; the server boundary must still refuse with the
    // static category only.
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let path_sentinel = format!("qcg-leak-bytes-{}", uuid::Uuid::now_v7());
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("policy-registry-bytes-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(generators.as_std_path()).expect("generators dir should create");
    let registry_dir = root.join(&path_sentinel);
    std::fs::create_dir_all(registry_dir.as_std_path()).expect("sentinel dir should create");
    let registry = registry_dir.join("providers.toml");
    std::fs::write(registry.as_std_path(), [0xff, 0xfe, b'x', b'\n'])
        .expect("non-UTF8 registry should write");
    let mut config = boot_config(&generators, &runs);
    config.providers_path = Some(registry.clone());
    let error = resolve_server_policy_with_container_timeouts(
        &config,
        policy::ContainerTimeouts::default(),
    )
    .expect_err("non-UTF8 registry must refuse boot fail-closed");
    assert!(
        error.contains("invalid providers registry"),
        "refusal must keep the safe category: {error}"
    );
    assert!(
        !error.contains(&path_sentinel),
        "refusal must not leak the registry path: {error}"
    );
    assert!(
        !error.contains(registry.as_str()),
        "refusal must not leak the full registry path: {error}"
    );
    assert!(
        !error.contains("valid UTF-8"),
        "refusal must not leak registry decode detail: {error}"
    );
}

#[tokio::test]
async fn policy_registry_providers_env_parse_failure_reports_static_category() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::policy_registry_providers_env_parse_failure_reports_static_category",
    ) {
        return;
    }
    // PROVIDERS-path route: the service layer has already stringified
    // the registry error, so its Display would carry the environment
    // path and the TOML parser message. Boot must refuse with one
    // static actionable category instead.
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let path_sentinel = format!("qcg-leak-env-path-{}", uuid::Uuid::now_v7());
    let parser_sentinel = format!("qcg-leak-env-parser-{}", uuid::Uuid::now_v7());
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("policy-registry-env-leak-{}", uuid::Uuid::now_v7()));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(generators.as_std_path()).expect("generators dir should create");
    let registry_dir = root.join(&path_sentinel);
    std::fs::create_dir_all(registry_dir.as_std_path()).expect("sentinel dir should create");
    let registry = registry_dir.join("providers.toml");
    std::fs::write(
        registry.as_std_path(),
        format!("{parser_sentinel} = [[[not-toml\n"),
    )
    .expect("sentinel registry should write");
    let config = boot_config(&generators, &runs);
    // SAFETY: this test runs alone in a subprocess under the boot guard.
    unsafe {
        std::env::set_var("PROVIDERS", registry.as_str());
    }
    let error = resolve_server_policy_with_container_timeouts(
        &config,
        policy::ContainerTimeouts::default(),
    )
    .expect_err("invalid PROVIDERS registry must refuse boot fail-closed");
    // SAFETY: isolated subprocess and guard as above; restore the
    // environment so the child exits clean.
    unsafe {
        std::env::remove_var("PROVIDERS");
    }
    assert!(
        error.contains("invalid providers registry"),
        "refusal must keep the safe category: {error}"
    );
    assert!(
        !error.contains(&path_sentinel),
        "refusal must not leak the PROVIDERS path: {error}"
    );
    assert!(
        !error.contains(registry.as_str()),
        "refusal must not leak the full PROVIDERS path: {error}"
    );
    assert!(
        !error.contains(&parser_sentinel),
        "refusal must not leak parser text: {error}"
    );
    assert!(
        !error.contains("failed to parse"),
        "refusal must not leak registry parser detail: {error}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn policy_registry_providers_env_non_utf8_path_reports_static_category() {
    if crate::tests::isolate_environment_test(
        "server::serve::tests::policy_registry_providers_env_non_utf8_path_reports_static_category",
    ) {
        return;
    }
    // Non-UTF8 PROVIDERS value surfaces as an `Invalid` registry error
    // debugging the raw bytes; the server boundary must still refuse
    // with the static category only.
    let _env_guard = BOOT_ENV_GUARD.lock().await;
    let sentinel = format!("qcg-leak-env-nonutf8-{}", uuid::Uuid::now_v7());
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!(
            "policy-registry-env-nonutf8-{}",
            uuid::Uuid::now_v7()
        ));
    let _temp_guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(generators.as_std_path()).expect("generators dir should create");
    let config = boot_config(&generators, &runs);
    {
        use std::os::unix::ffi::OsStringExt;
        let mut bytes = sentinel.clone().into_bytes();
        bytes.extend_from_slice(&[0xff, 0xfe]);
        let value = std::ffi::OsString::from_vec(bytes);
        // SAFETY: this test runs alone in a subprocess under the boot guard.
        unsafe {
            std::env::set_var("PROVIDERS", &value);
        }
    }
    let error = resolve_server_policy_with_container_timeouts(
        &config,
        policy::ContainerTimeouts::default(),
    )
    .expect_err("non-UTF8 PROVIDERS path must refuse boot fail-closed");
    // SAFETY: isolated subprocess and guard as above.
    unsafe {
        std::env::remove_var("PROVIDERS");
    }
    assert!(
        error.contains("invalid providers registry"),
        "refusal must keep the safe category: {error}"
    );
    assert!(
        !error.contains(&sentinel),
        "refusal must not leak PROVIDERS path bytes: {error}"
    );
    assert!(
        !error.contains("PROVIDERS"),
        "refusal must not leak the PROVIDERS variable detail: {error}"
    );
    assert!(
        !error.contains("valid UTF-8"),
        "refusal must not leak registry decode detail: {error}"
    );
}
