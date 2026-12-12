use anyhow::Result;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;

use super::config::AppState;
use super::error::ApiHttpError;
use super::run_detail::unsafe_generator_asset_path;

pub(crate) fn sha256_bytes(value: &str) -> [u8; 32] {
    Sha256::digest(value.as_bytes()).into()
}

pub(crate) async fn require_api_auth(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path();
    // Generator assets stay readable without a token even on an
    // authenticated instance: the bundled UI shell must load before a token
    // can be entered, and declared assets are static files, not secrets.
    // Every JSON API route (including runs, journals, and artifacts) keeps
    // requiring the bearer credential.
    let generator_asset = request.method() == Method::GET
        && path.starts_with("/api/generators/")
        && path.contains("/assets/");
    if state.api_token_digest.is_none()
        || matches!(
            path,
            "/healthz" | "/api/openapi.json" | "/api/mcp/oauth/callback"
        )
        || generator_asset
    {
        return next.run(request).await;
    }
    let supplied = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(sha256_bytes);
    let authorized = match (&supplied, &state.api_token_digest) {
        (Some(supplied), Some(expected)) => constant_time_digest_eq(supplied, expected),
        // Unreachable: an absent digest returns early above, and an absent
        // credential never authorizes. Fail closed without panicking (E04).
        _ => false,
    };
    if authorized {
        next.run(request).await
    } else {
        let mut response =
            ApiHttpError::unauthorized("valid bearer token required").into_response();
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Bearer realm=\"api\""),
        );
        response
    }
}

/// Deployment policy for `/metrics` generator-series cardinality.
/// Mechanism renders the series; this policy chooses the budget and which
/// generators survive truncation. The scrape stays bounded in every case:
/// at most `generator_limit` series are ever emitted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricsPolicy {
    /// Maximum `generator_runs_total` series per scrape.
    pub generator_limit: usize,
    /// Generator ids that survive truncation when present in the inventory.
    /// Sorted ascending and deduplicated at resolve time so selection is
    /// deterministic. Pinned ids present in the inventory are emitted first
    /// (up to the budget); the remainder of the budget is filled top by
    /// run count.
    pub pinned_generators: Vec<String>,
}

impl Default for MetricsPolicy {
    fn default() -> Self {
        Self {
            generator_limit: policy::DEFAULT_METRICS_GENERATOR_LIMIT,
            pinned_generators: Vec::new(),
        }
    }
}

/// Resolves the metrics cardinality policy from the environment, once per
/// boot. `METRICS_GENERATOR_LIMIT` sets the budget (default 20, bounded
/// 1..=256 so the scrape cannot grow without bound); `METRICS_PINNED_GENERATORS`
/// is an optional comma-separated list of generator ids that survive
/// truncation when present (at most 64 ids, each 1..=256 bytes, no empty
/// entries). Every invalid value refuses boot instead of degrading
/// silently (E04).
pub(crate) fn resolve_metrics_policy() -> Result<MetricsPolicy, String> {
    let generator_limit = match std::env::var("METRICS_GENERATOR_LIMIT") {
        Err(_) => policy::DEFAULT_METRICS_GENERATOR_LIMIT,
        Ok(value) => match value.parse::<usize>() {
            Ok(parsed)
                if (policy::MIN_METRICS_GENERATOR_LIMIT..=policy::MAX_METRICS_GENERATOR_LIMIT)
                    .contains(&parsed) =>
            {
                parsed
            }
            _ => {
                return Err(format!(
                    "invalid METRICS_GENERATOR_LIMIT `{value}`: must be an integer between {} and {}",
                    policy::MIN_METRICS_GENERATOR_LIMIT,
                    policy::MAX_METRICS_GENERATOR_LIMIT
                ));
            }
        },
    };
    let pinned_generators = match std::env::var("METRICS_PINNED_GENERATORS") {
        Err(_) => Vec::new(),
        Ok(value) if value.trim().is_empty() => Vec::new(),
        Ok(value) => {
            let mut pinned = Vec::new();
            for entry in value.split(',') {
                let id = entry.trim().to_string();
                if id.is_empty() {
                    return Err(format!(
                        "invalid METRICS_PINNED_GENERATORS `{value}`: must be a comma-separated list with no empty entries"
                    ));
                }
                if id.len() > policy::MAX_METRICS_PINNED_ID_BYTES {
                    return Err(format!(
                        "invalid METRICS_PINNED_GENERATORS `{id}`: pinned id must be at most {} bytes",
                        policy::MAX_METRICS_PINNED_ID_BYTES
                    ));
                }
                if !pinned.contains(&id) {
                    pinned.push(id);
                }
            }
            if pinned.len() > policy::MAX_METRICS_PINNED_GENERATORS {
                return Err(format!(
                    "invalid METRICS_PINNED_GENERATORS `{value}`: must list at most {} generators",
                    policy::MAX_METRICS_PINNED_GENERATORS
                ));
            }
            pinned.sort();
            pinned
        }
    };
    Ok(MetricsPolicy {
        generator_limit,
        pinned_generators,
    })
}

/// Metrics come from state this process maintains as events happen: the
/// tracked in-memory runs and counters bumped at journal appends. A scrape
/// reads no run directory, so its cost does not grow with history.
///
/// The exposition text is output-bound by the aggregate
/// `max_artifact_response_bytes` budget: its exact byte length (including
/// escaped label bytes) is counted without retaining the body, then reserved
/// before the final body is allocated. Per-response oversize fails 413 and
/// aggregate exhaustion fails 503; the reservation stays attached to the body
/// until drop so concurrent retained scrapes share the aggregate bound.
pub(crate) async fn metrics(State(state): State<Arc<AppState>>) -> Result<Response, ApiHttpError> {
    let (live, preempted) = state.service.live_runs().await;
    // Keep labels borrowed through counting and rendering: no generator ID
    // bytes are copied before response admission.
    let export_failures = super::otlp::EXPORT_FAILURES.load(std::sync::atomic::Ordering::Relaxed);
    let rejected_spans = super::otlp::REJECTED_SPANS.load(std::sync::atomic::Ordering::Relaxed);
    service::with_selected_generator_counts(
        state.metrics_policy.generator_limit,
        &state.metrics_policy.pinned_generators,
        |selected, generator_count, settled| {
            metrics_response(
                &live,
                preempted,
                settled,
                selected,
                generator_count,
                export_failures,
                rejected_spans,
                &state.artifact_response_budget,
            )
        },
    )
}

/// Builds the bounded `/metrics` response by counting the exact exposition
/// bytes first, reserving them from the aggregate budget, and then rendering
/// into the reserved body. The single formatter keeps both passes identical.
#[allow(clippy::too_many_arguments)]
fn metrics_response(
    live: &BTreeMap<api::RunStatus, usize>,
    preempted: usize,
    settled: &BTreeMap<&'static str, u64>,
    selected: &[(&str, u64)],
    generator_count: usize,
    export_failures: u64,
    rejected_spans: u64,
    budget: &Arc<crate::server::artifact_response::ArtifactResponseBudget>,
) -> Result<Response, ApiHttpError> {
    let body_len = metrics_body_len(
        live,
        preempted,
        settled,
        selected,
        generator_count,
        export_failures,
        rejected_spans,
    )?;
    let capacity = usize::try_from(body_len)
        .map_err(|_| ApiHttpError::internal("metrics_response", "size_overflow"))?;
    // Reserve before allocating the body: oversize fails 413 and concurrent
    // aggregate exhaustion fails 503 without retaining response bytes.
    let reservation = budget.reserve(body_len)?;
    let mut body = String::with_capacity(capacity);
    render_metrics_body(
        &mut body,
        live,
        preempted,
        settled,
        selected,
        generator_count,
        export_failures,
        rejected_spans,
    )
    .map_err(|_| ApiHttpError::internal("metrics_response", "format_failed"))?;
    if body.len() as u64 != body_len {
        return Err(ApiHttpError::internal(
            "metrics_response",
            "metrics body length mismatch after reservation",
        ));
    }
    Response::builder()
        .status(axum::http::StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )
        .body(reservation.into_body(body.into_bytes()))
        .map_err(|e| ApiHttpError::internal("metrics_response", e))
}

#[derive(Default)]
struct CountingWriter(u64);

impl std::fmt::Write for CountingWriter {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        let bytes = u64::try_from(value.len()).map_err(|_| std::fmt::Error)?;
        self.0 = self.0.checked_add(bytes).ok_or(std::fmt::Error)?;
        Ok(())
    }
}

fn metrics_body_len(
    live: &BTreeMap<api::RunStatus, usize>,
    preempted: usize,
    settled: &BTreeMap<&'static str, u64>,
    selected: &[(&str, u64)],
    generator_count: usize,
    export_failures: u64,
    rejected_spans: u64,
) -> Result<u64, ApiHttpError> {
    let mut counter = CountingWriter::default();
    render_metrics_body(
        &mut counter,
        live,
        preempted,
        settled,
        selected,
        generator_count,
        export_failures,
        rejected_spans,
    )
    .map_err(|_| ApiHttpError::internal("metrics_body_len", "metrics body size overflow"))?;
    Ok(counter.0)
}

/// Writes the exact Prometheus exposition to either the counting writer or
/// the reserved body, including Prometheus label escaping.
#[allow(clippy::too_many_arguments)]
fn render_metrics_body(
    out: &mut impl std::fmt::Write,
    live: &BTreeMap<api::RunStatus, usize>,
    preempted: usize,
    settled: &BTreeMap<&'static str, u64>,
    selected: &[(&str, u64)],
    generator_count: usize,
    export_failures: u64,
    rejected_spans: u64,
) -> std::fmt::Result {
    let count = |status| live.get(&status).copied().unwrap_or(0);
    let active = count(api::RunStatus::Queued) + count(api::RunStatus::Running);
    out.write_str(
        "# HELP runs_total Runs of this process by state: tracked runs now for live states, runs settled since process start for terminal states.\n# TYPE runs_total gauge\n",
    )?;
    writeln!(out, "# TYPE otlp_export_failures_total counter")?;
    writeln!(out, "otlp_export_failures_total {export_failures}")?;
    writeln!(out, "# TYPE otlp_rejected_spans_total counter")?;
    writeln!(out, "otlp_rejected_spans_total {rejected_spans}")?;
    for (status, runs) in live {
        writeln!(out, "runs_total{{state=\"{status}\"}} {runs}")?;
    }
    for (status, runs) in settled {
        writeln!(out, "runs_total{{state=\"{status}\"}} {runs}")?;
    }
    out.write_str("# HELP runs_active Number of queued or running runs.\n")?;
    writeln!(out, "# TYPE runs_active gauge")?;
    writeln!(out, "runs_active {active}")?;
    out.write_str("# HELP runs_queued Number of queued runs.\n")?;
    writeln!(out, "# TYPE runs_queued gauge")?;
    writeln!(out, "runs_queued {}", count(api::RunStatus::Queued))?;
    out.write_str("# HELP runs_waiting Number of runs waiting for interactive input.\n")?;
    writeln!(out, "# TYPE runs_waiting gauge")?;
    writeln!(out, "runs_waiting {}", count(api::RunStatus::Waiting))?;
    out.write_str("# HELP runs_confirming Number of runs waiting for confirmation.\n")?;
    writeln!(out, "# TYPE runs_confirming gauge")?;
    writeln!(out, "runs_confirming {}", count(api::RunStatus::Confirming))?;
    out.write_str("# HELP runs_preempted Number of in-memory runs currently marked preempted.\n")?;
    writeln!(out, "# TYPE runs_preempted gauge")?;
    writeln!(out, "runs_preempted {preempted}")?;
    out.write_str(
        "# HELP generators Distinct generators this process admitted runs for since start.\n",
    )?;
    writeln!(out, "# TYPE generators gauge")?;
    writeln!(out, "generators {generator_count}")?;
    out.write_str(
        "# HELP generator_runs_total Runs this process admitted per generator since start (bounded selection).\n# TYPE generator_runs_total gauge\n",
    )?;
    for &(generator, runs) in selected {
        out.write_str("generator_runs_total{generator=\"")?;
        write_escaped_label(out, generator)?;
        writeln!(out, "\"}} {runs}")?;
    }
    Ok(())
}

fn write_escaped_label(out: &mut impl std::fmt::Write, value: &str) -> std::fmt::Result {
    for character in value.chars() {
        match character {
            '\\' => out.write_str("\\\\")?,
            '"' => out.write_str("\\\"")?,
            '\n' => out.write_str("\\n")?,
            _ => out.write_char(character)?,
        }
    }
    Ok(())
}

#[cfg(test)]
fn select_generator_runs<'a>(
    runs: &'a BTreeMap<String, usize>,
    policy: &MetricsPolicy,
) -> Vec<(&'a str, usize)> {
    service::select_series(runs, policy.generator_limit, &policy.pinned_generators)
}

/// Escapes a Prometheus label value per the text exposition format: only
/// backslash, double quote, and newline have escape sequences.
#[cfg(test)]
fn escape_prometheus_label(value: &str) -> String {
    let mut escaped = String::new();
    write_escaped_label(&mut escaped, value).expect("String formatting is infallible");
    escaped
}

pub(crate) fn constant_time_digest_eq(left: &[u8; 32], right: &[u8; 32]) -> bool {
    left.iter()
        .zip(right)
        .fold(0_u8, |difference, (left, right)| {
            difference | (left ^ right)
        })
        == 0
}

pub(crate) fn loopback_oauth_origins(address: SocketAddr) -> BTreeSet<String> {
    if !address.ip().is_loopback() {
        return BTreeSet::new();
    }
    BTreeSet::from([
        format!("http://{address}"),
        format!("http://localhost:{}", address.port()),
        format!("http://127.0.0.1:{}", address.port()),
        format!("http://[::1]:{}", address.port()),
    ])
}

/// Derives the allowed `Host` values (`host[:port]`) from loopback origins
/// (`scheme://host[:port]`). The server already freezes the origins at boot
/// from the bound address, so no new configuration enters here (E04).
pub(crate) fn allowed_hosts_from_origins(origins: &BTreeSet<String>) -> BTreeSet<String> {
    origins
        .iter()
        .filter_map(|origin| {
            origin
                .strip_prefix("http://")
                .or_else(|| origin.strip_prefix("https://"))
        })
        .map(str::to_string)
        .collect()
}

/// Rejects DNS-rebinding probes on a loopback listener: the `Host` header
/// must be one of the loopback hosts for the bound port, else 403.
/// Non-loopback binds pass through: the operator's reverse proxy owns the
/// `Host` check there. Runs before authentication so a spoofed host never
/// reaches credential timing (E04 fail closed, no new config).
pub(crate) async fn require_loopback_host(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: Next,
) -> Result<Response, ApiHttpError> {
    if state.oauth_origin.is_none() {
        return Ok(next.run(request).await);
    }
    let allowed = allowed_hosts_from_origins(&state.oauth_allowed_origins);
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok());
    match host {
        Some(host) if allowed.contains(host) => Ok(next.run(request).await),
        _ => Err(ApiHttpError::forbidden(
            "request Host is not a loopback address for this server",
        )),
    }
}

pub(crate) async fn reject_unsafe_generator_asset_path(
    request: Request,
    next: Next,
) -> Result<Response, ApiHttpError> {
    if request.method() == Method::GET && unsafe_generator_asset_path(request.uri().path()) {
        return Err(ApiHttpError::bad_request(
            "generator asset path contains an unsafe path component",
        ));
    }
    Ok(next.run(request).await)
}

pub(crate) async fn security_headers_middleware(request: Request, next: Next) -> Response {
    let generator_asset = request.uri().path().starts_with("/api/generators/")
        && request.uri().path().contains("/assets/");
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            if generator_asset {
                "default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self'; img-src 'self' data: blob:; media-src blob:; frame-src blob:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'"
            } else {
                "default-src 'none'; frame-ancestors 'none'"
            },
        ),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
}

pub(crate) fn require_mcp_oauth_origin(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(), ApiHttpError> {
    if state.oauth_origin.is_none() {
        return Err(ApiHttpError::forbidden(
            "MCP OAuth is not available on this listener",
        ));
    }
    if state.oauth_allowed_origins.is_empty() {
        return Err(ApiHttpError::forbidden(
            "MCP OAuth has no allowed loopback origins",
        ));
    }
    if let Some(origin) = headers.get(header::ORIGIN) {
        let origin = origin
            .to_str()
            .map_err(|_| ApiHttpError::forbidden("request Origin is invalid"))?;
        if !state.oauth_allowed_origins.contains(origin) {
            return Err(ApiHttpError::forbidden(
                "cross-origin MCP authorization is not allowed",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use camino::Utf8PathBuf;
    use service::{LocalService, RunStoreMode};
    use std::collections::BTreeMap;

    /// Removes the temp root on drop so a failed assertion cannot leak test
    /// directories (E04).
    struct TempGuard(Utf8PathBuf);
    impl Drop for TempGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(self.0.as_std_path());
        }
    }

    async fn scrape(state: &Arc<AppState>) -> String {
        let response = metrics(State(Arc::clone(state)))
            .await
            .expect("metrics should render");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("metrics body should read");
        String::from_utf8(body.to_vec()).expect("metrics must be UTF-8")
    }

    fn series(body: &str, name: &str) -> u64 {
        body.lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
            .unwrap_or(0)
    }

    fn borrowed_series(series: &[(String, u64)]) -> Vec<(&str, u64)> {
        series
            .iter()
            .map(|(id, count)| (id.as_str(), *count))
            .collect()
    }

    const ASK_MANIFEST: &str = r#"
[generator]
id = "{id}"
name = "Ask"
version = "0.1.0"

[permissions]
fs_read = []
fs_write = []
network = []
side_effects_scope = "invocation"
side_effects = "allowed"
commands = []

[permissions.containers]
enabled = false
[[flow]]
id = "ask"
type = "ask_user"
[flow.params]
content = "Continue?"
options = ["yes"]"#;

    #[tokio::test]
    async fn metrics_follow_run_events_and_never_read_the_run_store() {
        let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("metrics-{}", uuid::Uuid::now_v7()));
        let _temp_guard = TempGuard(root.clone());
        let generators = root.join("generators");
        let runs = root.join("runs");
        // Counters are process-wide and tests share the process: a unique
        // generator id keeps this test's series its own.
        let id = format!("probe-{}", uuid::Uuid::now_v7().as_simple());
        std::fs::create_dir_all(generators.join(&id)).expect("generator dir should create");
        std::fs::write(
            generators.join(&id).join("qcg.toml"),
            ASK_MANIFEST.replace("{id}", &id),
        )
        .expect("slow manifest should write");
        let state = Arc::new(AppState {
            service: LocalService::with_generator_roots_policy_and_store_mode(
                vec![generators.clone()],
                runs.clone(),
                None,
                1,
                policy::DEFAULT_MAX_TRACKED_RUNS,
                RunStoreMode::Exclusive,
                service::ServiceDeploymentPolicy::default(),
            )
            .expect("service should initialize"),
            runs_dir: runs.clone(),
            oauth_origin: None,
            oauth_allowed_origins: Default::default(),
            oauth_callback_url: None,
            idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
            idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
            idempotency_ttl: policy::IDEMPOTENCY_TTL,
            idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
            idempotency_sweep: Default::default(),
            api_token_digest: None,
            artifact_limits: service::ArtifactZipLimits::default(),
            artifact_response_budget:
                crate::server::artifact_response::ArtifactResponseBudget::new(None).unwrap(),
            asset_limit: None,
            max_request_bytes: None,
            metrics_policy: MetricsPolicy::default(),
            shutdown: tokio_util::sync::CancellationToken::new(),
        });
        let run_id = state
            .service
            .start_run(api::StartRun {
                generator_id: id.clone(),
                inputs: BTreeMap::new(),
                ..Default::default()
            })
            .await
            .expect("slow run should start");
        // A corrupt historical run, then no run directory at all: a scrape
        // that touched the store could not succeed.
        std::fs::create_dir_all(runs.join("corrupt-old/meta")).unwrap();
        std::fs::write(runs.join("corrupt-old/meta/journal.jsonl"), "{not json\n").unwrap();
        // The run suspends on a question, so no child process is spawned.
        let live = loop {
            let live = scrape(&state).await;
            if series(&live, "runs_waiting") == 1 {
                break live;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        assert_eq!(series(&live, "runs_active"), 0, "{live}");
        assert_eq!(series(&live, "runs_total{state=\"waiting\"}"), 1, "{live}");
        assert_eq!(series(&live, "runs_confirming"), 0, "{live}");
        assert_eq!(
            series(
                &live,
                &format!("generator_runs_total{{generator=\"{id}\"}}")
            ),
            1,
            "admission moves the per-generator counter: {live}"
        );
        let canceled = series(&live, "runs_total{state=\"canceled\"}");
        let _ = state.service.cancel(run_id).await;
        std::fs::remove_dir_all(&runs).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            let after = scrape(&state).await;
            if series(&after, "runs_total{state=\"canceled\"}") > canceled
                && series(&after, "runs_waiting") == 0
            {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "no settle: {after}");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    #[tokio::test]
    async fn generator_assets_are_readable_without_a_token() {
        use axum::Router;
        use axum::body::Body;
        use axum::routing::get;
        use tower::ServiceExt as _;

        let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("auth-assets-{}", uuid::Uuid::now_v7()));
        let _temp_guard = TempGuard(root.clone());
        let generators = root.join("generators");
        let runs = root.join("runs");
        std::fs::create_dir_all(&generators).expect("generator dir should create");
        let state = Arc::new(AppState {
            service: LocalService::with_generator_roots_policy_and_store_mode(
                vec![generators.clone()],
                runs.clone(),
                None,
                1,
                policy::DEFAULT_MAX_TRACKED_RUNS,
                RunStoreMode::Exclusive,
                service::ServiceDeploymentPolicy::default(),
            )
            .expect("service should initialize"),
            runs_dir: runs.clone(),
            oauth_origin: None,
            oauth_allowed_origins: Default::default(),
            oauth_callback_url: None,
            idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
            idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
            idempotency_ttl: policy::IDEMPOTENCY_TTL,
            idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
            idempotency_sweep: Default::default(),
            api_token_digest: Some(sha256_bytes("secret")),
            artifact_limits: service::ArtifactZipLimits::default(),
            artifact_response_budget:
                crate::server::artifact_response::ArtifactResponseBudget::new(None).unwrap(),
            asset_limit: None,
            max_request_bytes: None,
            metrics_policy: MetricsPolicy::default(),
            shutdown: tokio_util::sync::CancellationToken::new(),
        });
        let app = Router::new()
            .route(
                "/api/generators/{id}/assets/{*path}",
                get(|| async { "asset" }),
            )
            .route("/api/runs", get(|| async { "runs" }))
            .layer(axum::middleware::from_fn_with_state(
                Arc::clone(&state),
                require_api_auth,
            ));
        let request = |uri: &str, authorization: Option<&str>| {
            let mut builder = axum::http::Request::builder().uri(uri);
            if let Some(value) = authorization {
                builder = builder.header(axum::http::header::AUTHORIZATION, value);
            }
            builder.body(Body::empty()).expect("request should build")
        };
        let asset = app
            .clone()
            .oneshot(request("/api/generators/demo/assets/ui/index.html", None))
            .await
            .expect("asset request should respond");
        assert_eq!(
            asset.status(),
            axum::http::StatusCode::OK,
            "the UI shell must load before a token can be entered"
        );
        let unauthenticated = app
            .clone()
            .oneshot(request("/api/runs", None))
            .await
            .expect("run request should respond");
        assert_eq!(
            unauthenticated.status(),
            axum::http::StatusCode::UNAUTHORIZED,
            "JSON APIs must keep requiring the credential"
        );
        let authenticated = app
            .oneshot(request("/api/runs", Some("Bearer secret")))
            .await
            .expect("authenticated request should respond");
        assert_eq!(authenticated.status(), axum::http::StatusCode::OK);
    }

    #[test]
    fn generator_series_respect_nondefault_budget_and_deterministic_order() {
        // Nondefault budget: only the top two survive, ordered by count
        // descending with id tie-breaks.
        let policy = MetricsPolicy {
            generator_limit: 2,
            pinned_generators: Vec::new(),
        };
        let runs: BTreeMap<String, usize> = (0..5)
            .map(|index| (format!("gen-{index:02}"), index))
            .collect();
        let selected = select_generator_runs(&runs, &policy);
        assert_eq!(
            selected,
            vec![("gen-04", 4), ("gen-03", 3)],
            "a nondefault budget must truncate top by count"
        );
        // Ties order deterministically by generator id.
        let tied: BTreeMap<String, usize> = [("b".to_string(), 1), ("a".to_string(), 1)]
            .into_iter()
            .collect();
        assert_eq!(
            select_generator_runs(&tied, &MetricsPolicy::default(),),
            vec![("a", 1), ("b", 1)]
        );
        // Default budget still bounds a chaotic id space.
        let many: BTreeMap<String, usize> = (0..25)
            .map(|index| (format!("gen-{index:02}"), index))
            .collect();
        let top = select_generator_runs(&many, &MetricsPolicy::default());
        assert_eq!(top.len(), policy::DEFAULT_METRICS_GENERATOR_LIMIT);
        assert_eq!(top[0], ("gen-24", 24));
    }

    #[test]
    fn pinned_generators_survive_truncation_deterministically() {
        // A low-volume pinned generator survives even when outside the
        // top-by-count budget; pinned ids lead id-ascending.
        let policy = MetricsPolicy {
            generator_limit: 2,
            pinned_generators: vec!["pinned-low".to_string()],
        };
        let runs: BTreeMap<String, usize> = [
            ("gen-high-a".to_string(), 10),
            ("gen-high-b".to_string(), 9),
            ("pinned-low".to_string(), 1),
        ]
        .into_iter()
        .collect();
        assert_eq!(
            select_generator_runs(&runs, &policy),
            vec![("pinned-low", 1), ("gen-high-a", 10),],
            "the pinned low-volume series must survive truncation"
        );
        // Absent pinned ids never fabricate series, and the budget is
        // never exceeded even when pinned plus inventory overflow it.
        let overflow = MetricsPolicy {
            generator_limit: 1,
            pinned_generators: vec!["a".to_string(), "b".to_string()],
        };
        let runs: BTreeMap<String, usize> = [
            ("a".to_string(), 1),
            ("b".to_string(), 2),
            ("c".to_string(), 99),
        ]
        .into_iter()
        .collect();
        let selected = select_generator_runs(&runs, &overflow);
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].0, "a");
        let missing = MetricsPolicy {
            generator_limit: 1,
            pinned_generators: vec!["absent".to_string()],
        };
        let single: BTreeMap<String, usize> = [("c".to_string(), 5)].into_iter().collect();
        assert_eq!(
            select_generator_runs(&single, &missing),
            vec![("c", 5)],
            "an absent pin must not fabricate a series"
        );
    }

    #[test]
    fn generator_labels_are_escaped() {
        assert_eq!(escape_prometheus_label("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
    }

    #[tokio::test]
    async fn metrics_body_len_matches_rendered_bytes_including_escapes() {
        use std::collections::BTreeMap;
        let mut live: BTreeMap<api::RunStatus, usize> = BTreeMap::new();
        live.insert(api::RunStatus::Queued, 2);
        live.insert(api::RunStatus::Waiting, 1);
        let mut settled: BTreeMap<&'static str, u64> = BTreeMap::new();
        settled.insert("success", 10);
        settled.insert("failed", 0);
        let selected = vec![
            ("plain".to_string(), 3),
            ("a\"b\\c\ndé".to_string(), 7),
            ("x".repeat(1024), 1),
        ];
        let selected_refs = borrowed_series(&selected);
        let counted = metrics_body_len(&live, 1, &settled, &selected_refs, 5, 12, 34)
            .expect("length counting should succeed");
        let budget =
            crate::server::artifact_response::ArtifactResponseBudget::new(Some(counted)).unwrap();
        let response = metrics_response(&live, 1, &settled, &selected_refs, 5, 12, 34, &budget)
            .expect("within-budget scrape should succeed");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        assert_eq!(
            response.headers()[axum::http::header::CONTENT_TYPE],
            "text/plain; version=0.0.4; charset=utf-8"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("metrics body should read");
        assert_eq!(body.len() as u64, counted);
        let text = String::from_utf8(body.to_vec()).expect("metrics must be UTF-8");
        let tricky = "a\"b\\c\nd\u{00e9}";
        let expected_tricky = format!(
            "generator_runs_total{{generator=\"{}\"}} 7\n",
            escape_prometheus_label(tricky)
        );
        assert_eq!(escape_prometheus_label(tricky), "a\\\"b\\\\c\\nd\u{00e9}");
        assert!(
            text.contains(&expected_tricky),
            "escaped label bytes must round-trip: {text}"
        );
        assert!(
            text.contains(&format!(
                "generator_runs_total{{generator=\"{}\"}} 1\n",
                "x".repeat(1024)
            )),
            "long selected label must render fully within budget"
        );
        let mut direct = String::new();
        render_metrics_body(&mut direct, &live, 1, &settled, &selected_refs, 5, 12, 34)
            .expect("String formatting is infallible");
        assert_eq!(direct.len() as u64, counted);
    }

    #[test]
    fn metrics_response_refuses_oversized_label_before_body_allocation() {
        let live: BTreeMap<api::RunStatus, usize> = BTreeMap::new();
        let settled: BTreeMap<&'static str, u64> = BTreeMap::new();
        // Dynamic oversized label: counting needs no body allocation, and the
        // 413 reserve happens before the final body is allocated. A later
        // small scrape on the same budget still succeeds, proving the refusal
        // retained no reservation.
        let huge = "g".repeat(128 * 1024);
        let selected = vec![(huge.as_str(), 1)];
        let counted =
            metrics_body_len(&live, 0, &settled, &selected, 1, 0, 0).expect("counting only");
        let small = vec![("gen-a", 1)];
        let small_len =
            metrics_body_len(&live, 0, &settled, &small, 1, 0, 0).expect("counting only");
        assert!(
            counted > small_len,
            "huge label must dominate the scrape size"
        );
        let tiny =
            crate::server::artifact_response::ArtifactResponseBudget::new(Some(small_len)).unwrap();
        let refused = metrics_response(&live, 0, &settled, &selected, 1, 0, 0, &tiny)
            .expect_err("oversized scrape must fail before body allocation");
        assert_eq!(refused.problem.status, 413);
        assert_eq!(refused.problem.code, "payload_too_large");
        metrics_response(&live, 0, &settled, &small, 1, 0, 0, &tiny)
            .expect("refusal must retain no reservation");
    }

    #[tokio::test]
    async fn metrics_response_aggregate_exhaustion_is_503_and_releases_on_drop() {
        let live: BTreeMap<api::RunStatus, usize> = BTreeMap::new();
        let settled: BTreeMap<&'static str, u64> = BTreeMap::new();
        let selected = vec![("gen-a", 2)];
        let counted = metrics_body_len(&live, 0, &settled, &selected, 1, 0, 0)
            .expect("counting should succeed");
        let budget =
            crate::server::artifact_response::ArtifactResponseBudget::new(Some(counted)).unwrap();
        let first = metrics_response(&live, 0, &settled, &selected, 1, 0, 0, &budget)
            .expect("first scrape should reserve the whole budget");
        let exhausted = metrics_response(&live, 0, &settled, &selected, 1, 0, 0, &budget)
            .expect_err("retained body must exhaust the aggregate budget");
        assert_eq!(exhausted.problem.status, 503);
        // Reservation stays attached until the body drops: releasing the
        // response readmits the next scrape.
        drop(first);
        let retried = metrics_response(&live, 0, &settled, &selected, 1, 0, 0, &budget)
            .expect("dropping the body must release its reservation");
        let body = axum::body::to_bytes(retried.into_body(), usize::MAX)
            .await
            .expect("retried body should read");
        assert_eq!(body.len() as u64, counted);
        drop(body);
        metrics_response(&live, 0, &settled, &selected, 1, 0, 0, &budget)
            .expect("dropping response bytes must release the reservation");
    }

    #[test]
    fn borrowed_selection_never_returns_unselected_oversized_labels() {
        use std::collections::BTreeMap;
        let huge = "h".repeat(64 * 1024);
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        counts.insert(huge.clone(), 0);
        counts.insert("kept".to_string(), 5);
        let policy = MetricsPolicy {
            generator_limit: 1,
            pinned_generators: Vec::new(),
        };
        let selected = select_generator_runs(&counts, &policy);
        assert_eq!(selected, vec![("kept", 5)]);
        // Shared borrowed selector agrees on the same bounded choice.
        let shared = service::select_series(&counts, 1, &[]);
        assert_eq!(shared, vec![("kept", 5)]);
    }

    #[test]
    fn allowed_hosts_derive_from_loopback_origins() {
        let addr: SocketAddr = "127.0.0.1:8080"
            .parse()
            .expect("loopback addr should parse");
        let origins = loopback_oauth_origins(addr);
        let hosts = allowed_hosts_from_origins(&origins);
        assert!(
            hosts.contains("127.0.0.1:8080"),
            "bound host must be allowed: {hosts:?}"
        );
        assert!(
            hosts.contains("localhost:8080"),
            "localhost alias must be allowed: {hosts:?}"
        );
        assert!(
            !hosts.iter().any(|host| host.contains("://")),
            "scheme must be stripped: {hosts:?}"
        );
        assert!(allowed_hosts_from_origins(&BTreeSet::new()).is_empty());
    }

    /// Builds a Host/Origin gate state with explicit frozen OAuth fields.
    fn oauth_gate_state(
        generators: &Utf8PathBuf,
        runs: &Utf8PathBuf,
        oauth_origin: Option<String>,
        oauth_allowed_origins: BTreeSet<String>,
    ) -> Arc<AppState> {
        Arc::new(AppState {
            service: LocalService::with_generator_roots_policy_and_store_mode(
                vec![generators.clone()],
                runs.clone(),
                None,
                1,
                policy::DEFAULT_MAX_TRACKED_RUNS,
                RunStoreMode::Exclusive,
                service::ServiceDeploymentPolicy::default(),
            )
            .expect("service should initialize"),
            runs_dir: runs.clone(),
            oauth_origin,
            oauth_allowed_origins,
            oauth_callback_url: None,
            idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
            idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
            idempotency_ttl: policy::IDEMPOTENCY_TTL,
            idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
            idempotency_sweep: Default::default(),
            api_token_digest: None,
            artifact_limits: service::ArtifactZipLimits::default(),
            artifact_response_budget:
                crate::server::artifact_response::ArtifactResponseBudget::new(None).unwrap(),
            asset_limit: None,
            max_request_bytes: None,
            metrics_policy: MetricsPolicy::default(),
            shutdown: tokio_util::sync::CancellationToken::new(),
        })
    }

    #[tokio::test]
    async fn loopback_host_rejects_spoofed_host() {
        use axum::Router;
        use axum::body::Body;
        use axum::routing::get;
        use tower::ServiceExt as _;

        let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("loopback-host-{}", uuid::Uuid::now_v7()));
        let _temp_guard = TempGuard(root.clone());
        let generators = root.join("generators");
        let runs = root.join("runs");
        std::fs::create_dir_all(&generators).expect("generator dir should create");
        let addr: SocketAddr = "127.0.0.1:8080"
            .parse()
            .expect("loopback addr should parse");
        let state = oauth_gate_state(
            &generators,
            &runs,
            Some(format!("http://{addr}")),
            loopback_oauth_origins(addr),
        );
        let app = Router::new()
            .route("/healthz", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn_with_state(
                Arc::clone(&state),
                require_loopback_host,
            ));
        let request = |host: Option<&str>| {
            let mut builder = axum::http::Request::builder().uri("/healthz");
            if let Some(host) = host {
                builder = builder.header(axum::http::header::HOST, host);
            }
            builder.body(Body::empty()).expect("request should build")
        };
        let ok = app
            .clone()
            .oneshot(request(Some("127.0.0.1:8080")))
            .await
            .expect("allowed host should respond");
        assert_eq!(ok.status(), axum::http::StatusCode::OK);
        let alias = app
            .clone()
            .oneshot(request(Some("localhost:8080")))
            .await
            .expect("localhost alias should respond");
        assert_eq!(alias.status(), axum::http::StatusCode::OK);
        let spoofed = app
            .clone()
            .oneshot(request(Some("evil.com")))
            .await
            .expect("spoofed host should respond");
        assert_eq!(
            spoofed.status(),
            axum::http::StatusCode::FORBIDDEN,
            "DNS-rebinding Host must fail closed"
        );
        let missing = app
            .oneshot(request(None))
            .await
            .expect("missing host should respond");
        assert_eq!(missing.status(), axum::http::StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn loopback_host_accepts_configured_public_origin_only() {
        use axum::Router;
        use axum::body::Body;
        use axum::routing::get;
        use tower::ServiceExt as _;

        let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!(
                "proxy-host-{}-{}",
                uuid::Uuid::now_v7(),
                std::process::id()
            ));
        let _temp_guard = TempGuard(root.clone());
        let generators = root.join("generators");
        let runs = root.join("runs");
        std::fs::create_dir_all(&generators).expect("generator dir should create");
        let addr: SocketAddr = "127.0.0.1:8080".parse().expect("loopback addr");
        let public = "https://qcg.example.com:8443";
        let mut origins = loopback_oauth_origins(addr);
        origins.insert(public.to_string());
        let state = oauth_gate_state(&generators, &runs, Some(public.to_string()), origins);
        let app = Router::new()
            .route("/healthz", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn_with_state(
                Arc::clone(&state),
                require_loopback_host,
            ));
        let request = |host: &str| {
            axum::http::Request::builder()
                .uri("/healthz")
                .header(axum::http::header::HOST, host)
                .body(Body::empty())
                .expect("request should build")
        };
        for host in ["qcg.example.com:8443", "127.0.0.1:8080"] {
            let response = app.clone().oneshot(request(host)).await.unwrap();
            assert_eq!(response.status(), axum::http::StatusCode::OK, "{host}");
        }
        for host in ["evil.example", "qcg.example.com", "qcg.example.com:9443"] {
            let response = app.clone().oneshot(request(host)).await.unwrap();
            assert_eq!(
                response.status(),
                axum::http::StatusCode::FORBIDDEN,
                "unconfigured Host must fail closed: {host}"
            );
        }
    }

    #[test]
    fn mcp_oauth_origin_stays_exact_with_a_public_origin() {
        let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!(
                "oauth-origin-{}-{}",
                uuid::Uuid::now_v7(),
                std::process::id()
            ));
        let _temp_guard = TempGuard(root.clone());
        let generators = root.join("generators");
        let runs = root.join("runs");
        std::fs::create_dir_all(&generators).expect("generator dir should create");
        let public = "https://qcg.example.com:8443";
        let state = oauth_gate_state(
            &generators,
            &runs,
            Some(public.to_string()),
            BTreeSet::from([public.to_string()]),
        );
        let headers = |origin: Option<&str>| {
            let mut headers = HeaderMap::new();
            if let Some(origin) = origin {
                headers.insert(
                    header::ORIGIN,
                    origin.parse().expect("origin should be a header value"),
                );
            }
            headers
        };
        assert!(require_mcp_oauth_origin(&state, &headers(Some(public))).is_ok());
        assert!(require_mcp_oauth_origin(&state, &headers(None)).is_ok());
        for origin in [
            Some("https://evil.example"),
            Some("http://qcg.example.com:8443"),
            Some("https://qcg.example.com:8443/path"),
        ] {
            let error = require_mcp_oauth_origin(&state, &headers(origin)).unwrap_err();
            assert_eq!(error.problem.status, 403, "{origin:?}");
        }
    }
}
