use super::config::{AppState, ServerConfig};
use super::generators::{
    describe_generator, healthz, list_generators, llm_catalog, openapi, read_generator_asset,
};
use super::mcp::{
    cancel_pending_mcp_authorization, clear_mcp_authorization, complete_mcp_authorization,
    list_mcp_servers, start_mcp_authorization,
};
use super::middleware::{
    loopback_oauth_origins, metrics, reject_unsafe_generator_asset_path, require_api_auth,
    require_loopback_host, security_headers_middleware, sha256_bytes,
};
use super::rate_limit::{RateLimitOverflow, RateLimitPolicy, RateLimiter, enforce_rate_limit};
use super::run_detail::{
    answer_run, cancel_run_from_path, confirm_run, delete_run, dispatch_fallback, invalidate_run,
    read_artifact, read_artifacts_zip, read_cost_metrics, read_journal, read_run_bundle,
    run_artifacts, run_diagnostics, run_events, run_queue_position, run_snapshot,
};
use super::runs::{continue_run, fork_run, list_runs, start_run};
use anyhow::Result;
use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::http::HeaderValue;
use axum::http::Method;
#[cfg(feature = "server-cors")]
use axum::http::header;
use axum::middleware as axum_middleware;
use axum::routing::{get, put};
#[cfg(feature = "server-cors")]
use policy::IDEMPOTENCY_HEADER;
use service::LocalService;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
#[cfg(feature = "server-cors")]
use tower_http::cors::CorsLayer;
pub async fn serve_with_listener(
    config: ServerConfig,
    listener: tokio::net::TcpListener,
) -> Result<SocketAddr> {
    let boot = resolve_server_boot(&config).map_err(|detail| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("invalid server configuration: {detail}"),
        )
    })?;
    let settle = boot.policy.shutdown_settle;
    serve_with_resolved_boot_and_deadline(boot, config, listener, settle).await
}

/// Serve a preflighted boot after the caller binds and announces readiness.
/// The provider runtime is carried from preflight, so the run store cannot be
/// created using a registry different from the one that passed validation.
pub async fn serve_with_resolved_boot(
    boot: ResolvedServerBoot,
    config: ServerConfig,
    listener: tokio::net::TcpListener,
) -> Result<SocketAddr> {
    let settle = boot.policy.shutdown_settle;
    serve_with_resolved_boot_and_deadline(boot, config, listener, settle).await
}

/// Safe startup refusal categories. Provider loader detail remains internal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerBootError {
    InvalidProvidersRegistry,
    InvalidConfiguration(String),
}

impl std::fmt::Display for ServerBootError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidProvidersRegistry => formatter
                .write_str("invalid providers registry: check providers registry file is valid"),
            Self::InvalidConfiguration(detail) => formatter.write_str(detail),
        }
    }
}

impl std::error::Error for ServerBootError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedServerPolicy {
    pub container_timeouts: policy::ContainerTimeouts,
    /// Exact public HTTPS origin for MCP OAuth behind a TLS reverse proxy;
    /// `None` keeps the loopback-only fallback.
    pub oauth_public_origin: Option<String>,
    pub read_cache_max_bytes: usize,
    pub idempotency_timing: super::idempotency::config::IdempotencyTiming,
    pub idempotency_ttl: std::time::Duration,
    pub idempotency_max_entries: usize,
    pub idempotency_sweep_interval: std::time::Duration,
    pub idempotency_sweep_max_entries: usize,
    pub max_total_steps: Option<usize>,
    pub validated_cors: Vec<HeaderValue>,
    pub auto_gc: bool,
    pub preemption_enabled: bool,
    pub elapsed_budget_mode: policy::ElapsedBudgetMode,
    pub preemption_mode: policy::PreemptionMode,
    pub preemption_queue_position: policy::PreemptionQueuePosition,
    /// Frozen rate limit: None is unthrottled; Some buckets anonymous/trusted identities only.
    pub rate_limit: Option<RateLimitPolicy>,
    /// Deployment audit floor resolved at boot (E04 freeze).
    pub audit_floor: policy::AuditFloor,
    /// Frozen resident OTLP traces and (independently) metrics settings.
    pub otlp: Option<super::otlp::OtlpConfig>,
    pub otlp_metrics: Option<super::otlp_metrics::OtlpMetricsConfig>,
    /// Retention sweep policy resolved at boot (E04 freeze).
    pub gc_keep: usize,
    pub gc_keep_failed: usize,
    pub gc_interval_secs: u64,
    pub gc_retry_attempts: u32,
    pub gc_retry_delay_ms: u32,
    /// Parallel wave cap; `None` uses the CPU count.
    pub max_parallel_steps: Option<usize>,
    /// Metrics cardinality policy resolved at boot (E04 freeze).
    pub metrics_policy: super::middleware::MetricsPolicy,
    /// Per-run live broadcast channel capacity.
    pub live_event_channel_capacity: usize,
    /// Shared-mode journal follow cadence, in milliseconds.
    pub journal_poll_interval_millis: u64,
    /// Directory scan cap for run and generator roots.
    pub max_directory_scan_entries: usize,
    /// Shared-store abandoned-run rescan cadence, in seconds.
    pub shared_store_rescan_secs: u64,
    /// Seconds between queued-run resumes, pre-execution journal-observation
    /// retries, and retries of suspended runs marked after failed reconciliation.
    pub queued_resumer_secs: u64,
    /// `SHUTDOWN_DRAIN_SECS` policy value (default 30, range 1..=3600):
    /// HTTP drain time before settlement proceeds.
    pub shutdown_drain: std::time::Duration,
    /// `SHUTDOWN_SETTLE_SECS` policy value (default 150, range 1..=3600,
    /// and at least the drain value): outer settlement deadline after drain.
    pub shutdown_settle: std::time::Duration,
    /// Per-task grace (`SHUTDOWN_TASK_GRACE_SECS`, default 5, range 0..=3600).
    /// The outer settlement deadline remains authoritative when shorter.
    pub shutdown_task_grace: std::time::Duration,
}
fn reject_zero_explicit_max(config: &ServerConfig) -> Result<(), String> {
    if config.max_request_bytes == Some(0) {
        return Err("max_request_bytes must be greater than zero when set".into());
    }
    if config.max_artifact_bytes == Some(0) {
        return Err("max_artifact_bytes must be greater than zero when set".into());
    }
    if config.max_artifact_response_bytes == Some(0) {
        return Err("max_artifact_response_bytes must be greater than zero when set".into());
    }
    if config.max_artifact_entries == Some(0) {
        return Err("max_artifact_entries must be greater than zero when set".into());
    }
    if config.max_asset_bytes == Some(0) {
        return Err("max_asset_bytes must be greater than zero when set".into());
    }
    Ok(())
}
/// Resolves the exact public HTTPS origin MCP OAuth uses behind a TLS
/// reverse proxy. Unset keeps today's loopback-only behavior. A malformed
/// value refuses boot instead of silently widening the accepted origins.
fn resolve_oauth_public_origin() -> Result<Option<String>, String> {
    // Keep startup errors static so the origin is never echoed.
    policy::read_env_value("OAUTH_PUBLIC_ORIGIN")
        .map_err(|_| "invalid OAUTH_PUBLIC_ORIGIN: must be Unicode".to_string())?
        .as_deref()
        .map(parse_oauth_public_origin)
        .transpose()
}

/// Parses one strict HTTPS origin: no whitespace, userinfo, path beyond the
/// root, query, or fragment. `Url` lowercases the host and keeps an explicit
/// port; its single serialized trailing slash is trimmed so callback URLs
/// and exact Origin/Host comparisons stay canonical.
fn parse_oauth_public_origin(value: &str) -> Result<String, String> {
    // The error never echoes `value`: it may carry credentials or tokens.
    // Callers get a static, actionable category instead of the raw origin.
    let invalid = || {
        "invalid OAUTH_PUBLIC_ORIGIN: must be an absolute HTTPS origin with no whitespace, userinfo, path, query, or fragment"
            .to_string()
    };
    if value.is_empty() || value.chars().any(char::is_whitespace) {
        return Err(invalid());
    }
    let parsed = url::Url::parse(value).map_err(|_| invalid())?;
    if parsed.scheme() != "https"
        || parsed.host_str().is_none_or(str::is_empty)
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !matches!(parsed.path(), "" | "/")
    {
        return Err(invalid());
    }
    Ok(parsed
        .as_str()
        .strip_suffix('/')
        .unwrap_or(parsed.as_str())
        .to_string())
}

/// Resolves server policy only. Serving must use [`resolve_server_boot`],
/// which also loads and carries the authoritative provider runtime.
pub fn resolve_server_policy(config: &ServerConfig) -> Result<ResolvedServerPolicy, String> {
    resolve_server_policy_with_container_timeouts(config, policy::ContainerTimeouts::from_env()?)
}
/// Resolve server policy with the daemon bundle already frozen by CLI startup.
pub fn resolve_server_policy_with_container_timeouts(
    config: &ServerConfig,
    container_timeouts: policy::ContainerTimeouts,
) -> Result<ResolvedServerPolicy, String> {
    // Policy-only resolution parses and validates the registry. Full server
    // boot carries the resolved runtime (and its explicit limits) from
    // preflight.
    service::resolve_operational_limits(config.providers_path.as_deref()).map_err(|_| {
        "invalid providers registry: check providers registry file is valid".to_string()
    })?;
    resolve_server_policy_after_registry(config, container_timeouts)
}

fn resolve_server_policy_after_registry(
    config: &ServerConfig,
    container_timeouts: policy::ContainerTimeouts,
) -> Result<ResolvedServerPolicy, String> {
    let oauth_public_origin = resolve_oauth_public_origin()?;
    let idempotency_timing = super::idempotency::config::IdempotencyTiming::resolve()?;
    let idempotency_ttl = super::idempotency::effective_idempotency_ttl()
        .map_err(|detail| format!("invalid idempotency configuration: {detail}"))?;
    let idempotency_max_entries = super::idempotency::effective_idempotency_max_entries()
        .map_err(|detail| format!("invalid idempotency configuration: {detail}"))?;
    let idempotency_sweep_interval =
        super::idempotency::config::effective_idempotency_sweep_interval()?;
    let idempotency_sweep_max_entries =
        super::idempotency::config::effective_idempotency_sweep_max_entries()?;
    let max_total_steps = super::config::effective_max_total_steps(config.max_total_steps)
        .map_err(|detail| format!("invalid max_total_steps step budget configuration: {detail}"))?;
    let validated_cors = parse_cors_origins(&config.cors_origins)
        .map_err(|detail| format!("invalid CORS configuration: {detail}"))?;
    let auto_gc = policy::parse_bool_env("AUTO_GC", true)
        .map_err(|detail| format!("invalid GC configuration: {detail}"))?;
    let preemption_enabled = policy::parse_bool_env("PREEMPTION", true)
        .map_err(|detail| format!("invalid preemption configuration: {detail}"))?;
    let elapsed_budget_mode = policy::ElapsedBudgetMode::from_env("ELAPSED_BUDGET_MODE")?;
    let preemption_mode = policy::PreemptionMode::from_env("PREEMPTION_MODE")?;
    let preemption_queue_position =
        policy::PreemptionQueuePosition::from_env("PREEMPTION_QUEUE_POSITION")?;
    // Unset rps disables rate limiting; invalid/incomplete combinations refuse boot.
    let rate_limit = super::rate_limit::resolve_rate_limit_policy()
        .map_err(|detail| format!("invalid rate limit configuration: {detail}"))?;
    let metrics_policy = super::middleware::resolve_metrics_policy()
        .map_err(|detail| format!("invalid metrics configuration: {detail}"))?;
    let (otlp, otlp_metrics) = super::otlp::resolve_otlp_config()?;
    // Bounded store knobs: strict positive integers, resolved once. The live
    // channel capacity shares its resolver with the CLI startup path.
    let live_event_channel_capacity = service::ServiceDeploymentPolicy::default()
        .with_live_event_channel_capacity_env()?
        .live_event_channel_capacity;
    let journal_poll_interval_millis = policy::parse_bounded_env(
        "JOURNAL_POLL_INTERVAL_MS",
        policy::JOURNAL_POLL_INTERVAL_MILLIS,
        policy::MIN_JOURNAL_POLL_INTERVAL_MILLIS,
        policy::MAX_JOURNAL_POLL_INTERVAL_MILLIS,
    )?;
    // All sweep paths share one resolved retention count/scan budget.
    let retention = policy::RetentionPolicy::from_env()?;
    let gc_defaults = service::ServiceDeploymentPolicy::default();
    let gc_retry_attempts = policy::parse_bounded_env(
        "GC_RETRY_ATTEMPTS",
        gc_defaults.gc_retry_attempts.into(),
        1,
        u32::MAX.into(),
    )? as u32;
    let gc_retry_delay_ms = policy::parse_bounded_env(
        "GC_RETRY_DELAY_MS",
        gc_defaults.gc_retry_delay_ms.into(),
        0,
        u32::MAX.into(),
    )? as u32;
    let shared_store_rescan_secs = policy::parse_bounded_env(
        "SHARED_RESCAN_SECS",
        policy::DEFAULT_STORE_RESCAN_SECS,
        policy::MIN_STORE_RESCAN_SECS,
        policy::MAX_STORE_RESCAN_SECS,
    )?;
    let queued_resumer_secs = policy::parse_bounded_env(
        "QUEUED_RESUMER_SECS",
        policy::DEFAULT_QUEUED_RESUMER_SECS,
        policy::MIN_STORE_RESCAN_SECS,
        policy::MAX_STORE_RESCAN_SECS,
    )?;
    let shutdown_drain = std::time::Duration::from_secs(policy::parse_bounded_env(
        "SHUTDOWN_DRAIN_SECS",
        30,
        policy::MIN_SHUTDOWN_PHASE_SECS,
        policy::MAX_SHUTDOWN_PHASE_SECS,
    )?);
    let shutdown_settle = std::time::Duration::from_secs(policy::parse_bounded_env(
        "SHUTDOWN_SETTLE_SECS",
        150,
        policy::MIN_SHUTDOWN_PHASE_SECS,
        policy::MAX_SHUTDOWN_PHASE_SECS,
    )?);
    let shutdown_task_grace = std::time::Duration::from_secs(policy::parse_bounded_env(
        "SHUTDOWN_TASK_GRACE_SECS",
        5,
        0,
        3600,
    )?);
    if shutdown_settle < shutdown_drain {
        return Err("SHUTDOWN_SETTLE_SECS must be at least SHUTDOWN_DRAIN_SECS".to_string());
    }
    let max_parallel_steps = match std::env::var("MAX_PARALLEL_STEPS") {
        Err(_) => None,
        Ok(value) => match value.parse::<usize>() {
            Ok(parsed) if parsed >= 1 => Some(parsed),
            _ => {
                return Err(format!(
                    "invalid MAX_PARALLEL_STEPS `{value}`: must be an integer of at least 1"
                ));
            }
        },
    };
    let read_cache_max_bytes =
        policy::parse_positive_env("READ_CACHE_MAX_BYTES", policy::DEFAULT_READ_CACHE_BYTES)?;
    let gc_interval_secs = match std::env::var("GC_INTERVAL_SECS") {
        Err(_) => policy::DEFAULT_GC_INTERVAL_SECS,
        Ok(value) => match value.parse::<u64>() {
            Ok(seconds) if seconds >= 60 => seconds,
            _ => {
                return Err(format!(
                    "invalid GC_INTERVAL_SECS `{value}`: must be an integer of at least 60"
                ));
            }
        },
    };
    // Audit floor: strict values only, never a silent truthy/falsy fold.
    let audit_floor = match std::env::var("AUDIT_FLOOR") {
        Err(_) => policy::AuditFloor::Minimal,
        Ok(value) => match value.to_ascii_lowercase().as_str() {
            "minimal" => policy::AuditFloor::Minimal,
            "standard" => policy::AuditFloor::Standard,
            _ => {
                return Err(format!(
                    "invalid AUDIT_FLOOR `{value}`: must be `minimal` or `standard`"
                ));
            }
        },
    };
    // Run-slot bounds: process-local capacity, not access control (E04).
    // Upper bounds fail closed so an absurd flag cannot OOM the tracker.
    // Rationale: max_active_runs caps live engine tasks plus their permits
    // and channels (one 512-slot broadcast plus one task slot per run);
    // 65536 bounds that residency under ~tens of GB worst case instead of
    // unbounded growth. max_tracked_runs caps retained RunRecords (memory
    // map plus rehydrated state); 1000000 bounds the map itself. Both are
    // OOM guards, not tuned capacity targets: defaults stay 8 / 4096
    // (`policy::limits`). Retuning either bound must re-justify the
    // residency math here.
    if config.max_active_runs == 0 {
        return Err("max_active_runs must be greater than zero".into());
    }
    if config.max_active_runs > 65_536 {
        return Err("max_active_runs must be at most 65536".into());
    }
    if config.max_tracked_runs < config.max_active_runs {
        return Err(format!(
            "max_tracked_runs must be at least max_active_runs ({})",
            config.max_active_runs
        ));
    }
    if config.max_tracked_runs == 0 {
        return Err("max_tracked_runs must be greater than zero".into());
    }
    if config.max_tracked_runs > 1_000_000 {
        return Err("max_tracked_runs must be at most 1000000".into());
    }
    // Validate explicit limits before service construction. Omitted values
    // use each knob's documented default (or no limit where documented);
    // explicit zero would block the feature, so it refuses boot (E04).
    reject_zero_explicit_max(config)?;
    // Run-store mode is an exhaustive enum: every variant is explicitly
    // accepted here so adding a variant forces a boot decision (E04).
    match config.run_store_mode {
        service::RunStoreMode::Exclusive | service::RunStoreMode::SharedFilesystem => {}
    }
    // Directory knobs: non-empty paths only. Existence and lockability are
    // decided at service construction (still before router/resume/resident
    // start, with zero recovery on refusal); an empty path would silently
    // resolve to the process cwd, so it refuses here (E04).
    if config.generators_dir.as_str().is_empty() {
        return Err("generators_dir must not be empty".into());
    }
    if config.runs_dir.as_str().is_empty() {
        return Err("runs_dir must not be empty".into());
    }
    for extra in &config.extra_generators_dirs {
        if extra.as_str().is_empty() {
            return Err("extra_generators_dirs must not contain an empty path".into());
        }
    }
    // Providers path: an empty explicit path would silently fall back to
    // another registry, so it refuses here. Full startup preflight resolves
    // the explicit or environment registry before binding and run-store setup.
    if let Some(providers_path) = &config.providers_path
        && providers_path.as_str().is_empty()
    {
        return Err("providers_path must not be empty when set".into());
    }
    // Bearer token: an empty explicit token would never authenticate yet
    // looks configured, so it refuses here. The digest is computed from the
    // exact configured value after this check (E04).
    if let Some(token) = &config.api_token
        && token.is_empty()
    {
        return Err("api_token must not be empty when set".into());
    }
    Ok(ResolvedServerPolicy {
        container_timeouts,
        oauth_public_origin,
        metrics_policy,
        read_cache_max_bytes,
        idempotency_timing,
        idempotency_ttl,
        idempotency_max_entries,
        idempotency_sweep_interval,
        idempotency_sweep_max_entries,
        max_total_steps,
        validated_cors,
        auto_gc,
        preemption_enabled,
        elapsed_budget_mode,
        preemption_mode,
        preemption_queue_position,
        rate_limit,
        audit_floor,
        otlp,
        otlp_metrics,
        gc_keep: retention.keep,
        gc_keep_failed: retention.keep_failed,
        gc_interval_secs,
        gc_retry_attempts,
        gc_retry_delay_ms,
        max_parallel_steps,
        live_event_channel_capacity,
        journal_poll_interval_millis,
        max_directory_scan_entries: retention.max_scan_entries,
        shared_store_rescan_secs,
        queued_resumer_secs,
        shutdown_drain,
        shutdown_settle,
        shutdown_task_grace,
    })
}

/// A validated server configuration and the exact provider runtime it loaded.
/// Carrying the runtime prevents a later service load from disagreeing with
/// startup preflight or delaying a registry refusal until after binding.
#[derive(Debug, Clone)]
pub struct ResolvedServerBoot {
    policy: ResolvedServerPolicy,
    provider_runtime: Arc<service::LlmRuntime>,
}

impl ResolvedServerBoot {
    /// The frozen server settings resolved alongside the provider runtime.
    pub fn policy(&self) -> &ResolvedServerPolicy {
        &self.policy
    }

    /// The exact provider runtime resolved during preflight, including its
    /// operational limits and container timeouts.
    pub fn provider_runtime(&self) -> Arc<service::LlmRuntime> {
        Arc::clone(&self.provider_runtime)
    }
}

/// Fully validates server configuration and the provider registry before bind.
pub fn resolve_server_boot(config: &ServerConfig) -> Result<ResolvedServerBoot, ServerBootError> {
    let container_timeouts =
        policy::ContainerTimeouts::from_env().map_err(ServerBootError::InvalidConfiguration)?;
    resolve_server_boot_with_container_timeouts(config, container_timeouts)
}

/// Resolves a complete boot with container timeouts already frozen by the caller.
pub fn resolve_server_boot_with_container_timeouts(
    config: &ServerConfig,
    container_timeouts: policy::ContainerTimeouts,
) -> Result<ResolvedServerBoot, ServerBootError> {
    if config
        .providers_path
        .as_ref()
        .is_some_and(|path| path.as_str().is_empty())
    {
        return Err(ServerBootError::InvalidConfiguration(
            "providers_path must not be empty when set".into(),
        ));
    }
    let provider_runtime = service::load_llm_runtime_with_container_timeouts(
        config.providers_path.as_deref(),
        container_timeouts,
    )
    .map_err(|_| ServerBootError::InvalidProvidersRegistry)?;
    let policy = resolve_server_policy_after_registry(config, container_timeouts)
        .map_err(ServerBootError::InvalidConfiguration)?;
    Ok(ResolvedServerBoot {
        policy,
        provider_runtime,
    })
}

/// Derives the frozen MCP OAuth state from the bound address and the
/// optional public origin. Loopback aliases come only from the bound port;
/// a configured public origin contributes exactly one accepted Origin/Host
/// and is also the callback origin. No other origin enters this set.
fn oauth_state_for_listener(
    actual_addr: SocketAddr,
    public_origin: Option<&str>,
) -> (Option<String>, BTreeSet<String>, Option<String>) {
    let oauth_origin = public_origin.map(str::to_string).or_else(|| {
        actual_addr
            .ip()
            .is_loopback()
            .then(|| format!("http://{actual_addr}"))
    });
    let mut oauth_allowed_origins = loopback_oauth_origins(actual_addr);
    if let Some(origin) = public_origin {
        oauth_allowed_origins.insert(origin.to_string());
    }
    let oauth_callback_url = oauth_origin
        .as_ref()
        .map(|origin| format!("{origin}/api/mcp/oauth/callback"));
    (oauth_origin, oauth_allowed_origins, oauth_callback_url)
}

/// Builds the service from the frozen server policy and config: the single
/// policy-to-service handoff for every serve boot. Construct with frozen
/// policy; post-construction setters could race recovery (E04).
pub fn build_service_from_resolved_boot(
    boot: &ResolvedServerBoot,
    config: &ServerConfig,
) -> Result<LocalService, service::ServiceError> {
    build_service_from_policy_and_runtime(&boot.policy, config, Arc::clone(&boot.provider_runtime))
}

fn build_service_from_policy_and_runtime(
    policy: &ResolvedServerPolicy,
    config: &ServerConfig,
    provider_runtime: Arc<service::LlmRuntime>,
) -> Result<LocalService, service::ServiceError> {
    let mut roots = vec![config.generators_dir.clone()];
    roots.extend(config.extra_generators_dirs.clone());
    LocalService::with_generator_roots_policy_and_store_mode_and_runtime(
        roots,
        config.runs_dir.clone(),
        provider_runtime,
        config.max_active_runs,
        config.max_tracked_runs,
        config.run_store_mode,
        service::ServiceDeploymentPolicy {
            container_timeouts: policy.container_timeouts,
            read_cache_max_bytes: policy.read_cache_max_bytes,
            max_total_steps: policy.max_total_steps,
            preemption_enabled: policy.preemption_enabled,
            elapsed_budget_mode: policy.elapsed_budget_mode,
            preemption_mode: policy.preemption_mode,
            preemption_queue_position: policy.preemption_queue_position,
            audit_floor: policy.audit_floor,
            gc_keep: policy.gc_keep,
            gc_keep_failed: policy.gc_keep_failed,
            gc_interval_secs: policy.gc_interval_secs,
            gc_retry_attempts: policy.gc_retry_attempts,
            gc_retry_delay_ms: policy.gc_retry_delay_ms,
            max_parallel_steps: policy.max_parallel_steps,
            parallel_compatibility: Default::default(),
            live_event_channel_capacity: policy.live_event_channel_capacity,
            journal_poll_interval_millis: policy.journal_poll_interval_millis,
            max_directory_scan_entries: policy.max_directory_scan_entries,
            shared_store_rescan_secs: policy.shared_store_rescan_secs,
            queued_resumer_secs: policy.queued_resumer_secs,
        },
    )
}

async fn serve_with_resolved_boot_and_deadline(
    boot: ResolvedServerBoot,
    config: ServerConfig,
    listener: tokio::net::TcpListener,
    shutdown_deadline: std::time::Duration,
) -> Result<SocketAddr> {
    // The caller already bound the listener; local_addr occupies no new port.
    // Frozen policy and provider runtime both came from preflight (E04).
    let ResolvedServerBoot {
        policy,
        provider_runtime,
    } = boot;
    let actual_addr = listener.local_addr()?;
    // The frozen policy was validated before the service is created: a
    // misconfigured boot fails before acquiring the run-store lock or
    // creating directories, with zero recovered side effects and no
    // resident task left behind (E04). Host-resolved operational policy
    // lives here, not inside the service: automatic GC, priority
    // preemption, and idempotency retention are startup choices with
    // explicit environment overrides (3.2). Invalid knobs refuse to boot
    // instead of degrading silently.
    let service = build_service_from_policy_and_runtime(&policy, &config, provider_runtime)?;
    let ResolvedServerPolicy {
        oauth_public_origin,
        metrics_policy,
        idempotency_timing,
        idempotency_ttl,
        idempotency_max_entries,
        idempotency_sweep_interval,
        idempotency_sweep_max_entries,
        max_total_steps,
        validated_cors,
        auto_gc,
        preemption_enabled,
        preemption_mode,
        preemption_queue_position,
        rate_limit,
        otlp,
        otlp_metrics,
        shutdown_drain,
        shutdown_task_grace,
        ..
    } = policy;
    tracing::info!(
        idempotency_ttl_secs = idempotency_ttl.as_secs(),
        idempotency_max_entries,
        idempotency_sweep_interval_secs = idempotency_sweep_interval.as_secs(),
        idempotency_sweep_max_entries,
        max_request_bytes = super::config::effective_max_request_bytes(config.max_request_bytes),
        max_total_steps = max_total_steps,
        auto_gc,
        preemption_enabled,
        ?preemption_mode,
        ?preemption_queue_position,
        rate_limit_rps = rate_limit.as_ref().map(|policy| policy.rps),
        rate_limit_burst = rate_limit.as_ref().map(|policy| policy.burst),
        rate_limit_max_identities = rate_limit.as_ref().map(|policy| policy.max_identities),
        rate_limit_overflow = rate_limit
            .as_ref()
            .map(|policy| match policy.overflow {
                RateLimitOverflow::FoldAnonymous => "fold",
                RateLimitOverflow::RejectNew => "reject",
            })
            .unwrap_or("off"),
        metrics_generator_limit = metrics_policy.generator_limit,
        metrics_pinned_generators = metrics_policy.pinned_generators.len(),
        validated_cors_origins = validated_cors.len(),
        otlp = otlp
            .as_ref()
            .map(|config| config.redacted_endpoint())
            .unwrap_or_default(),
        "effective server policy",
    );
    // Refuse a second exporter before recovery starts. Shared peers can
    // still serve this store as long as they do not enable metrics export.
    let otlp_metrics = otlp_metrics
        .map(|config_policy| {
            super::otlp_metrics::MetricsLease::acquire(&config.runs_dir)
                .map(|lease| (config_policy, lease))
        })
        .transpose()
        .map_err(anyhow::Error::msg)?;
    let (oauth_origin, oauth_allowed_origins, oauth_callback_url) =
        oauth_state_for_listener(actual_addr, oauth_public_origin.as_deref());
    // One shutdown token for both the server surface and the service
    // itself: an embedded service alone must still be stoppable, and a
    // cancelled token must reach resident tasks, SSE, and admissions
    // without a second source of truth (E05).
    let shutdown = service.shutdown_token();
    let state = Arc::new(AppState {
        service,
        runs_dir: config.runs_dir.clone(),
        oauth_origin,
        oauth_allowed_origins,
        oauth_callback_url,
        idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
        // Freeze the already-validated boot policy: requests never re-read
        // the environment (E04).
        idempotency_timing,
        idempotency_ttl,
        idempotency_max_entries,
        idempotency_sweep: Arc::new(super::idempotency::durable::IdempotencySweep::new(
            idempotency_sweep_interval,
            idempotency_sweep_max_entries,
        )),
        api_token_digest: config.api_token.as_deref().map(sha256_bytes),
        artifact_limits: service::ArtifactZipLimits {
            max_bytes: config.max_artifact_bytes,
            max_entries: config.max_artifact_entries,
        },
        artifact_response_budget: super::artifact_response::ArtifactResponseBudget::new(
            config.max_artifact_response_bytes,
        )
        .map_err(anyhow::Error::msg)?,
        asset_limit: config.max_asset_bytes,
        max_request_bytes: config.max_request_bytes,
        // Freeze the already-resolved metrics policy: scrapes never
        // re-read the environment (E04).
        metrics_policy,
        shutdown: shutdown.clone(),
    });
    // Router construction is the last fallible initialization step. It must
    // complete before recovery or resident tasks start so a refused boot
    // has no recovered side effects (E04). The validated CORS values from
    // above flow in; the router never re-parses (E04). On failure the
    // service drops here with its lock released; directories are never
    // removed (they may hold foreign runs), only the lock fd is released.
    let app = build_router(&state, &config, &validated_cors, rate_limit)?;
    let service = state.service.clone();
    // Install the SIGTERM handler before recovery runs or resident tasks
    // start: a broken signal setup must refuse the boot with nothing
    // running yet, instead of relying on abort-path cleanup after engines
    // already spawned (E05).
    #[cfg(unix)]
    let terminate = install_terminate_signal()
        .map_err(|error| anyhow::anyhow!("failed to install SIGTERM handler: {error}"))?;
    // All deployment policy was resolved before service creation and the
    // router is ready: recovered runs are admitted before the resident
    // maintenance tasks start, so the first GC and resumer pass cannot
    // race the recovery admission (E04).
    service.resume_recovered_runs().await;
    let mut tasks = ResidentTasks::start(&service, &shutdown, auto_gc);
    let maintenance = Arc::clone(&state.idempotency_sweep);
    let runs = state.runs_dir.clone();
    let stop = shutdown.clone();
    let handle = tokio::spawn(async move {
        maintenance.run(runs, idempotency_ttl, stop).await;
        Ok(())
    });
    tasks.abort_handles.push(handle.abort_handle());
    tasks.handles.push(handle);
    // Resident OTLP export: best-effort delivery, cancelled by the shared
    // shutdown token, never on the run execution path. Owned by
    // ResidentTasks so an outer-deadline timeout aborts and joins it like
    // every other resident (F01).
    if let Some(otlp) = otlp {
        tasks.spawn_otlp(super::otlp::run_exporter(Arc::clone(&state), otlp));
    }
    if let Some((config, lease)) = otlp_metrics {
        let export_state = Arc::clone(&state);
        let handle = tokio::spawn(async move {
            super::otlp_metrics::run_exporter(export_state, config, lease).await;
            Ok(())
        });
        tasks.abort_handles.push(handle.abort_handle());
        tasks.handles.push(handle);
    }
    tracing::info!(service = %policy::default_service_name(), %actual_addr, "server listening");
    // Single shutdown initiation (E05): every path below converges on
    // `initiate_shutdown`, which cancels the single shared token owned by
    // the service (`mark_shutting_down` cancels this same token; the two
    // are one shutdown state, not two APIs). The signal future must not own
    // a service clone: axum runs it in a detached task that outlives an
    // aborted serve future, so a clone here would pin the run-store lock
    // forever and rebuilding on the same directory would fail after abort
    // (E05). Cancelling the shared token is exactly what
    // `mark_shutting_down` does, without the ownership.
    let shutdown_at_signal = shutdown.clone();
    // Normal operation is unbounded (F01): no timeout wraps the serve
    // future itself. The drain timeout starts only after the shutdown
    // signal fires. Before the signal the server runs indefinitely; after
    // the signal in-flight connections have `shutdown_drain` to drain
    // before shutdown proceeds anyway.
    let serve_grand = axum::serve(listener, app).with_graceful_shutdown(async move {
        #[cfg(unix)]
        shutdown_signal(terminate).await;
        #[cfg(not(unix))]
        shutdown_signal().await;
        // Completing this future stops accepting new connections and
        // starts the HTTP drain. Initiating shutdown here rejects new
        // mutating requests, closes SSE streams, and makes the service
        // refuse internal admissions from the same moment (E05).
        initiate_shutdown(&shutdown_at_signal);
    });
    // `WithGracefulShutdown` is `IntoFuture` but not `Future`: wrap it so
    // `select!` and the drain-only `timeout` share one future object.
    let mut serve_future = Box::pin(async move { serve_grand.await });
    let serve_result: std::io::Result<()> = tokio::select! {
        result = &mut serve_future => result,
        _ = shutdown.cancelled() => {
            // Shutdown was initiated externally (e.g. service-level
            // cancellation) before the OS signal future completed.
            // The graceful-shutdown future is now draining; bound only
            // the drain phase from this point.
            match tokio::time::timeout(shutdown_drain, serve_future).await {
                Ok(result) => result,
                Err(_) => {
                    tracing::warn!(
                        diagnostic_code = "http_drain_timeout",
                        operation = "drain_http", listener = %actual_addr, cause = "timeout",
                        drain_secs = shutdown_drain.as_secs(),
                        "HTTP drain exceeded its timeout; proceeding to shutdown"
                    );
                    Ok(())
                }
            }
        }
    };
    // Serving returned, so the shutdown signal fired (or the listener
    // failed): converge on the same shutdown state through the single
    // initiation above (E05). `mark_shutting_down` would cancel this same
    // token; calling the single helper keeps one initiation path.
    initiate_shutdown(&shutdown);
    // HTTP is drained. Stop the resident execution sources and converge
    // active runs and external cleanups under one global deadline, so the
    // outer guarantee also covers resident join time. Resident join and run
    // convergence run concurrently: serializing them would let one consume
    // the other's settlement budget (E05). Failures and deadline
    // overruns are returned to the embedding host instead of being logged
    // and swallowed (E05).
    let outcome = settle_shutdown_with_deadline(
        tasks,
        shutdown_task_grace,
        shutdown_deadline,
        service.shutdown_active_runs(),
    )
    .await;
    // Report both failures when serving and shutdown both fail: returning
    // early on the serve error would silently drop the shutdown error
    // (E05). Helper failures keep their original host-facing text,
    // including the distinct deadline combination.
    match (outcome, serve_result.err()) {
        (Ok(()), None) => {}
        (Ok(()), Some(serve_error)) => return Err(serve_error.into()),
        (Err(error), None) => return Err(error),
        (Err(error), Some(serve_error)) => {
            if error.downcast_ref::<ShutdownDeadline>().is_some() {
                anyhow::bail!(
                    "server failed: {serve_error}; graceful shutdown exceeded its {}s deadline",
                    shutdown_deadline.as_secs()
                );
            }
            anyhow::bail!("server failed: {serve_error}; shutdown also failed: {error}");
        }
    }
    Ok(actual_addr)
}
// Frozen shutdown budgets bound drain + settlement; task grace stays within
// settlement, never extending the total.
/// Single shutdown initiation for the serve path (E05): cancels the shared
/// token owned by the service. `LocalService::mark_shutting_down`
/// cancels this same token; serve calls only this helper so the token is
/// never initiated through two APIs that could drift. Idempotent: calling
/// twice (signal + post-serve) converges on one cancelled state.
fn initiate_shutdown(shutdown: &CancellationToken) {
    shutdown.cancel();
}
/// Owns the server's resident maintenance tasks. `Drop` aborts them and
/// every engine task, so an aborted or panicking serve future cannot leak
/// resumers or runs that hold service clones and the run-store lock (E05).
struct ResidentTasks {
    handles: Vec<tokio::task::JoinHandle<Result<(), service::ServiceError>>>,
    /// Abort handles for every resident task, retained for the lifetime of
    /// this struct (F01). Waiters move the original `JoinHandle` inside so
    /// `handles` is drained during graceful shutdown; aborting only the
    /// waiter would drop the inner handle (detach) without stopping the
    /// original task. These abort handles let `Drop` stop the originals
    /// even after the waiters were aborted by an outer-deadline timeout.
    abort_handles: Vec<tokio::task::AbortHandle>,
    /// Grace waiters spawned by `shutdown`. Kept on the struct (not in a
    /// local) so `Drop` can abort them on the abort path: dropping a bare
    /// `JoinSet` would detach waiter tasks that own resident handles and
    /// leak them past an outer-deadline timeout (E05).
    waiters: tokio::task::JoinSet<Result<(), String>>,
    /// Service handle for abort-path engine cleanup. Unit tests that only
    /// exercise handle bookkeeping leave this empty (E05).
    service: Option<LocalService>,
    /// OTLP exporter handle owned like every other resident (F01). Kept
    /// separate because its output type differs from the service tasks.
    otlp_handle: Option<tokio::task::JoinHandle<()>>,
    otlp_abort: Option<tokio::task::AbortHandle>,
}
impl ResidentTasks {
    fn start(service: &LocalService, shutdown: &CancellationToken, auto_gc: bool) -> Self {
        let mut handles = Vec::new();
        if let Some(handle) = service.start_shared_store_recovery(shutdown.clone()) {
            handles.push(handle);
        }
        handles.push(service.start_queued_resumer(shutdown.clone()));
        if let Some(handle) = service.start_catalog_refresh(shutdown.clone()) {
            handles.push(handle);
        }
        if auto_gc && let Some(handle) = service.start_retention_gc(shutdown.clone()) {
            handles.push(handle);
        }
        let abort_handles = handles.iter().map(|h| h.abort_handle()).collect();
        Self {
            handles,
            abort_handles,
            waiters: tokio::task::JoinSet::new(),
            service: Some(service.clone()),
            otlp_handle: None,
            otlp_abort: None,
        }
    }
    /// Takes ownership of the OTLP exporter task so shutdown and abort
    /// paths join it like every other resident (F01).
    fn spawn_otlp(&mut self, future: impl std::future::Future<Output = ()> + Send + 'static) {
        let handle = tokio::spawn(future);
        self.otlp_abort = Some(handle.abort_handle());
        self.otlp_handle = Some(handle);
    }
    /// Borrow so the abort guard survives until both resident joins and run
    /// settlement finish; the shared helper disarms engine cleanup only after
    /// both sides complete (H04).
    async fn shutdown(&mut self, grace: std::time::Duration) -> Result<()> {
        // The shared token is already cancelled. Join every task concurrently
        // under its configured grace, bounded by the outer settlement deadline.
        // Abort and join wedged async wrappers; spawn_blocking work may outlive
        // them. Return all task failures rather than claiming clean success.
        // Retain waiters on self so Drop aborts them if the outer deadline wins.
        for mut handle in self.handles.drain(..) {
            self.waiters.spawn(async move {
                let task_id = handle.id();
                match tokio::time::timeout(grace, &mut handle).await {
                    Err(_) => {
                        handle.abort();
                        // Confirm wrapper termination so no resident task
                        // retains its service clone/run-store lock after grace
                        // (F01); blocking work may outlive the wrapper.
                        let _ = handle.await;
                        tracing::warn!(
                            diagnostic_code = "resident_task_grace_exceeded",
                            operation = "shutdown_resident_task", task_id = %task_id,
                            cause = "timeout", grace_ms = grace.as_millis(),
                            "resident task exceeded the shutdown grace period; aborted"
                        );
                        Err("resident task exceeded the shutdown grace period".to_string())
                    }
                    Ok(Err(join_error)) => {
                        tracing::warn!(
                            diagnostic_code = "resident_task_join_failed",
                            operation = "shutdown_resident_task", task_id = %task_id,
                            cause = super::error::join_cause(&join_error),
                            "resident task failed during shutdown"
                        );
                        Err("resident task failed during shutdown".to_string())
                    }
                    Ok(Ok(Err(task_error))) => {
                        tracing::warn!(
                            diagnostic_code = "resident_task_failed",
                            operation = "shutdown_resident_task", task_id = %task_id,
                            cause = %super::error::service_cause(&task_error),
                            "resident task ended with an error"
                        );
                        Err("resident task ended with an error".to_string())
                    }
                    Ok(Ok(Ok(()))) => Ok(()),
                }
            });
        }
        if let Some(mut otlp) = self.otlp_handle.take() {
            self.waiters.spawn(async move {
                let task_id = otlp.id();
                match tokio::time::timeout(grace, &mut otlp).await {
                    Err(_) => {
                        otlp.abort();
                        let _ = otlp.await;
                        tracing::warn!(
                            diagnostic_code = "otlp_exporter_grace_exceeded",
                            operation = "shutdown_otlp_exporter", task_id = %task_id,
                            cause = "timeout", grace_ms = grace.as_millis(),
                            "OTLP exporter exceeded the shutdown grace period; aborted"
                        );
                        Err("OTLP exporter exceeded the shutdown grace period".to_string())
                    }
                    Ok(Err(join_error)) if !join_error.is_cancelled() => {
                        tracing::warn!(
                            diagnostic_code = "otlp_exporter_join_failed",
                            operation = "shutdown_otlp_exporter", task_id = %task_id,
                            cause = super::error::join_cause(&join_error),
                            "OTLP exporter failed during shutdown"
                        );

                        Err("OTLP exporter failed during shutdown".to_string())
                    }
                    _ => Ok(()),
                }
            });
        }
        let mut failures: Vec<String> = Vec::new();
        while let Some(outcome) = self.waiters.join_next().await {
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(detail)) => {
                    failures.push(detail);
                }
                Err(join_error) => {
                    tracing::warn!(
                        diagnostic_code = "resident_task_waiter_failed",
                        operation = "join_shutdown_waiter", task_id = %join_error.id(),
                        cause = super::error::join_cause(&join_error),
                        "resident task waiter failed during shutdown"
                    );
                    failures.push("resident task waiter failed during shutdown".to_string());
                }
            }
        }
        // Every failure is reported, not just the first: concurrent task
        // failures must all reach the embedding host (E05).
        match failures.len() {
            0 => Ok(()),
            1 => Err(anyhow::anyhow!(failures.pop().unwrap_or_default())),
            count => Err(anyhow::anyhow!(
                "{count} resident tasks failed during shutdown: {}",
                failures.join("; ")
            )),
        }
    }
    /// H04: disarms the abort-path engine cleanup after BOTH resident join
    /// and run settlement complete. Called once by the shared shutdown helper
    /// after the `join!`; the abort path (outer deadline, serve abort) never calls
    /// it, so forced recovery still fires there.
    fn disarm_engine_cleanup(&mut self) {
        self.service = None;
    }
}
impl Drop for ResidentTasks {
    fn drop(&mut self) {
        // Abort-path cleanup (H04): the graceful path disarms via
        // `disarm_engine_cleanup` only after BOTH resident join and run
        // settlement complete, so this fires solely on the abort path
        // (serve abort/panic, including an outer-deadline timeout which
        // drops the shutdown future holding this struct). Without it
        // the per-run engine tasks keep their service clones (and the
        // run-store lock) alive forever, and rebuilding on the same
        // directory fails (E05). Both the waiter set and the resident
        // handles are aborted explicitly: dropping a `JoinSet` alone
        // would detach them.
        if let Some(service) = &self.service {
            service.abort_all_engine_tasks();
        }
        self.waiters.abort_all();
        // Abort the original resident tasks via retained abort handles
        // (F01): `handles` may already be drained into waiters, and
        // aborting only the waiter would detach the original task.
        for abort in &self.abort_handles {
            abort.abort();
        }
        for handle in &self.handles {
            handle.abort();
        }
        if let Some(abort) = &self.otlp_abort {
            abort.abort();
        }
        if let Some(handle) = &self.otlp_handle {
            handle.abort();
        }
    }
}
/// Deadline failure from the shared shutdown orchestration (H04/E05). A
/// typed error preserves the exact embedding-host message whether or not
/// serving also failed, without matching on formatted error text.
#[derive(Debug)]
struct ShutdownDeadline(std::time::Duration);
impl std::fmt::Display for ShutdownDeadline {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "graceful shutdown exceeded its {}s deadline",
            self.0.as_secs()
        )
    }
}
impl std::error::Error for ShutdownDeadline {}

/// Single owner of the production shutdown order (H04/E05): under one outer
/// deadline, join resident shutdown and run settlement concurrently, disarm
/// engine cleanup only after BOTH sides complete, and return task/run
/// failures to the caller. If the deadline wins, `tasks` is dropped without
/// disarming so `Drop` aborts residents and engine tasks instead of leaving
/// them detached. `tasks` is owned here so production and the shutdown tests
/// exercise this exact sequence; the settlement future is generic so tests
/// can gate or wedge it deterministically.
async fn settle_shutdown_with_deadline<F, E>(
    mut tasks: ResidentTasks,
    grace: std::time::Duration,
    deadline: std::time::Duration,
    run_settlement: F,
) -> Result<()>
where
    F: std::future::Future<Output = std::result::Result<(), E>>,
    E: Into<anyhow::Error>,
{
    match tokio::time::timeout(deadline, async {
        let (tasks_result, runs_result) = tokio::join!(tasks.shutdown(grace), run_settlement);
        // H04: only successful run settlement proves every engine task has
        // converged. On a settlement error, leave the guard armed so Drop
        // performs best-effort abort cleanup for any runs not settled. The timeout path also
        // drops `tasks` without reaching this line.
        if runs_result.is_ok() {
            tasks.disarm_engine_cleanup();
        }
        tasks_result?;
        runs_result.map_err(Into::into)
    })
    .await
    {
        Ok(result) => result,
        Err(_) => Err(anyhow::Error::new(ShutdownDeadline(deadline))),
    }
}
pub(crate) fn build_router(
    state: &Arc<AppState>,
    config: &ServerConfig,
    validated_cors: &[HeaderValue],
    rate_limit: Option<RateLimitPolicy>,
) -> Result<Router> {
    // Defense in depth for direct callers that skip `resolve_server_policy`:
    // zero explicit-max knobs refuse here (post-service, pre-recovery) with
    // zero recovery, matching the boot-policy refusal (E04). The resolved
    // path already refused these before service construction; this guards
    // direct `build_router` use via the single shared helper above.
    reject_zero_explicit_max(config).map_err(anyhow::Error::msg)?;
    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/metrics", get(metrics))
        .route("/api/openapi.json", get(openapi))
        .route("/api/generators", get(list_generators))
        .route("/api/llm/catalog", get(llm_catalog))
        .route("/api/generators/{id}", get(describe_generator))
        .route(
            "/api/generators/{id}/assets/{*path}",
            get(read_generator_asset),
        )
        .route("/api/mcp/servers", get(list_mcp_servers))
        .route(
            "/api/mcp/servers/{id}/authorization",
            axum::routing::post(start_mcp_authorization).delete(clear_mcp_authorization),
        )
        .route(
            "/api/mcp/servers/{id}/authorization/pending",
            axum::routing::delete(cancel_pending_mcp_authorization),
        )
        .route("/api/mcp/oauth/callback", get(complete_mcp_authorization))
        .route("/api/runs", get(list_runs).post(start_run))
        .route(
            "/api/runs/{id}",
            get(run_snapshot)
                .post(cancel_run_from_path)
                .delete(delete_run),
        )
        .route(
            "/api/runs/{id}/invalidation",
            axum::routing::post(invalidate_run),
        )
        .route("/api/runs/{id}/fork", axum::routing::post(fork_run))
        .route("/api/runs/{id}/continue", axum::routing::post(continue_run))
        .route("/api/runs/{id}/questions/{qid}", put(answer_run))
        .route("/api/runs/{id}/confirmations/{cid}", put(confirm_run))
        .route("/api/runs/{id}/events", get(run_events))
        .route("/api/runs/{id}/artifacts", get(run_artifacts))
        .route("/api/runs/{id}/artifacts.zip", get(read_artifacts_zip))
        .route("/api/runs/{id}/bundle", get(read_run_bundle))
        .route("/api/runs/{id}/artifacts/{*path}", get(read_artifact))
        .route("/api/runs/{id}/journal", get(read_journal))
        .route("/api/runs/{id}/metrics", get(read_cost_metrics))
        .route("/api/runs/{id}/queue-position", get(run_queue_position))
        .route("/api/runs/{id}/diagnostics", get(run_diagnostics))
        .fallback(dispatch_fallback)
        // Axum `Router::layer` is onion ordered: the last `layer` call is
        // the outermost middleware and runs first. Auth is layered before
        // the shutdown gate so the shutdown gate is outermost and runs
        // before auth. Shutdown refusal therefore precedes authentication,
        // so draining returns 503 without leaking timing about credentials
        // (E05). The rate limit layer is layered after auth and immediately
        // inside the shutdown gate: draining still answers 503 before the
        // limiter can answer 429, while the limiter covers unauthenticated
        // floods with a shared anonymous bucket and splits only verified
        // identity (F10). The loopback Host check is layered outside auth so
        // a spoofed Host is rejected before credential timing.
        .layer(axum_middleware::from_fn(reject_unsafe_generator_asset_path))
        .layer(axum_middleware::from_fn(security_headers_middleware))
        .layer(axum_middleware::from_fn_with_state(
            Arc::clone(state),
            require_api_auth,
        ))
        .layer(axum_middleware::from_fn_with_state(
            Arc::clone(state),
            require_loopback_host,
        ));
    let app = match rate_limit {
        Some(policy) => {
            let limiter = RateLimiter::with_expected_digest(policy, state.api_token_digest);
            app.layer(axum_middleware::from_fn_with_state(
                Arc::new(limiter),
                enforce_rate_limit,
            ))
        }
        None => app,
    };
    let mut app = app
        .layer(axum_middleware::from_fn_with_state(
            Arc::clone(state),
            reject_mutating_requests_during_shutdown,
        ))
        .with_state(Arc::clone(state));
    // Fail-closed default: omitted means `policy::DEFAULT_MAX_REQUEST_BYTES`
    // (Axum's 2 MiB secure default), never unlimited. The explicit flag
    // overrides the default, including larger values.
    let effective_max_request_bytes =
        super::config::effective_max_request_bytes(config.max_request_bytes);
    app = app.layer(DefaultBodyLimit::max(effective_max_request_bytes));
    // The validated origins from the single parse above flow in; an empty
    // list means no layer. The router never parses strings itself (E04).
    let app = if !validated_cors.is_empty() {
        apply_cors_layer(app, validated_cors)?
    } else {
        app
    };
    Ok(app)
}
/// Single CORS parser: strings become validated header values exactly once
/// per boot or router build, and the validated values flow into layer
/// construction so no second parse exists (E04). Validation is semantic,
/// not just header syntax: origins must be `http(s)://host[:port]` without
/// path, query, or fragment, so a syntactically valid header like
/// `https://example.com/evil` cannot boot (E04). Refusals are static
/// categories that never echo the configured value or parser detail.
pub(crate) fn parse_cors_origins(cors_origins: &[String]) -> Result<Vec<HeaderValue>, String> {
    #[cfg(not(feature = "server-cors"))]
    if !cors_origins.is_empty() {
        return Err(
            "CORS origins are configured, but this build disables the `server-cors` cargo feature"
                .to_string(),
        );
    }
    let mut validated = Vec::with_capacity(cors_origins.len());
    for origin in cors_origins {
        // Startup errors never echo the configured value or the header
        // parser detail: every refusal below is a static, actionable
        // category (E04).
        origin
            .parse::<HeaderValue>()
            .map_err(|_| "invalid CORS origin: invalid header syntax".to_string())?;
        // Semantic check beyond header syntax (E04).
        let lower = origin.to_ascii_lowercase();
        let rest = lower
            .strip_prefix("http://")
            .or_else(|| lower.strip_prefix("https://"))
            .ok_or_else(|| {
                "invalid CORS origin: unsupported scheme (must start with http:// or https://)"
                    .to_string()
            })?;
        // Semantic check beyond header syntax (E04). Userinfo is refused
        // so `https://evil@example.com` cannot smuggle credentials or
        // mislead an allowlist comparison.
        if rest.contains('@') {
            return Err("invalid CORS origin: userinfo is not allowed".to_string());
        }
        if rest.is_empty()
            || rest.contains('/')
            || rest.contains('?')
            || rest.contains('#')
            || rest.contains(' ')
        {
            return Err(
                "invalid CORS origin: path, query, fragment, or whitespace is not allowed (expected scheme + host[:port])"
                    .to_string(),
            );
        }
        // A present port must be numeric; `https://host:abc` is refused
        // instead of passed to the CORS layer (E04). Bracketed IPv6
        // literals (`[::1]`, `[::1]:8080`) are exempt from the suffix
        // check up to the closing bracket.
        let port_part = if let Some(stripped) = rest.strip_prefix('[') {
            match stripped.find(']') {
                Some(end) => {
                    let after = &stripped[end + 1..];
                    after.strip_prefix(':')
                }
                None => {
                    return Err("invalid CORS origin: malformed IPv6 literal".to_string());
                }
            }
        } else if rest.contains(':') {
            rest.rsplit(':').next()
        } else {
            None
        };
        if let Some(port) = port_part
            && (port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err("invalid CORS origin: port must be numeric".to_string());
        }
        // Normalize to lowercase so the layer compares against the
        // lowercase origin browsers actually send (E04). Duplicates are
        // collapsed after normalization so the allowlist holds each origin
        // once: a duplicated flag/env entry cannot widen layer semantics
        // (E04).
        let normalized = lower
            .parse::<HeaderValue>()
            .map_err(|_| "invalid CORS origin: invalid header syntax".to_string())?;
        if !validated.contains(&normalized) {
            validated.push(normalized);
        }
    }
    Ok(validated)
}
#[cfg(feature = "server-cors")]
fn apply_cors_layer(app: Router, validated_cors: &[HeaderValue]) -> Result<Router> {
    // No parsing here: the caller parsed once and passes validated values
    // (E04).
    Ok(app.layer(
        CorsLayer::new()
            .allow_origin(tower_http::cors::AllowOrigin::list(validated_cors.to_vec()))
            .allow_headers([
                header::AUTHORIZATION,
                header::CONTENT_TYPE,
                header::HeaderName::from_static(IDEMPOTENCY_HEADER),
                header::HeaderName::from_static("x-qcg-package-sha256"),
                header::HeaderName::from_static("last-event-id"),
                header::IF_NONE_MATCH,
                header::IF_RANGE,
                header::RANGE,
            ])
            .expose_headers([
                header::ETAG,
                header::LOCATION,
                header::RETRY_AFTER,
                header::CONTENT_DISPOSITION,
                header::CONTENT_RANGE,
                header::ACCEPT_RANGES,
            ])
            .allow_methods([
                Method::GET,
                Method::POST,
                Method::PUT,
                Method::DELETE,
                Method::OPTIONS,
            ]),
    ))
}
#[cfg(not(feature = "server-cors"))]
fn apply_cors_layer(_app: Router, validated_cors: &[HeaderValue]) -> Result<Router> {
    if !validated_cors.is_empty() {
        anyhow::bail!(
            "CORS origins are configured, but this build disables the `server-cors` cargo feature"
        );
    }
    Ok(_app)
}
/// Rejects new mutating API work once graceful shutdown has started so the
/// drain phase cannot admit runs the shutdown snapshot never saw (E05).
/// The refusal uses the JSON problem shape like every other API error, so
/// clients never branch on content type during drain (E05).
async fn reject_mutating_requests_during_shutdown(
    axum::extract::State(state): axum::extract::State<Arc<AppState>>,
    request: axum::extract::Request,
    next: axum_middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    if state.shutdown.is_cancelled()
        && matches!(
            request.method(),
            &Method::POST | &Method::PUT | &Method::PATCH | &Method::DELETE
        )
    {
        return super::error::ApiHttpError::service_unavailable("server is shutting down")
            .into_response();
    }
    let route = request
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .cloned();
    let response = next.run(request);
    match route {
        Some(route) => super::error::ROUTE.scope(route, response).await,
        None => response.await,
    }
}
/// Installs the SIGTERM handler up front so a broken signal setup fails
/// the boot instead of silently degrading graceful shutdown later (E05).
#[cfg(unix)]
fn install_terminate_signal() -> Result<tokio::signal::unix::Signal, std::io::Error> {
    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
}
fn signal_error(operation: &str, signal: &str, error: std::io::Error) {
    tracing::error!(
        diagnostic_code = "shutdown_signal_failed",
        operation, signal, cause = %super::error::io_cause(&error),
        "shutdown signal handler failed"
    );
}
/// Waits for a shutdown signal. Stopping new work, stopping resident tasks,
/// and settling active runs are the caller's ordered responsibility, so the
/// library never calls `process::exit` and embedded hosts observe graceful
/// HTTP drain (A09/E05). A Ctrl-C wait failure still proceeds to shutdown
/// (fail-safe: stopping is always safer than hanging).
#[cfg(unix)]
pub(crate) async fn shutdown_signal(mut terminate: tokio::signal::unix::Signal) {
    tokio::select! {
        result = tokio::signal::ctrl_c() => {
            if let Err(error) = result {
                signal_error("wait_signal", "Ctrl-C", error);
            }
        }
        _ = terminate.recv() => {}
    }
}
/// Waits for a shutdown signal (non-Unix variant of [`shutdown_signal`]).
/// Platform matrix (E05, documented in `docs/operations.md`):
/// Unix waits for Ctrl-C or SIGTERM; Windows waits for Ctrl-C plus the
/// console/service controls tokio exposes (`ctrl_close`, `ctrl_break`)
/// as the SIGTERM equivalents; other
/// targets wait for Ctrl-C only. A wait failure still proceeds to shutdown
/// (fail-safe: stopping is always safer than hanging).
#[cfg(not(unix))]
pub(crate) async fn shutdown_signal() {
    #[cfg(windows)]
    {
        let close = match tokio::signal::windows::ctrl_close() {
            Ok(signal) => Some(signal),
            Err(error) => {
                signal_error("install_signal", "Ctrl-Close", error);
                None
            }
        };
        let brk = match tokio::signal::windows::ctrl_break() {
            Ok(signal) => Some(signal),
            Err(error) => {
                signal_error("install_signal", "Ctrl-Break", error);
                None
            }
        };
        // Installed handlers race below in `windows_shutdown_signal`.
        windows_shutdown_signal(close, brk).await;
    }
    #[cfg(not(windows))]
    {
        if let Err(error) = tokio::signal::ctrl_c().await {
            signal_error("wait_signal", "Ctrl-C", error);
        }
    }
}
/// Windows SIGTERM-equivalent wait (E05): Ctrl-C plus console/service
/// controls. Each installed handler races; a missing handler (install
/// failure above) is skipped, never a hang. Separated for unit clarity;
/// `shutdown_signal` owns installation, this owns the wait.
#[cfg(all(not(unix), windows))]
async fn windows_shutdown_signal(
    mut close: Option<tokio::signal::windows::CtrlClose>,
    mut brk: Option<tokio::signal::windows::CtrlBreak>,
) {
    tokio::select! {
        result = tokio::signal::ctrl_c() => {
            if let Err(error) = result {
                signal_error("wait_signal", "Ctrl-C", error);
            }
        }
        _ = async {
            match close.as_mut() {
                Some(signal) => { signal.recv().await; }
                None => std::future::pending::<()>().await,
            }
        } => {}
        _ = async {
            match brk.as_mut() {
                Some(signal) => { signal.recv().await; }
                None => std::future::pending::<()>().await,
            }
        } => {}
    }
}
#[cfg(test)]
mod tests;
