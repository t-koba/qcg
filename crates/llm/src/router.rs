use async_trait::async_trait;
use camino::{Utf8Path, Utf8PathBuf};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::mpsc;
use tokio::time::{Duration, timeout};

use crate::catalog::CatalogService;
use crate::http_provider::HttpProvider;
use crate::provider::{
    FakeLlmProvider, LlmProvider, LlmRuntime, ModelPricing, ModelSelection, ProvidersFile,
};
use crate::search::SearchRuntime;
use crate::types::{
    Capabilities, ChatRequest, ChatResponse, ChatStreamEvent, LlmError, LlmErrorKind,
};
use crate::{RetryAction, RetryObserver};

#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("providers registry file was not found; looked at:\n{paths}")]
    NotFound { paths: String },
    #[error("failed to read providers registry `{path}`: {source}")]
    Read {
        path: Utf8PathBuf,
        source: std::io::Error,
    },
    #[error("failed to parse providers registry `{path}`: {message}")]
    Parse { path: Utf8PathBuf, message: String },
    #[error("{message}")]
    Invalid { message: String },
}

impl RegistryError {
    pub fn is_not_found(&self) -> bool {
        matches!(self, RegistryError::NotFound { .. })
    }
}

pub struct LlmRouter {
    pub(crate) providers: BTreeMap<String, Arc<dyn LlmProvider>>,
    pub(crate) default_model: Option<ModelSelection>,
    pub(crate) search: SearchRuntime,
    pub(crate) mcp: mcp::McpRuntime,
    pub(crate) catalog: Arc<CatalogService>,
}

impl std::fmt::Debug for LlmRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LlmRouter")
            .field("provider_ids", &self.provider_ids())
            .field("default_model", &self.default_model)
            .field("search", &self.search)
            .field("mcp", &self.mcp)
            .field("catalog", &self.catalog)
            .finish()
    }
}

impl LlmRouter {
    pub fn load(explicit: Option<&Utf8Path>) -> Result<Self, RegistryError> {
        if let Some(path) = explicit {
            // An explicit registry is authoritative: never fall back.
            if !path.is_file() {
                return Err(RegistryError::NotFound {
                    paths: format!("- {path}"),
                });
            }
            return Self::from_file(path);
        }
        let candidates = candidate_paths(true);
        for candidate in &candidates {
            if candidate.is_file() {
                return Self::from_file(candidate);
            }
        }
        Err(RegistryError::NotFound {
            paths: candidates
                .iter()
                .map(|path| format!("- {path}"))
                .collect::<Vec<_>>()
                .join("\n"),
        })
    }

    /// Loads the registry like [`LlmRouter::load`] but reports a missing file
    /// as `Ok(None)` when neither the caller nor the `PROVIDERS`
    /// environment variable named it explicitly. Callers use this to keep
    /// LLM-free workflows running and to surface guided configuration errors
    /// only when an LLM node is actually reached.
    pub fn load_optional(explicit: Option<&Utf8Path>) -> Result<Option<Self>, RegistryError> {
        if let Some(path) = explicit {
            return Self::load(Some(path)).map(Some);
        }
        if let Some(env_path) = std::env::var_os("PROVIDERS") {
            // The environment override is authoritative as well.
            let path =
                Utf8PathBuf::from_path_buf(std::path::PathBuf::from(&env_path)).map_err(|_| {
                    RegistryError::Invalid {
                        message: format!("`PROVIDERS` is not valid UTF-8: {env_path:?}"),
                    }
                })?;
            return Self::load(Some(path.as_path())).map(Some);
        }
        for candidate in candidate_paths(false) {
            if candidate.is_file() {
                return Self::from_file(&candidate).map(Some);
            }
        }
        Ok(None)
    }

    /// Installs `[operational_limits]` from the providers registry before any
    /// contract is validated. This is the boot choke point for CLI local runs
    /// and `serve`: it resolves the same registry file as [`Self::load_optional`]
    /// and installs its deployment ceiling so a tightened or raised ceiling is
    /// already effective when `Contract::load` runs. A missing file is a no-op
    /// (the later registry load reports a missing explicit or `PROVIDERS`
    /// path, and policy resolution reports an empty path); a file that exists
    /// but is unreadable or unparsable refuses boot fail-closed. Repeated
    /// installation of the same value is a no-op; a conflicting value is
    /// refused instead of changing policy mid-process.
    pub fn preload_operational_limits(explicit: Option<&Utf8Path>) -> Result<(), RegistryError> {
        if let Some(path) = explicit {
            return Self::install_limits_from_file(path);
        }
        if let Some(env_path) = std::env::var_os("PROVIDERS") {
            let path =
                Utf8PathBuf::from_path_buf(std::path::PathBuf::from(&env_path)).map_err(|_| {
                    RegistryError::Invalid {
                        message: format!("`PROVIDERS` is not valid UTF-8: {env_path:?}"),
                    }
                })?;
            return Self::install_limits_from_file(path.as_path());
        }
        for candidate in candidate_paths(false) {
            if candidate.is_file() {
                return Self::install_limits_from_file(&candidate);
            }
        }
        Ok(())
    }

    fn install_limits_from_file(path: &Utf8Path) -> Result<(), RegistryError> {
        // Missing files are a no-op here: the later `load_optional` /
        // `load_llm_runtime` reports a missing explicit or `PROVIDERS` path,
        // and `resolve_server_policy` reports an empty path. Preload only
        // refuses a file that exists but is unreadable or unparsable, so a
        // tightened or raised ceiling is installed before validation without
        // moving the existing missing-file failure later in boot.
        if path.as_str().is_empty() || !path.is_file() {
            return Ok(());
        }
        let read_error = |source| RegistryError::Read {
            path: path.to_path_buf(),
            source,
        };
        let mut file = File::open(path).map_err(read_error)?;
        let metadata = file.metadata().map_err(read_error)?;
        if !metadata.is_file() {
            return Err(RegistryError::Invalid {
                message: format!("providers registry `{path}` is not a regular file"),
            });
        }
        let mut bytes = Vec::new();
        file.by_ref().read_to_end(&mut bytes).map_err(read_error)?;
        let text = String::from_utf8(bytes).map_err(|error| RegistryError::Invalid {
            message: format!("providers registry `{path}` is not valid UTF-8: {error}"),
        })?;
        let parse_error = |message| RegistryError::Parse {
            path: path.to_path_buf(),
            message,
        };
        let file = ProvidersFile::parse(&text).map_err(parse_error)?;
        if let Some(limits) = file.operational_limits {
            policy::set_deployment_operational_limits(limits).map_err(parse_error)?;
        }
        Ok(())
    }

    pub fn from_file(path: &Utf8Path) -> Result<Self, RegistryError> {
        let text = read_registry_text(path)?;
        Self::from_str_at(&text, path)
    }

    /// Resolves standalone subscription OIDC inputs from provider registry
    /// data. Missing fields inherit the complete shipped `[subscription_auth]`
    /// table; parsing installs no operational limits and builds no runtime.
    pub fn subscription_auth_config(
        explicit: Option<&Utf8Path>,
    ) -> Result<policy::SubscriptionAuthConfig, RegistryError> {
        let defaults = shipped_subscription_auth_config()?;
        let Some(path) = optional_registry_path(explicit)? else {
            return Ok(defaults);
        };
        let text = read_registry_text(&path)?;
        let file = ProvidersFile::parse(&text).map_err(|message| RegistryError::Parse {
            path: path.clone(),
            message,
        })?;
        let overrides = file.subscription_auth.unwrap_or_default();
        policy::SubscriptionAuthConfig::with_overrides(&defaults, &overrides)
            .map_err(|message| RegistryError::Invalid { message })
    }

    pub fn parse_text(text: &str) -> Result<Self, RegistryError> {
        Self::from_str_at(text, Utf8Path::new("<memory>"))
    }

    fn from_str_at(text: &str, path: &Utf8Path) -> Result<Self, RegistryError> {
        let parse_error = |message| RegistryError::Parse {
            path: path.to_path_buf(),
            message,
        };
        let file = ProvidersFile::parse(text).map_err(parse_error)?;
        if let Some(limits) = file.operational_limits {
            policy::set_deployment_operational_limits(limits).map_err(parse_error)?;
        }
        let default_model = file
            .default
            .as_ref()
            .and_then(|default| default.model.clone());
        let default_search = file
            .default
            .as_ref()
            .and_then(|default| default.search.clone());
        let public = file
            .public_mcp_server
            .as_ref()
            .map(mcp::PublicProfiles::from_value)
            .transpose()
            .map_err(parse_error)?
            .map(mcp::PublicProfiles::into_specs);
        let mcp = mcp::McpRuntime::from_config(public, file.mcp_server).map_err(parse_error)?;
        let catalog =
            CatalogService::new(file.provider.clone(), file.catalog).map_err(parse_error)?;
        let mut router = Self {
            providers: BTreeMap::new(),
            default_model,
            search: SearchRuntime::from_specs(default_search, file.search_provider),
            mcp,
            catalog: Arc::new(catalog),
        };
        router.register(Arc::new(FakeLlmProvider));
        for spec in file.provider {
            router.register(Arc::new(HttpProvider::from_spec(spec)));
        }
        Ok(router)
    }

    pub fn register(&mut self, provider: Arc<dyn LlmProvider>) {
        self.providers.insert(provider.id().to_string(), provider);
    }

    pub fn provider_ids(&self) -> Vec<&str> {
        self.providers.keys().map(String::as_str).collect()
    }

    pub fn default_model(&self) -> Option<&ModelSelection> {
        self.default_model.as_ref()
    }

    pub fn search_runtime(&self) -> &SearchRuntime {
        &self.search
    }

    pub fn catalog(&self) -> &Arc<CatalogService> {
        &self.catalog
    }

    pub fn into_runtime(self) -> LlmRuntime {
        LlmRuntime {
            default_model: self.default_model.clone(),
            search: self.search.clone(),
            mcp: self.mcp.clone(),
            catalog: Arc::clone(&self.catalog),
            provider: Arc::new(self),
            registry_present: true,
        }
    }
}

#[async_trait]
impl LlmProvider for LlmRouter {
    fn id(&self) -> &str {
        "router"
    }

    fn capabilities(&self) -> Capabilities {
        FakeLlmProvider.capabilities()
    }

    fn capabilities_for(&self, provider: &str) -> Option<Capabilities> {
        self.providers
            .get(provider)
            .map(|provider| provider.capabilities())
    }

    fn model_capabilities_for(&self, provider: &str, model: &str) -> Option<Capabilities> {
        if !self.providers.contains_key(provider) {
            return None;
        }
        self.catalog
            .model_capabilities(provider, model)
            .or_else(|| self.capabilities_for(provider))
    }

    fn model_pricing_for(&self, provider: &str, model: &str) -> Option<ModelPricing> {
        self.catalog.model_pricing(provider, model)
    }

    fn prompt_cache_retention_for(
        &self,
        provider: &str,
        model: &str,
    ) -> Option<crate::PromptCacheRetention> {
        self.providers
            .get(provider)
            .and_then(|entry| entry.prompt_cache_retention_for(provider, model))
    }

    fn prompt_cache_ttl_write_multiplier_for(&self, provider: &str, model: &str) -> Option<f64> {
        self.providers
            .get(provider)
            .and_then(|entry| entry.prompt_cache_ttl_write_multiplier_for(provider, model))
    }

    fn hosted_search_dispatch_guard(&self, provider: &str) -> bool {
        self.providers
            .get(provider)
            .is_some_and(|entry| entry.hosted_search_dispatch_guard(provider))
    }

    fn configuration_error_for(&self, provider: &str) -> Option<String> {
        self.providers
            .get(provider)
            .and_then(|entry| entry.configuration_error_for(provider))
    }

    fn credential_env_names(&self) -> Vec<String> {
        self.providers
            .values()
            .flat_map(|provider| provider.credential_env_names())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    fn supports_decisions_for(&self, provider: &str) -> bool {
        self.providers
            .get(provider)
            .is_some_and(|entry| entry.supports_decisions_for(provider))
    }

    async fn decide(
        &self,
        req: crate::DecisionRequest,
    ) -> Result<crate::DecisionResponse, LlmError> {
        self.decide_observed(req, Arc::new(|_, _| {})).await
    }

    async fn decide_observed(
        &self,
        req: crate::DecisionRequest,
        observer: RetryObserver,
    ) -> Result<crate::DecisionResponse, LlmError> {
        req.validate()?;
        let provider = self
            .providers
            .get(&req.provider)
            .ok_or_else(|| LlmError::new("decision provider is not registered"))?;
        let max_attempts = provider.retry_attempts().max(1);
        let mut retries = RetryState::new(provider.as_ref(), observer, max_attempts, false);
        for attempt in 1..=max_attempts {
            let result = timed_request(
                provider.timeout_seconds(),
                false,
                provider.decide(req.clone()),
                || "decision request timed out".into(),
            )
            .await;
            match result {
                Ok(response) => return Ok(response),
                Err(error) => retries.wait(error, attempt, false, false).await?,
            }
        }
        unreachable!("policy bounds retries")
    }

    async fn complete(&self, req: ChatRequest) -> Result<ChatResponse, LlmError> {
        self.complete_observed(req, Arc::new(|_, _| {})).await
    }

    async fn complete_observed(
        &self,
        req: ChatRequest,
        observer: RetryObserver,
    ) -> Result<ChatResponse, LlmError> {
        let provider = self.providers.get(&req.provider).ok_or_else(|| {
            LlmError::new(format!("LLM provider `{}` is not registered", req.provider))
        })?;
        complete_with_retry_observed(provider.as_ref(), req, observer).await
    }

    async fn stream(
        &self,
        req: ChatRequest,
        events: mpsc::Sender<ChatStreamEvent>,
    ) -> Result<(), LlmError> {
        self.stream_observed(req, events, Arc::new(|_, _| {})).await
    }

    async fn stream_observed(
        &self,
        req: ChatRequest,
        events: mpsc::Sender<ChatStreamEvent>,
        observer: RetryObserver,
    ) -> Result<(), LlmError> {
        let provider = self.providers.get(&req.provider).ok_or_else(|| {
            LlmError::new(format!("LLM provider `{}` is not registered", req.provider))
        })?;
        let guarded = req.provider_web_search.is_some()
            && provider.hosted_search_dispatch_guard(&req.provider);
        let attempts = provider.stream_retry_attempts();
        let mut attempt = 1_usize;
        let mut retries = RetryState::new(provider.as_ref(), observer, attempts, true);
        loop {
            // Proxy the provider's events so a failure BEFORE the first
            // forwarded event can be retried without the consumer observing
            // anything. Once an event is forwarded a retry is refused: two
            // model responses interleaved would corrupt the output.
            let delivered = Arc::new(AtomicBool::new(false));
            let (proxy_tx, mut proxy_rx) = mpsc::channel(STREAM_PROXY_CAPACITY);
            let forward_events = events.clone();
            let forward_delivered = Arc::clone(&delivered);
            let forwarder = tokio::spawn(async move {
                while let Some(event) = proxy_rx.recv().await {
                    forward_delivered.store(true, Ordering::SeqCst);
                    if forward_events.send(event).await.is_err() {
                        break;
                    }
                }
            });
            let result = timed_request(
                provider.timeout_seconds(),
                guarded,
                provider.stream(req.clone(), proxy_tx),
                || {
                    format!(
                        "LLM provider `{}` stream timed out after {} seconds",
                        provider.id(),
                        provider.timeout_seconds()
                    )
                },
            )
            .await;
            // The provider dropped its sender when it returned, so the
            // forwarder drains and exits; join before any retry so events
            // from a superseded attempt can never interleave.
            let _ = forwarder.await;
            let error = match result {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            let emitted = delivered.load(Ordering::SeqCst);
            retries.wait(error, attempt, emitted, true).await?;
            attempt += 1;
        }
    }
}

/// Buffer between the provider's stream and the consumer while a
/// pre-first-delta retry is still possible.
const STREAM_PROXY_CAPACITY: usize = 64;

fn read_registry_text(path: &Utf8Path) -> Result<String, RegistryError> {
    let read_error = |source| RegistryError::Read {
        path: path.to_path_buf(),
        source,
    };
    let mut file = File::open(path).map_err(read_error)?;
    let metadata = file.metadata().map_err(read_error)?;
    if !metadata.is_file() {
        return Err(RegistryError::Invalid {
            message: format!("providers registry `{path}` is not a regular file"),
        });
    }
    let mut bytes = Vec::new();
    file.by_ref().read_to_end(&mut bytes).map_err(read_error)?;
    String::from_utf8(bytes).map_err(|error| RegistryError::Invalid {
        message: format!("providers registry `{path}` is not valid UTF-8: {error}"),
    })
}

const SHIPPED_PROVIDER_REGISTRY: &str = include_str!("../../../providers.toml");

fn shipped_subscription_auth_config() -> Result<policy::SubscriptionAuthConfig, RegistryError> {
    let file = ProvidersFile::parse(SHIPPED_PROVIDER_REGISTRY)
        .map_err(|message| RegistryError::Invalid { message })?;
    let overrides = file
        .subscription_auth
        .ok_or_else(|| RegistryError::Invalid {
            message: "shipped providers registry has no `[subscription_auth]` table".into(),
        })?;
    policy::SubscriptionAuthConfig::from_complete(&overrides)
        .map_err(|message| RegistryError::Invalid { message })
}

/// Same resolution as `load_optional`, without loading an LLM runtime.
fn optional_registry_path(
    explicit: Option<&Utf8Path>,
) -> Result<Option<Utf8PathBuf>, RegistryError> {
    if let Some(path) = explicit {
        return Ok(Some(path.to_owned()));
    }
    if let Some(env_path) = std::env::var_os("PROVIDERS") {
        let path =
            Utf8PathBuf::from_path_buf(std::path::PathBuf::from(&env_path)).map_err(|_| {
                RegistryError::Invalid {
                    message: format!("`PROVIDERS` is not valid UTF-8: {env_path:?}"),
                }
            })?;
        return Ok(Some(path));
    }
    Ok(candidate_paths(false)
        .into_iter()
        .find(|path| path.is_file()))
}

fn candidate_paths(include_env: bool) -> Vec<Utf8PathBuf> {
    let mut candidates = Vec::new();
    if include_env
        && let Some(path) = std::env::var_os("PROVIDERS")
        && let Some(path) = Utf8PathBuf::from_path_buf(std::path::PathBuf::from(path)).ok()
    {
        candidates.push(path);
    }
    candidates.push(Utf8PathBuf::from("providers.toml"));
    if let Ok(exe) = std::env::current_exe()
        && let Some(bin_dir) = exe.parent()
        && let Some(prefix) = bin_dir.parent()
        && let Some(prefix) = Utf8PathBuf::from_path_buf(prefix.to_path_buf()).ok()
        && let Some(product) = policy::binary_stem()
    {
        candidates.push(prefix.join(format!("share/{product}/providers.toml")));
    }
    candidates
}

async fn complete_with_retry_observed(
    provider: &dyn LlmProvider,
    req: ChatRequest,
    observer: RetryObserver,
) -> Result<ChatResponse, LlmError> {
    let timeout_seconds = provider.timeout_seconds();
    let guarded =
        req.provider_web_search.is_some() && provider.hosted_search_dispatch_guard(&req.provider);
    let max_attempts = provider.retry_attempts().max(1);
    let mut retries = RetryState::new(provider, observer, max_attempts, false);
    for attempt in 1..=max_attempts {
        let result = timed_request(
            timeout_seconds,
            guarded,
            provider.complete(req.clone()),
            || {
                format!(
                    "LLM provider `{}` timed out after {timeout_seconds} seconds",
                    provider.id()
                )
            },
        )
        .await;
        match result {
            Ok(response) => return Ok(response),
            Err(error) => retries.wait(error, attempt, false, true).await?,
        }
    }
    unreachable!("policy bounds retries")
}

async fn timed_request<T>(
    seconds: u64,
    unresolved_hosted_search: bool,
    request: impl std::future::Future<Output = Result<T, LlmError>>,
    message: impl FnOnce() -> String,
) -> Result<T, LlmError> {
    timeout(Duration::from_secs(seconds), request)
        .await
        .map_err(|_| LlmError {
            message: message(),
            kind: LlmErrorKind::TimedOut,
            unresolved_hosted_search,
            ..Default::default()
        })?
}

// One policy observation and provenance owner for each invocation. Streaming
// still forwards and joins its proxy before presenting a failure here.
struct RetryState<'a> {
    provider: &'a dyn LlmProvider,
    observer: RetryObserver,
    max_attempts: usize,
    stream: bool,
    decisions: Vec<model::RetryDecision>,
    // Constant space, independent of the retry allowance. Overflow leaves
    // the aggregate unknown; later attempts cannot make it representable.
    stream_usage: Result<Option<Box<crate::TokenUsage>>, ()>,
}

impl<'a> RetryState<'a> {
    fn new(
        provider: &'a dyn LlmProvider,
        observer: RetryObserver,
        max_attempts: usize,
        stream: bool,
    ) -> Self {
        Self {
            provider,
            observer,
            max_attempts,
            stream,
            decisions: Vec::new(),
            stream_usage: Ok(None),
        }
    }

    async fn wait(
        &mut self,
        mut error: LlmError,
        attempt: usize,
        emitted: bool,
        use_rate_limit_floor: bool,
    ) -> Result<(), LlmError> {
        let decision = self.provider.retry_policy().decide(
            &error,
            attempt,
            if self.stream {
                self.max_attempts + 1
            } else {
                self.max_attempts
            },
            self.stream,
            emitted,
        );
        let action = decision.action;
        let applied_after = decision
            .retry_after_secs
            .filter(|_| decision.retry_after_applied);
        let usage = if self.stream {
            error
                .stream_usage
                .take()
                .filter(|usage| usage.ordinary_input().is_ok())
        } else {
            None
        };
        (self.observer)(&decision, usage.as_deref());
        self.decisions.append(&mut error.decisions);
        self.decisions.push(decision);
        if let Some(usage) = usage
            && let Ok(total) = &mut self.stream_usage
        {
            match total {
                None => *total = Some(usage),
                Some(total) => match total.checked_add(&usage) {
                    Ok(sum) => **total = sum,
                    Err(_) => self.stream_usage = Err(()),
                },
            }
        }
        if action != RetryAction::Retry {
            error.decisions = std::mem::take(&mut self.decisions);
            if self.stream {
                error.stream_usage = std::mem::replace(&mut self.stream_usage, Ok(None))
                    .ok()
                    .flatten();
            }
            return Err(error);
        }
        let delay = retry_delay(
            attempt,
            self.provider.retry_base_backoff(),
            if use_rate_limit_floor {
                self.provider.retry_rate_limit_floor()
            } else {
                Duration::ZERO
            },
            self.provider.retry_backoff_exponent_cap(),
            use_rate_limit_floor
                && matches!(
                    error.kind,
                    LlmErrorKind::HttpStatus(429) | LlmErrorKind::EmptyResponse
                ),
        );
        crate::retry::sleep_retry_delay(crate::retry::effective_retry_delay(delay, applied_after))
            .await;
        Ok(())
    }
}

pub(crate) fn retry_backoff(attempt: usize, base: Duration, exponent_cap: u32) -> Duration {
    let exponent = attempt.saturating_sub(1).min(exponent_cap as usize) as u32;
    base.saturating_mul(2_u32.pow(exponent))
}

/// Exponential backoff for one retry attempt. Rate-limited and empty-body
/// responses additionally honor the provider's configured floor, raised by the
/// attempt number: shared upstream pools publish "retry shortly" limits that a
/// sub-second exponential cannot clear.
pub(crate) fn retry_delay(
    attempt: usize,
    base: Duration,
    rate_limit_floor: Duration,
    exponent_cap: u32,
    slow_down: bool,
) -> Duration {
    let delay = retry_backoff(attempt, base, exponent_cap);
    if slow_down {
        delay.max(rate_limit_floor.saturating_mul(attempt as u32))
    } else {
        delay
    }
}
