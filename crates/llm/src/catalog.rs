//! Model catalog: explicit registry declarations, an optional external
//! catalog (models.dev), and per-provider model discovery.
//!
//! The catalog is metadata only. It never performs an LLM request and never
//! grants a run permission: it tells operators and clients which provider,
//! model, and effort combinations are selectable. Runs remain bound by the
//! contract's permissions and the registry's transport policy.

use crate::config::{
    BodyReadError, credential_placeholder, interpolate_env, json_contains_credential,
    read_body_bounded, read_credential_file, validate_base_url,
};
use crate::provider::{
    FakeLlmProvider, LlmProvider, ModelPricing, ModelSpec, ModelsDiscovery, ProviderSpec,
};
use model::ReasoningEffort;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, RwLockReadGuard};
use std::time::Duration;

const DISCOVERY_BODY_LIMIT_BYTES: usize = 2 * 1024 * 1024;
const MODELS_DEV_BODY_LIMIT_BYTES: usize = 64 * 1024 * 1024;

/// `[catalog]` section of the provider registry.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogConfig {
    /// Cache path for fetched external catalogs. Defaults to
    /// `$DATA_HOME/cache/llm-catalog.json`.
    #[serde(default)]
    pub cache: Option<String>,
    #[serde(default = "default_refresh_seconds")]
    pub refresh_seconds: u64,
    #[serde(default)]
    pub source: Vec<CatalogSourceSpec>,
}

impl std::fmt::Debug for CatalogConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CatalogConfig")
            .field("cache", &self.cache.as_ref().map(|_| "<configured>"))
            .field("refresh_seconds", &self.refresh_seconds)
            .field("source", &self.source)
            .finish()
    }
}

fn default_refresh_seconds() -> u64 {
    86_400
}

impl Default for CatalogConfig {
    fn default() -> Self {
        Self {
            cache: None,
            refresh_seconds: default_refresh_seconds(),
            source: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogSourceKind {
    ModelsDev,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogSourceSpec {
    pub kind: CatalogSourceKind,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub file: Option<String>,
    /// Optional pinned SHA-256 of the fetched bytes.
    #[serde(default)]
    pub sha256: Option<String>,
}

impl std::fmt::Debug for CatalogSourceSpec {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let url = self.url.as_deref().map(redact_catalog_url);
        formatter
            .debug_struct("CatalogSourceSpec")
            .field("kind", &self.kind)
            .field("url", &url)
            .field("file", &self.file.as_ref().map(|_| "<local file>"))
            .field("sha256", &self.sha256)
            .finish()
    }
}

impl CatalogSourceSpec {
    /// Returns the configured URL or file path without redaction. URL
    /// credentials may be present; do not use this value in diagnostics.
    fn location(&self) -> &str {
        self.url
            .as_deref()
            .unwrap_or(self.file.as_deref().unwrap_or("<unset>"))
    }

    fn display_location(&self) -> String {
        self.url
            .as_deref()
            .map(redact_catalog_url)
            .unwrap_or_else(|| {
                if self.file.is_some() {
                    "<local file>".to_string()
                } else {
                    "<unset>".to_string()
                }
            })
    }

    pub fn kind_name(&self) -> &'static str {
        match self.kind {
            CatalogSourceKind::ModelsDev => "models_dev",
        }
    }
}

fn redact_catalog_url(value: &str) -> String {
    let Ok(url) = url::Url::parse(value) else {
        return "<invalid URL>".to_string();
    };
    let origin = url.origin().ascii_serialization();
    if origin == "null" {
        return "<invalid URL>".to_string();
    }
    format!("{origin}/<path-redacted>")
}

// Only sanitized locations and structured causes belong in local diagnostics.
struct RefreshTarget {
    source_index: Option<usize>,
    object: String,
    http_status: Option<u16>,
}

impl RefreshTarget {
    fn file(path: &Path, source_index: Option<usize>) -> Self {
        Self {
            source_index,
            object: policy::sanitize_diagnostic_value(&path.to_string_lossy()),
            http_status: None,
        }
    }

    fn warn(&self, cause: &'static str, io: Option<&std::io::Error>) -> &'static str {
        tracing::warn!(
            diagnostic_code = "model_catalog_refresh_failed",
            operation = "refresh_catalog",
            target_kind = if self.source_index.is_some() { "source" } else { "cache" },
            source_index = self.source_index,
            object = %self.object,
            cause,
            failure_kind = ?io.map(std::io::Error::kind),
            os_code = ?io.and_then(std::io::Error::raw_os_error),
            http_status = self.http_status,
            "model catalog refresh failed; keeping cached metadata"
        );
        cause
    }

    fn http_error(&mut self, error: reqwest::Error) -> &'static str {
        let cause = if error.is_timeout() {
            "http_timeout"
        } else if error.is_connect() {
            "http_connect"
        } else if self.http_status.is_some() {
            "http_body"
        } else {
            "http_request"
        };
        if let Some(status) = error.status() {
            self.http_status = Some(status.as_u16());
        }
        let mut source = std::error::Error::source(&error);
        while let Some(inner) = source {
            if let Some(io) = inner.downcast_ref::<std::io::Error>() {
                return self.warn(cause, Some(io));
            }
            source = inner.source();
        }
        self.warn(cause, None)
    }
}

impl CatalogConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.refresh_seconds == 0 {
            return Err("[catalog].refresh_seconds must be greater than zero".into());
        }
        if let Some(cache) = self.cache.as_deref()
            && cache.trim().is_empty()
        {
            return Err("[catalog].cache must not be empty".into());
        }
        for source in &self.source {
            match (&source.url, &source.file) {
                (Some(_), Some(_)) | (None, None) => {
                    return Err("[catalog.source] must declare exactly one of url or file".into());
                }
                (Some(url), None) => {
                    let url = url.trim();
                    let parsed = url::Url::parse(url)
                        .map_err(|_| "[catalog.source] url is not a valid URL".to_owned())?;
                    let loopback_http = parsed.scheme() == "http"
                        && parsed.host_str().is_some_and(policy::is_loopback_host);
                    if parsed.scheme() != "https" && !loopback_http {
                        return Err(format!(
                            "[catalog.source] url `{}` must use HTTPS (loopback HTTP is allowed for tests)",
                            redact_catalog_url(url)
                        ));
                    }
                }
                (None, Some(file)) => {
                    if file.trim().is_empty() {
                        return Err("[catalog.source] file must not be empty".into());
                    }
                }
            }
            if let Some(sha256) = source.sha256.as_deref()
                && (sha256.len() != 64 || !sha256.chars().all(|c| c.is_ascii_hexdigit()))
            {
                return Err("[catalog.source] sha256 must be a 64-character hex digest".into());
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct ExternalCatalog {
    fetched_at: Option<String>,
    /// Fingerprint of the source configuration this data was fetched under
    /// (F09-02). A cache entry from different sources is never treated as
    /// verified data for the current pins.
    fingerprint: Option<String>,
    /// External provider key -> model id -> spec.
    providers: BTreeMap<String, BTreeMap<String, ModelSpec>>,
    /// Provider -> model id -> unusable external schedule advisories.
    #[serde(deserialize_with = "deserialize_model_errors")]
    model_errors: ModelErrors,
}

type ModelErrors = BTreeMap<String, BTreeMap<String, Vec<String>>>;

fn deserialize_model_errors<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<ModelErrors, D::Error> {
    ModelErrors::deserialize(deserializer)
}

#[derive(Debug, Clone, Default)]
struct Snapshot {
    /// Provider id -> merged explicit + external models.
    models: BTreeMap<String, Vec<ModelSpec>>,
    /// Immutable shared ownership so view/read clones are O(1); a new Arc
    /// is published only on successful refresh.
    external: Arc<ExternalCatalog>,
    sources: Vec<CatalogSourceStatus>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CatalogSourceStatus {
    pub kind: String,
    pub location: String,
    pub fetched_at: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CatalogView {
    pub fetched_at: Option<String>,
    pub stale: bool,
    pub sources: Vec<CatalogSourceStatus>,
    pub providers: Vec<CatalogProviderView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CatalogProviderView {
    pub id: String,
    pub label: Option<String>,
    /// False when the provider needs a credential that is not configured.
    pub available: bool,
    pub discovery: bool,
    pub error: Option<String>,
    pub models: Vec<CatalogModelView>,
}

/// Effective request rates (USD/1M tokens) at an inclusive prompt-input threshold.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogCostTierView {
    pub threshold_tokens: u64,
    pub input_cost_per_million_usd: Option<f64>,
    pub cache_read_input_cost_per_million_usd: Option<f64>,
    pub cache_creation_input_cost_per_million_usd: Option<f64>,
    pub output_cost_per_million_usd: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CatalogModelView {
    pub id: String,
    /// Advisory metadata (for example, an unusable external tier schedule).
    pub warning: Option<String>,
    pub label: Option<String>,
    pub enabled: bool,
    /// `explicit`, `external`, or `discovery`.
    pub source: String,
    pub capabilities: crate::types::Capabilities,
    pub reasoning_effort: Vec<ReasoningEffort>,
    pub input_cost_per_million_usd: Option<f64>,
    pub cache_creation_input_cost_per_million_usd: Option<f64>,
    pub cache_read_input_cost_per_million_usd: Option<f64>,
    pub output_cost_per_million_usd: Option<f64>,
    pub cost_tiers: Vec<CatalogCostTierView>,
    pub context_tokens: Option<u64>,
    pub max_output_tokens: Option<u64>,
}

/// Catalog runtime shared by the engine registry, the HTTP API, and the CLI.
/// Explicit declarations are always available; external sources and
/// discovery are best-effort metadata that never change run permissions.
pub struct CatalogService {
    specs: BTreeMap<String, ProviderSpec>,
    config: CatalogConfig,
    /// Owns the complete fetch/cache/publish transaction so completion order
    /// cannot let an older source response replace a newer catalog.
    refresh_lock: tokio::sync::Mutex<()>,
    snapshot: RwLock<Snapshot>,
    client: reqwest::Client,
    catalog_fetch_timeout: Duration,
}

impl std::fmt::Debug for CatalogService {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CatalogService")
            .field("provider_ids", &self.specs.keys().collect::<Vec<_>>())
            .field("sources", &self.config.source.len())
            .finish()
    }
}

impl Default for CatalogService {
    fn default() -> Self {
        Self::empty()
    }
}

impl CatalogService {
    fn read_snapshot(&self) -> RwLockReadGuard<'_, Snapshot> {
        self.snapshot
            .read()
            .unwrap_or_else(|error| error.into_inner())
    }

    /// Catalog for `LlmRuntime::builtins` and unit tests: the synthetic
    /// `fake` provider only.
    pub fn empty() -> Self {
        Self::new(Vec::new(), None).expect("an empty catalog is valid")
    }

    pub fn new(specs: Vec<ProviderSpec>, config: Option<CatalogConfig>) -> Result<Self, String> {
        Self::new_with_operational_limits(specs, config, &policy::OperationalLimits::default())
    }

    pub fn new_with_operational_limits(
        specs: Vec<ProviderSpec>,
        config: Option<CatalogConfig>,
        limits: &policy::OperationalLimits,
    ) -> Result<Self, String> {
        let config = config.unwrap_or_default();
        config.validate()?;
        let catalog_fetch_timeout = policy::catalog_fetch_timeout(limits);
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| format!("model catalog HTTP client failed: {error}"))?;
        let (external, cache_error) = load_cached_external(&config);
        let mut sources = Vec::new();
        if cache_error.is_some() {
            sources.push(cache_status());
        }
        let service = Self {
            specs: specs
                .into_iter()
                .map(|spec| (spec.id.clone(), spec))
                .collect(),
            config,
            refresh_lock: tokio::sync::Mutex::new(()),
            snapshot: RwLock::new(Snapshot {
                models: BTreeMap::new(),
                sources,
                external: Arc::new(external),
            }),
            client,
            catalog_fetch_timeout,
        };
        service.rebuild_models();
        Ok(service)
    }

    pub fn provider(&self, id: &str) -> Option<&ProviderSpec> {
        self.specs.get(id)
    }

    /// Whether any external catalog source is configured.
    pub fn has_sources(&self) -> bool {
        !self.config.source.is_empty()
    }

    /// Whether the loaded external metadata is missing or older than the
    /// configured refresh interval (F09-01). Computed from `fetched_at` and
    /// the current time on every read so staleness re-arises after the TTL
    /// even after a successful refresh; no stored bool can go stale.
    pub fn is_stale(&self) -> bool {
        let snapshot = self.read_snapshot();
        snapshot_stale(
            snapshot.external.fetched_at.as_deref(),
            self.config.refresh_seconds,
        )
    }

    /// Interval between background staleness checks. Never below one minute
    /// so a misconfigured value cannot spin the resident task.
    pub fn refresh_interval(&self) -> Duration {
        Duration::from_secs(self.config.refresh_seconds.max(60))
    }

    /// Merged model spec for run-time capability and pricing resolution.
    pub fn model_spec(&self, provider: &str, model: &str) -> Option<ModelSpec> {
        let spec = self.specs.get(provider)?;
        let mut model = self
            .read_snapshot()
            .models
            .get(provider)?
            .iter()
            .find(|spec| spec.id == model)?
            .clone();
        if spec.sampling_removed()
            && let Some(capabilities) = model.capabilities.as_mut()
        {
            capabilities.temperature = false;
            capabilities.top_p = false;
        }
        Some(model)
    }

    pub fn model_capabilities(
        &self,
        provider: &str,
        model: &str,
    ) -> Option<crate::types::Capabilities> {
        let spec = self.specs.get(provider)?;
        self.model_spec(provider, model)
            .map(|model| model.effective_capabilities(&spec.capabilities))
            .or_else(|| Some(spec.capabilities.clone()))
    }

    pub fn model_pricing(&self, provider: &str, model: &str) -> Option<ModelPricing> {
        self.model_spec(provider, model)
            .and_then(|model| model.pricing())
    }

    fn rebuild_models(&self) {
        // Arc clone is O(1); per-model merges below still clone specs.
        let external = self.read_snapshot().external.clone();
        let mut models = BTreeMap::new();
        for (provider_id, spec) in &self.specs {
            let catalog_id = spec.catalog_id.as_deref().unwrap_or(provider_id);
            let mut provider_models = spec.models.clone();
            if let Some(external_models) = external.providers.get(catalog_id) {
                for (model_id, external_model) in external_models {
                    match provider_models
                        .iter_mut()
                        .find(|model| &model.id == model_id)
                    {
                        Some(explicit) => {
                            *explicit = merge_model(external_model, explicit);
                        }
                        None => provider_models.push(external_model.clone()),
                    }
                }
            }
            models.insert(provider_id.clone(), provider_models);
        }
        let mut snapshot = self
            .snapshot
            .write()
            .unwrap_or_else(|error| error.into_inner());
        snapshot.models = models;
    }

    /// Refreshes every configured external source and persists the cache.
    /// Calls are serialized across fetch, cache write, and publication so a
    /// slower earlier response cannot replace newer metadata. Returned errors
    /// are also recorded per source in the catalog view. Cache persistence
    /// failures are reported (F09-03), never silently ignored.
    pub async fn refresh(&self) -> Result<(), String> {
        self.refresh_with_sync(sync_temp_file, sync_parent_dir)
            .await
    }

    async fn refresh_with_sync(
        &self,
        sync_file: fn(&std::fs::File) -> std::io::Result<()>,
        sync_parent: fn(&Path) -> std::io::Result<()>,
    ) -> Result<(), String> {
        if self.config.source.is_empty() {
            return Ok(());
        }
        let _refresh_guard = self.refresh_lock.lock().await;
        let mut merged = ExternalCatalog::default();
        let mut statuses = Vec::new();
        let mut first_error: Option<String> = None;
        for (index, source) in self.config.source.iter().enumerate() {
            let (fetched_at, error) = match self.fetch_source(index, source).await {
                Ok(catalog) => {
                    for (provider, errors) in catalog.model_errors {
                        let entry = merged.model_errors.entry(provider).or_default();
                        for (model, warnings) in errors {
                            entry.entry(model).or_default().extend(warnings);
                        }
                    }
                    for (provider, models) in catalog.providers {
                        let entry = merged.providers.entry(provider).or_default();
                        for (model, spec) in models {
                            entry.entry(model).or_insert(spec);
                        }
                    }
                    (catalog.fetched_at, None)
                }
                Err(_) => {
                    let message = "catalog source unavailable or invalid".to_string();
                    first_error.get_or_insert_with(|| message.clone());
                    (None, Some(message))
                }
            };
            statuses.push(CatalogSourceStatus {
                kind: source.kind_name().to_string(),
                location: source.display_location(),
                fetched_at,
                error,
            });
        }
        merged.fetched_at = Some(chrono::Utc::now().to_rfc3339());
        merged.fingerprint = Some(config_fingerprint(&self.config));
        // Persist before publishing so a crash cannot publish data the
        // cache does not hold; a write failure is reported and keeps
        // the previous snapshot instead of advertising fresh data.
        if first_error.is_none()
            && let Err(error) = write_cache(&self.config, &merged, sync_file, sync_parent)
        {
            first_error = Some(error.to_owned());
            statuses.push(cache_status());
        }
        {
            let mut snapshot = self
                .snapshot
                .write()
                .unwrap_or_else(|error| error.into_inner());
            // A failed source keeps the previous external data instead of
            // silently dropping metadata; the error stays visible.
            // Staleness recomputes from fetched_at on read (F09-01).
            if first_error.is_none() {
                snapshot.external = Arc::new(merged);
            }
            snapshot.sources = statuses;
        }
        if first_error.is_none() {
            self.rebuild_models();
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn fetch_source(
        &self,
        index: usize,
        source: &CatalogSourceSpec,
    ) -> Result<ExternalCatalog, &'static str> {
        let mut target = RefreshTarget {
            source_index: Some(index),
            object: source.display_location(),
            http_status: None,
        };
        let bytes = match (&source.url, &source.file) {
            (Some(url), None) => {
                let response = self
                    .client
                    .get(url)
                    .timeout(self.catalog_fetch_timeout)
                    .send()
                    .await
                    .map_err(|error| target.http_error(error))?;
                target.http_status = Some(response.status().as_u16());
                if !response.status().is_success() {
                    return Err(target.warn("http_status", None));
                }
                read_body_bounded(response, MODELS_DEV_BODY_LIMIT_BYTES)
                    .await
                    .map_err(|error| match error {
                        BodyReadError::Http(error) => target.http_error(error),
                        BodyReadError::Limit | BodyReadError::Overflow => {
                            target.warn("body_limit", None)
                        }
                    })?
            }
            (None, Some(file)) => {
                let path = PathBuf::from(expand_home(file));
                target = RefreshTarget::file(&path, Some(index));
                read_catalog_file(&path).map_err(|error| match error {
                    CatalogReadError::Io(io) => target.warn("read_file", Some(&io)),
                    CatalogReadError::NotRegular => target.warn("not_regular_file", None),
                    CatalogReadError::TooLarge => target.warn("body_limit", None),
                })?
            }
            _ => return Err(target.warn("invalid_source", None)),
        };
        if let Some(expected) = source.sha256.as_deref() {
            use sha2::{Digest, Sha256};
            let actual = hex::encode(Sha256::digest(&bytes));
            if !actual.eq_ignore_ascii_case(expected) {
                return Err(target.warn("sha256_mismatch", None));
            }
        }
        let text = std::str::from_utf8(&bytes).map_err(|_| target.warn("invalid_utf8", None))?;
        let mut catalog = match source.kind {
            CatalogSourceKind::ModelsDev => map_models_dev(text).map_err(|error| {
                let cause = if error.is_data() {
                    "invalid_models_dev_schema"
                } else {
                    "invalid_models_dev_json"
                };
                target.warn(cause, None)
            })?,
        };
        if !catalog.model_errors.is_empty() {
            tracing::warn!(
                diagnostic_code = "catalog_model_metadata_unusable",
                operation = "refresh_catalog",
                source_index = index,
                object = %target.object,
                http_status = target.http_status,
                cause = "invalid_context_tier_schedule",
                affected_models = catalog.model_errors.values().map(BTreeMap::len).sum::<usize>(),
                "external catalog model metadata is unusable"
            );
        }
        catalog.fetched_at = Some(chrono::Utc::now().to_rfc3339());
        Ok(catalog)
    }

    /// Builds the view; discovery overlays explicit/cached metadata on demand
    /// for selection only. F09-04 gives explicit values precedence, fills gaps
    /// externally, and keeps displayed pricing/capabilities aligned with runtime.
    pub async fn view(&self, refresh: bool) -> CatalogView {
        if refresh {
            let _ = self.refresh().await;
        }
        let (fetched_at, sources, external) = {
            let snapshot = self.read_snapshot();
            (
                snapshot.external.fetched_at.clone(),
                snapshot.sources.clone(),
                snapshot.external.clone(),
            )
        };
        let stale = snapshot_stale(fetched_at.as_deref(), self.config.refresh_seconds);
        let mut providers = vec![fake_provider_view()];
        for (provider_id, spec) in &self.specs {
            let catalog_id = spec.catalog_id.as_deref().unwrap_or(provider_id);
            let mut models: BTreeMap<String, CatalogModelView> = BTreeMap::new();
            // Same overlay as rebuild_models (F09-04): explicit wins per
            // field, external fills the gaps, so the view matches runtime.
            let external_models = external.providers.get(catalog_id);
            for model in &spec.models {
                let (merged, source) =
                    match external_models.and_then(|models| models.get(&model.id)) {
                        Some(external_model) => {
                            (merge_model(external_model, model), "explicit + external")
                        }
                        None => (model.clone(), "explicit"),
                    };
                models.insert(
                    model.id.clone(),
                    model_view(&merged, source, &spec.capabilities),
                );
            }
            if let Some(external_models) = external_models {
                for (model_id, model) in external_models {
                    models
                        .entry(model_id.clone())
                        .or_insert_with(|| model_view(model, "external", &spec.capabilities));
                }
            }
            let mut error = None;
            if spec.models_discovery.is_some() {
                match self.discover(spec).await {
                    Ok(discovered) => {
                        for id in discovered {
                            models
                                .entry(id.clone())
                                .and_modify(|existing| {
                                    existing.source = format!("{} + discovery", existing.source);
                                })
                                .or_insert_with(|| {
                                    model_view(
                                        &ModelSpec {
                                            id: id.clone(),
                                            ..ModelSpec::default()
                                        },
                                        "discovery",
                                        &spec.capabilities,
                                    )
                                });
                        }
                    }
                    Err(_) => error = Some("model discovery failed".to_string()),
                }
            }
            for (id, warnings) in external.model_errors.get(catalog_id).into_iter().flatten() {
                if let Some(model) = models.get_mut(id) {
                    model.warning = Some(warnings.join("; "));
                }
            }
            if spec.sampling_removed() {
                for model in models.values_mut() {
                    model.capabilities.temperature = false;
                    model.capabilities.top_p = false;
                }
            }
            providers.push(CatalogProviderView {
                id: provider_id.clone(),
                label: None,
                available: provider_available(spec),
                discovery: spec.models_discovery.is_some(),
                error,
                models: models.into_values().collect(),
            });
        }
        CatalogView {
            fetched_at,
            stale,
            sources,
            providers,
        }
    }

    /// `GET {base_url}/models` discovery for one provider. The endpoint is
    /// the operator-configured base URL, so no contract permission applies;
    /// credentials are attached exactly like inference requests.
    pub async fn discover(&self, spec: &ProviderSpec) -> Result<Vec<String>, String> {
        let discovery = spec
            .models_discovery
            .ok_or_else(|| format!("provider `{}` does not enable model discovery", spec.id))?;
        match discovery {
            ModelsDiscovery::Openai => self.discover_openai(spec).await,
        }
    }

    async fn discover_openai(&self, spec: &ProviderSpec) -> Result<Vec<String>, String> {
        let credential_source = spec
            .api_key_env
            .as_deref()
            .or(spec.api_key_file_env.as_deref());
        let has_credential = credential_source.is_some();
        let raw_base_url = match spec.base_url_env.as_deref() {
            Some(name) => match std::env::var(name) {
                Ok(value) => Some(value),
                Err(std::env::VarError::NotPresent) => None,
                Err(std::env::VarError::NotUnicode(_)) => {
                    return Err(format!(
                        "provider `{}` base URL environment variable `{name}` is not valid UTF-8",
                        spec.id
                    ));
                }
            },
            None => None,
        }
        .or_else(|| spec.base_url.clone())
        .ok_or_else(|| format!("provider `{}` has no base URL for discovery", spec.id))?;
        if credential_placeholder(&raw_base_url, credential_source).is_some() {
            return Err(format!(
                "provider `{}` base URL must not interpolate a credential",
                spec.id
            ));
        }
        let base_url = interpolate_env(&raw_base_url)?;
        let mut url = validate_base_url(&base_url, has_credential)
            .map_err(|error| format!("provider `{}` base URL is invalid: {error}", spec.id))?;
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| format!("provider `{}` base URL is not usable", spec.id))?;
            segments.pop_if_empty();
            segments.push("models");
        }
        let mut request = self.client.get(url).timeout(self.catalog_fetch_timeout);
        // Active credentials for reflection screening (F03). Loaded here so
        // rotation takes effect on the next call; never logged or returned
        // in errors.
        let mut active_credentials: Vec<String> = Vec::new();
        let credential = match credential_source {
            Some(name) => {
                let value = std::env::var(name).map_err(|_| {
                    format!(
                        "set `{name}` before listing models for provider `{}`",
                        spec.id
                    )
                })?;
                Some(if spec.api_key_env.is_some() {
                    value
                } else {
                    read_credential_file(Path::new(&value))?
                })
            }
            None => None,
        };
        if let Some(value) = credential {
            active_credentials.push(value.clone());
            request = attach_credential(request, spec.auth_header.as_deref(), &value)?;
        }
        let response = request.send().await.map_err(|error| {
            format!(
                "provider `{}` model discovery failed: {}",
                spec.id,
                error.without_url()
            )
        })?;
        if !response.status().is_success() {
            return Err(format!(
                "provider `{}` model discovery returned HTTP {}",
                spec.id,
                response.status().as_u16()
            ));
        }
        let bytes = read_bounded(response, DISCOVERY_BODY_LIMIT_BYTES)
            .await
            .map_err(|error| format!("provider `{}` model discovery failed: {error}", spec.id))?;
        let value: Value = serde_json::from_slice(&bytes).map_err(|error| {
            format!(
                "provider `{}` model discovery returned invalid JSON: {error}",
                spec.id
            )
        })?;
        // Credential reflection screening (F03): a malicious or confused
        // provider must not be able to launder the request credential into
        // the public catalog view as a model id. Check raw bytes and all
        // decoded keys/values before anything reaches the view, records, or
        // error text. The error never echoes the secret.
        if let Some(reason) = credential_reflection(&bytes, &value, &active_credentials) {
            return Err(format!(
                "provider `{}` model discovery response failed credential screening: {reason}",
                spec.id
            ));
        }
        let entries = value
            .get("data")
            .or_else(|| value.get("models"))
            .and_then(Value::as_array)
            .ok_or_else(|| {
                format!(
                    "provider `{}` model discovery response has no `data` array",
                    spec.id
                )
            })?;
        let mut ids = BTreeSet::new();
        for entry in entries {
            let Some(id) = entry
                .get("id")
                .or_else(|| entry.get("name"))
                .and_then(Value::as_str)
            else {
                continue;
            };
            if id.trim().is_empty() || id.chars().any(char::is_control) {
                continue;
            }
            ids.insert(id.to_string());
        }
        Ok(ids.into_iter().collect())
    }
}

fn attach_credential(
    request: reqwest::RequestBuilder,
    auth_header: Option<&str>,
    value: &str,
) -> Result<reqwest::RequestBuilder, String> {
    match auth_header {
        Some(name) => {
            let name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|error| format!("invalid auth_header: {error}"))?;
            let value = reqwest::header::HeaderValue::from_str(value)
                .map_err(|error| format!("invalid credential: {error}"))?;
            Ok(request.header(name, value))
        }
        None => Ok(request.bearer_auth(value)),
    }
}

/// Screens raw (including escaped) and decoded discovery responses before
/// exposing ids; returns a generic, secret-free reason. Short credentials are
/// checked exactly to avoid substring false positives while catching echoes.
fn credential_reflection(
    raw: &[u8],
    decoded: &Value,
    credentials: &[String],
) -> Option<&'static str> {
    for credential in credentials {
        let credential = credential.trim();
        if credential.is_empty() {
            continue;
        }
        // Raw-byte check covers JSON-escaped reflections.
        if std::str::from_utf8(raw).is_ok_and(|text| text.contains(credential))
            || json_contains_credential(decoded, credential, 8)
        {
            return Some("response reflects the request credential");
        }
    }
    None
}

async fn read_bounded(response: reqwest::Response, limit: usize) -> Result<Vec<u8>, String> {
    read_body_bounded(response, limit)
        .await
        .map_err(|error| match error {
            BodyReadError::Http(error) => error.without_url().to_string(),
            BodyReadError::Limit | BodyReadError::Overflow => {
                format!("response exceeded {limit} bytes")
            }
        })
}

fn provider_available(spec: &ProviderSpec) -> bool {
    match (&spec.api_key_env, &spec.api_key_file_env) {
        (None, None) => true,
        (Some(name), None) => std::env::var_os(name).is_some(),
        (None, Some(name)) => std::env::var(name)
            .ok()
            .map(|path| Path::new(&path).is_file())
            .unwrap_or(false),
        (Some(_), Some(_)) => false,
    }
}

fn fake_provider_view() -> CatalogProviderView {
    CatalogProviderView {
        id: "fake".to_string(),
        label: Some("Built-in deterministic provider".to_string()),
        available: true,
        discovery: false,
        error: None,
        models: vec![model_view(
            &ModelSpec {
                id: "fake".to_string(),
                label: Some("fake".to_string()),
                ..ModelSpec::default()
            },
            "built-in",
            &FakeLlmProvider.capabilities(),
        )],
    }
}

fn model_view(
    model: &ModelSpec,
    source: &str,
    provider_capabilities: &crate::types::Capabilities,
) -> CatalogModelView {
    let capabilities = model.effective_capabilities(provider_capabilities);
    CatalogModelView {
        id: model.id.clone(),
        warning: None,
        label: model.label.clone(),
        enabled: model.is_enabled(),
        source: source.to_string(),
        reasoning_effort: capabilities.reasoning_effort.clone(),
        capabilities,
        input_cost_per_million_usd: model.input_cost_per_million_usd,
        cache_creation_input_cost_per_million_usd: model.cache_creation_input_cost_per_million_usd,
        cache_read_input_cost_per_million_usd: model.cache_read_input_cost_per_million_usd,
        output_cost_per_million_usd: model.output_cost_per_million_usd,
        cost_tiers: model
            .cost_tiers
            .iter()
            .map(|tier| {
                let rates = model.rates().resolve(Some(tier));
                CatalogCostTierView {
                    threshold_tokens: tier.threshold_tokens,
                    input_cost_per_million_usd: rates.input,
                    cache_read_input_cost_per_million_usd: rates.cache_read,
                    cache_creation_input_cost_per_million_usd: rates.cache_creation,
                    output_cost_per_million_usd: rates.output,
                }
            })
            .collect(),
        context_tokens: model.context_tokens,
        max_output_tokens: model.max_output_tokens,
    }
}

/// Field-level overlay: explicit registry declarations win over external
/// metadata, and unspecified fields inherit from the external entry.
fn merge_model(base: &ModelSpec, over: &ModelSpec) -> ModelSpec {
    macro_rules! overlay {
        ($($field:ident),* $(,)?) => {
            ModelSpec {
                $($field: over.$field.as_ref().or(base.$field.as_ref()).cloned(),)*
                id: over.id.clone(),
                // A registry schedule replaces the external one; otherwise
                // registry rate pins carry into the inherited schedule.
                cost_tiers: if over.cost_tiers.is_empty() {
                    policy::carry_pinned_rates(&base.cost_tiers, &over.rates())
                } else {
                    over.cost_tiers.clone()
                },
            }
        };
    }
    overlay!(
        label,
        capabilities,
        reasoning_effort,
        input_cost_per_million_usd,
        cache_creation_input_cost_per_million_usd,
        cache_read_input_cost_per_million_usd,
        output_cost_per_million_usd,
        prompt_cache_retention,
        prompt_cache_ttl_write_multiplier,
        prompt_cache_explicit_mode,
        context_tokens,
        max_output_tokens,
        enabled,
    )
}

fn snapshot_stale(fetched_at: Option<&str>, refresh_seconds: u64) -> bool {
    snapshot_stale_at(fetched_at, refresh_seconds, chrono::Utc::now())
}

fn snapshot_stale_at(
    fetched_at: Option<&str>,
    refresh_seconds: u64,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    let Some(fetched_at) = fetched_at else {
        return true;
    };
    let Ok(fetched_at) = chrono::DateTime::parse_from_rfc3339(fetched_at) else {
        return true;
    };
    let age = now.signed_duration_since(fetched_at.with_timezone(&chrono::Utc));
    if age < chrono::Duration::zero() {
        return true;
    }
    let Ok(ttl_seconds) = i64::try_from(refresh_seconds) else {
        return false;
    };
    let Some(ttl) = chrono::Duration::try_seconds(ttl_seconds) else {
        return false;
    };
    age > ttl
}

fn cache_status() -> CatalogSourceStatus {
    CatalogSourceStatus {
        kind: "cache".to_string(),
        location: "<catalog cache>".to_string(),
        fetched_at: None,
        error: Some("catalog cache unavailable or invalid".to_string()),
    }
}

fn cache_path(config: &CatalogConfig) -> Option<PathBuf> {
    if let Some(path) = config.cache.as_deref() {
        return Some(PathBuf::from(expand_home(path)));
    }
    let home = std::env::var_os("DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".data")))?;
    Some(home.join("cache").join("llm-catalog.json"))
}

fn expand_home(path: &str) -> String {
    if let Some(rest) = path.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home)
            .join(rest)
            .to_string_lossy()
            .into_owned();
    }
    path.to_string()
}

#[derive(Debug, thiserror::Error)]
enum CatalogReadError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("catalog must be a regular file")]
    NotRegular,
    #[error("catalog exceeds {MODELS_DEV_BODY_LIMIT_BYTES} bytes")]
    TooLarge,
}

/// Local sources and cache files obey the same cap as remote catalogs.
/// Ordinary file sources may be symlinks; the opened handle must be regular
/// and Unix opens nonblocking so FIFOs cannot stall the request/runtime.
fn read_catalog_file(path: &Path) -> Result<Vec<u8>, CatalogReadError> {
    use std::io::Read as _;
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(CatalogReadError::NotRegular);
    }
    let mut bytes = Vec::new();
    file.take(MODELS_DEV_BODY_LIMIT_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MODELS_DEV_BODY_LIMIT_BYTES {
        return Err(CatalogReadError::TooLarge);
    }
    Ok(bytes)
}

fn load_cached_external(config: &CatalogConfig) -> (ExternalCatalog, Option<String>) {
    let Some(path) = cache_path(config) else {
        return (ExternalCatalog::default(), None);
    };
    let bytes = match read_catalog_file(&path) {
        Ok(bytes) => bytes,
        Err(CatalogReadError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            return (ExternalCatalog::default(), None);
        }
        Err(error) => {
            return (
                ExternalCatalog::default(),
                Some(format!("catalog cache could not be read: {error}")),
            );
        }
    };
    match serde_json::from_slice::<ExternalCatalog>(&bytes) {
        Ok(cached) => {
            // Fingerprint gate (F09-02): a cache written under different
            // sources or an older cache format is not verified data for the
            // current pins.
            let expected = config_fingerprint(config);
            if cached.fingerprint.as_deref() != Some(expected.as_str()) {
                return (
                    ExternalCatalog::default(),
                    Some(
                        "catalog cache is from different sources or an older format; ignoring"
                            .to_string(),
                    ),
                );
            }
            (cached, None)
        }
        Err(error) => (
            ExternalCatalog::default(),
            Some(format!("catalog cache is corrupt: {error}")),
        ),
    }
}

/// Version of the on-disk catalog cache format. A change that makes older
/// cached data unusable bumps this, so the fingerprint no longer matches and
/// the cache is refetched rather than read.
const CACHE_FORMAT_VERSION: u8 = 1;

/// Fingerprint of the source configuration and cache format (F09-02):
/// version plus kind plus location plus pin, so a URL/file/hash change or a
/// format change invalidates the old cache.
fn config_fingerprint(config: &CatalogConfig) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update([CACHE_FORMAT_VERSION]);
    hasher.update([config.source.len() as u8]);
    for source in &config.source {
        hasher.update(source.kind_name().as_bytes());
        hasher.update([0]);
        hasher.update(source.location().as_bytes());
        hasher.update([0]);
        hasher.update(source.sha256.as_deref().unwrap_or("").as_bytes());
        hasher.update([0]);
    }
    hex::encode(hasher.finalize())
}

fn cache_path_identity(path: &Path) -> std::io::Result<PathBuf> {
    match std::fs::canonicalize(path) {
        Ok(path) => Ok(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let file_name = path
                .file_name()
                .ok_or_else(|| std::io::Error::other("catalog path has no file name"))?;
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            Ok(parent.canonicalize()?.join(file_name))
        }
        Err(error) => Err(error),
    }
}

/// Durability sync for the temp cache file before it is renamed over the
/// cache. Unix only; other platforms have no `sync_all` step.
fn sync_temp_file(file: &std::fs::File) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        file.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        Ok(())
    }
}

/// Durability sync for the cache parent directory after the atomic rename.
/// Opening or syncing the directory can fail (for example, permission or
/// I/O errors); the caller maps any failure to a static durability error.
fn sync_parent_dir(parent: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(parent)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = parent;
        Ok(())
    }
}

/// Atomic cache publish with durability syncs. `sync_file` runs before the
/// rename and `sync_parent` runs after it; production callers pass
/// [`sync_temp_file`] and [`sync_parent_dir`], while tests inject failures at
/// each point deterministically.
fn write_cache(
    config: &CatalogConfig,
    catalog: &ExternalCatalog,
    sync_file: fn(&std::fs::File) -> std::io::Result<()>,
    sync_parent: fn(&Path) -> std::io::Result<()>,
) -> Result<(), &'static str> {
    let Some(path) = cache_path(config) else {
        return Ok(());
    };
    let target = RefreshTarget::file(&path, None);
    let Some(parent) = path.parent() else {
        target.warn("no_parent", None);
        return Err("catalog cache path has no parent directory");
    };
    std::fs::create_dir_all(parent).map_err(|e| {
        target.warn("create_directory", Some(&e));
        "catalog cache directory could not be created"
    })?;
    let cache_identity = cache_path_identity(&path).map_err(|e| {
        target.warn("check_cache_path", Some(&e));
        "catalog cache path could not be checked for source conflicts"
    })?;
    for (index, source) in config.source.iter().enumerate() {
        let Some(file) = source.file.as_deref() else {
            continue;
        };
        let source_path = PathBuf::from(expand_home(file));
        let source_identity = cache_path_identity(&source_path).map_err(|e| {
            RefreshTarget::file(&source_path, Some(index)).warn("check_source_path", Some(&e));
            "catalog source path could not be checked for cache conflicts"
        })?;
        if cache_identity == source_identity {
            RefreshTarget::file(&path, Some(index)).warn("cache_source_conflict", None);
            return Err("catalog cache path must not replace a configured file source");
        }
    }
    let mut cached = catalog.clone();
    if cached.fingerprint.is_none() {
        cached.fingerprint = Some(config_fingerprint(config));
    }
    let bytes = serde_json::to_vec_pretty(&cached).map_err(|_| {
        target.warn("serialize_cache", None);
        "catalog cache is not serializable"
    })?;
    if bytes.len() > MODELS_DEV_BODY_LIMIT_BYTES {
        target.warn("cache_limit", None);
        return Err("catalog cache exceeds the configured size limit");
    }
    // Unique temp name (F09-03): concurrent refreshes must not share one
    // fixed `.tmp` path and clobber each other's publish. The temp is
    // created exclusively (`create_new`) so a colliding path or symlink is
    // never followed or overwritten; an owned-temp guard removes it when
    // the write or publish below fails.
    struct OwnedTemp {
        path: std::path::PathBuf,
        published: bool,
    }
    impl Drop for OwnedTemp {
        fn drop(&mut self) {
            if !self.published {
                let _ = std::fs::remove_file(&self.path);
            }
        }
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let pid = std::process::id();
    // A colliding unique name is retried with a per-attempt suffix instead
    // of overwriting; no dependencies, no symlink following.
    let write_error = |cause, e| {
        target.warn(cause, Some(&e));
        "catalog cache could not be written"
    };
    let mut attempt: u32 = 0;
    loop {
        let tmp = parent.join(format!(".llm-catalog-{pid}-{nanos}-{attempt}.tmp"));
        let file = match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
        {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && attempt < 8 => {
                attempt += 1;
                continue;
            }
            Err(e) => return Err(write_error("create_temp", e)),
        };
        let mut guard = OwnedTemp {
            path: tmp.clone(),
            published: false,
        };
        {
            use std::io::Write as _;
            let mut file = file;
            file.write_all(&bytes)
                .map_err(|e| write_error("write_temp", e))?;
            sync_file(&file).map_err(|e| write_error("sync_temp", e))?;
        }
        std::fs::rename(&tmp, &path).map_err(|e| {
            target.warn("rename_cache", Some(&e));
            "catalog cache could not be published"
        })?;
        guard.published = true;
        // The rename already published the complete new cache, so a parent
        // directory sync failure must not roll the file back and must not
        // claim the previous file remained. Report a static durability error;
        // `refresh` keeps its previous in-memory snapshot on any such error.
        return sync_parent(parent).map_err(|e| {
            target.warn("sync_parent", Some(&e));
            "catalog cache could not be made durable"
        });
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct ModelsDevModel {
    name: Option<String>,
    reasoning: bool,
    reasoning_options: Vec<ModelsDevReasoningOption>,
    tool_call: bool,
    structured_output: bool,
    temperature: bool,
    attachment: bool,
    modalities: Option<ModelsDevModalities>,
    limit: Option<ModelsDevLimit>,
    cost: Option<ModelsDevCost>,
    status: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ModelsDevReasoningOption {
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    values: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct ModelsDevModalities {
    #[serde(default)]
    input: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct ModelsDevLimit {
    context: Option<u64>,
    output: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct ModelsDevCost {
    input: Option<f64>,
    output: Option<f64>,
    cache_read: Option<f64>,
    cache_write: Option<f64>,
    /// Context tiers: the rates that apply to a whole request once its
    /// prompt input reaches a tier's threshold. The source's shape is not
    /// pinned, so every tier is read on its own.
    #[serde(default)]
    tiers: Vec<Value>,
}

/// One context tier as the source publishes it: the band it names, and the
/// rates in the same fields the base cost row uses.
#[derive(Debug, Deserialize)]
struct ModelsDevCostTier {
    #[serde(flatten)]
    rates: ModelsDevCost,
    tier: ModelsDevCostBand,
}

/// The band a tier row names: its kind, and the size the band starts above.
#[derive(Debug, Deserialize)]
struct ModelsDevCostBand {
    #[serde(rename = "type")]
    kind: Option<String>,
    size: Option<u64>,
}

/// Maps source bands to shared tiers: context thresholds are one token past
/// the published size; unusable schedules keep flat rates and report model IDs.
fn map_models_dev_tiers(cost: Option<&ModelsDevCost>) -> Result<Vec<policy::CostTier>, String> {
    let mut mapped = Vec::new();
    for row in cost.into_iter().flat_map(|cost| cost.tiers.iter()) {
        let Ok(row) = serde_json::from_value::<ModelsDevCostTier>(row.clone()) else {
            return Err("a tier qcg cannot read".to_string());
        };
        // A row that names another kind of band prices no request.
        if row.tier.kind.as_deref() != Some("context") {
            continue;
        }
        let size = row.tier.size.ok_or("a tier qcg cannot read")?;
        mapped.push(policy::CostTier {
            threshold_tokens: size.checked_add(1).ok_or("a tier qcg cannot read")?,
            input_cost_per_million_usd: row.rates.input,
            cache_read_input_cost_per_million_usd: row.rates.cache_read,
            cache_creation_input_cost_per_million_usd: row.rates.cache_write,
            output_cost_per_million_usd: row.rates.output,
        });
    }
    if mapped.is_empty() && cost.is_some_and(|cost| !cost.tiers.is_empty()) {
        return Err("the source names no context tier band".to_string());
    }
    // Sort source tiers because validation assumes increasing thresholds.
    mapped.sort_by_key(|tier| tier.threshold_tokens);
    policy::validate_cost_tiers(&mapped).map_err(|error| error.to_string())?;
    Ok(mapped)
}

#[derive(Debug, Deserialize)]
struct ModelsDevProvider {
    #[serde(default)]
    models: BTreeMap<String, ModelsDevModel>,
}

/// Maps models.dev `api.json` to metadata; unknown fields are ignored and
/// malformed JSON fails closed instead of silently emptying the model list.
fn map_models_dev(text: &str) -> serde_json::Result<ExternalCatalog> {
    let providers: BTreeMap<String, ModelsDevProvider> = serde_json::from_str(text)?;
    let mut mapped = ExternalCatalog::default();
    for (provider_id, provider) in providers {
        let mut models = BTreeMap::new();
        for (model_id, model) in provider.models {
            let mut capabilities = crate::types::Capabilities {
                tool_use: model.tool_call,
                json_schema: model.structured_output,
                temperature: model.temperature,
                ..crate::types::Capabilities::default()
            };
            if let Some(modalities) = &model.modalities {
                capabilities.image_input = modalities.input.iter().any(|m| m == "image");
                capabilities.audio_input = modalities.input.iter().any(|m| m == "audio");
                capabilities.file_input =
                    modalities.input.iter().any(|m| m == "pdf" || m == "file");
            }
            if model.attachment {
                capabilities.image_input = true;
                capabilities.file_input = true;
            }
            let reasoning_effort = if model.reasoning {
                model
                    .reasoning_options
                    .iter()
                    .filter(|option| option.kind.as_deref() == Some("effort"))
                    .flat_map(|option| option.values.iter())
                    .filter_map(|value| ReasoningEffort::from_snake_case(value))
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            let cost = model.cost.as_ref();
            // Unusable schedules keep flat rates and are reported by model,
            // so tier pricing is never silently off.
            let cost_tiers = match map_models_dev_tiers(cost) {
                Ok(tiers) => tiers,
                Err(reason) => {
                    mapped.model_errors
                        .entry(provider_id.clone())
                        .or_default()
                        .entry(model_id.clone())
                        .or_default()
                        .push(format!(
                            "model `{model_id}`: its context tier schedule could not be used ({reason})"
                        ));
                    Vec::new()
                }
            };
            let enabled = (model.status.as_deref() == Some("deprecated")).then_some(false);
            models.insert(
                model_id.clone(),
                ModelSpec {
                    id: model_id,
                    label: model.name,
                    capabilities: Some(capabilities),
                    reasoning_effort: Some(reasoning_effort),
                    input_cost_per_million_usd: cost.and_then(|c| c.input),
                    cache_creation_input_cost_per_million_usd: cost.and_then(|c| c.cache_write),
                    cache_read_input_cost_per_million_usd: cost.and_then(|c| c.cache_read),
                    output_cost_per_million_usd: cost.and_then(|c| c.output),
                    cost_tiers,
                    prompt_cache_retention: None,
                    prompt_cache_ttl_write_multiplier: None,
                    prompt_cache_explicit_mode: None,
                    context_tokens: model.limit.as_ref().and_then(|limit| limit.context),
                    max_output_tokens: model.limit.as_ref().and_then(|limit| limit.output),
                    enabled,
                },
            );
        }
        mapped.providers.insert(provider_id, models);
    }
    Ok(mapped)
}

#[cfg(test)]
mod tests;
