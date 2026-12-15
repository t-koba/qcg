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

// Old caches grouped advisories by provider; retain their advisories per model.
fn deserialize_model_errors<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<ModelErrors, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Warnings {
        Current(ModelErrors),
        Legacy(BTreeMap<String, Vec<String>>),
    }
    let mut providers = match Warnings::deserialize(deserializer)? {
        Warnings::Current(providers) => providers,
        Warnings::Legacy(providers) => {
            let mut migrated = ModelErrors::new();
            for (provider, warnings) in providers {
                let models = migrated.entry(provider).or_default();
                for warning in warnings {
                    let (model, _) = warning
                        .strip_prefix("model `")
                        .and_then(|text| text.split_once("`: "))
                        .ok_or_else(|| serde::de::Error::custom("invalid legacy model advisory"))?;
                    models.entry(model.to_owned()).or_default().push(warning);
                }
            }
            migrated
        }
    };
    for warning in providers
        .values_mut()
        .flat_map(|models| models.values_mut())
        .flatten()
    {
        // Registry or contract tiers may price requests instead of flat rates.
        warning.truncate(warning.trim_end_matches(", so its flat rates apply").len());
    }
    Ok(providers)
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
        let config = config.unwrap_or_default();
        config.validate()?;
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
                    .timeout(policy::catalog_fetch_timeout(policy::operational_limits()))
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
        let mut request = self
            .client
            .get(url)
            .timeout(policy::catalog_fetch_timeout(policy::operational_limits()));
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
            // sources is not verified data for the current pins.
            let expected = config_fingerprint(config);
            if cached.fingerprint.as_deref() != Some(expected.as_str()) {
                return (
                    ExternalCatalog::default(),
                    Some("catalog cache is from different sources; ignoring".to_string()),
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

/// Fingerprint of the source configuration (F09-02): kind plus location
/// plus pin, so a URL/file/hash change invalidates the old cache.
fn config_fingerprint(config: &CatalogConfig) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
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
mod tests {
    use super::*;
    use crate::provider::ProvidersFile;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener as AsyncTcpListener;
    use tokio::sync::oneshot;

    const MODELS_DEV_FIXTURE: &str = r#"
{
  "openai": {
    "models": {
      "gpt-5.2": {
        "name": "GPT-5.2",
        "reasoning": true,
        "reasoning_options": [
          { "type": "effort", "values": ["none", "low", "xhigh"] }
        ],
        "tool_call": true,
        "structured_output": true,
        "temperature": true,
        "attachment": true,
        "modalities": { "input": ["text", "image"], "output": ["text"] },
        "limit": { "context": 400000, "output": 128000 },
        "cost": { "input": 1.75, "output": 14, "cache_read": 0.175, "cache_write": 2.5 },
        "status": "deprecated"
      },
      "plain": { "tool_call": false, "cost": { "input": 1.0, "output": 2.0 } }
    }
  }
}
"#;

    #[tokio::test]
    async fn anthropic_new_version_clamps_catalog_sampling_capabilities() {
        let file = ProvidersFile::parse(
            r#"
[[provider]]
id = "anthropic-new"
api = "anthropic_messages"
base_url = "https://example.test/v1"
api_version = "2026-10-21"
sampling_removed_api_version = "2026-10-21"

[[provider.models]]
id = "declared"
"#,
        )
        .expect("registry must parse");
        let service = CatalogService::new(file.provider, None).expect("catalog service");
        let mut external = map_models_dev(
            r#"{
              "anthropic-new": {
                "models": {
                  "declared": { "temperature": true },
                  "external-only": { "temperature": true }
                }
              }
            }"#,
        )
        .expect("external catalog");
        for model in external
            .providers
            .get_mut("anthropic-new")
            .expect("external provider")
            .values_mut()
        {
            model
                .capabilities
                .as_mut()
                .expect("mapped capabilities")
                .top_p = true;
        }
        {
            let mut snapshot = service
                .snapshot
                .write()
                .unwrap_or_else(|error| error.into_inner());
            snapshot.external = Arc::new(external);
        }
        service.rebuild_models();
        for id in ["declared", "external-only"] {
            let capabilities = service
                .model_capabilities("anthropic-new", id)
                .expect("effective capabilities");
            assert!(!capabilities.temperature, "{id}");
            assert!(!capabilities.top_p, "{id}");
            let spec = service.model_spec("anthropic-new", id).expect("model spec");
            let capabilities = spec.capabilities.expect("merged capabilities");
            assert!(!capabilities.temperature, "{id}");
            assert!(!capabilities.top_p, "{id}");
        }
        let view = service.view(false).await;
        let provider = view
            .providers
            .iter()
            .find(|provider| provider.id == "anthropic-new")
            .expect("provider view");
        for id in ["declared", "external-only"] {
            let model = provider
                .models
                .iter()
                .find(|model| model.id == id)
                .expect("model view");
            assert!(!model.capabilities.temperature, "{id}");
            assert!(!model.capabilities.top_p, "{id}");
        }
    }

    #[test]
    fn configured_sampling_removal_version_clamps_catalog_metadata() {
        let file = ProvidersFile::parse(
            r#"
[[provider]]
id = "anthropic-cutoff"
api = "anthropic_messages"
base_url = "https://example.test/v1"
api_version = "2025-06-01"
sampling_removed_api_version = "2025-01-01"
"#,
        )
        .expect("registry must parse");
        let service = CatalogService::new(file.provider, None).expect("catalog service");
        let external = map_models_dev(
            r#"{"anthropic-cutoff":{"models":{"external":{"temperature":true,"top_p":true}}}}"#,
        )
        .expect("external catalog");
        {
            let mut snapshot = service
                .snapshot
                .write()
                .unwrap_or_else(|error| error.into_inner());
            snapshot.external = Arc::new(external);
        }
        service.rebuild_models();
        let capabilities = service
            .model_capabilities("anthropic-cutoff", "external")
            .expect("effective capabilities");
        assert!(!capabilities.temperature);
        assert!(!capabilities.top_p);
    }

    #[test]
    fn anthropic_row_without_cutoff_keeps_catalog_sampling_capabilities() {
        let file = ProvidersFile::parse(
            r#"
[[provider]]
id = "anthropic-free"
api = "anthropic_messages"
base_url = "https://example.test/v1"
api_version = "2026-10-21"
"#,
        )
        .expect("registry must parse");
        let service = CatalogService::new(file.provider, None).expect("catalog service");
        let mut external =
            map_models_dev(r#"{"anthropic-free":{"models":{"external":{"temperature":true}}}}"#)
                .expect("external catalog");
        for model in external
            .providers
            .get_mut("anthropic-free")
            .expect("external provider")
            .values_mut()
        {
            model
                .capabilities
                .as_mut()
                .expect("mapped capabilities")
                .top_p = true;
        }
        {
            let mut snapshot = service
                .snapshot
                .write()
                .unwrap_or_else(|error| error.into_inner());
            snapshot.external = Arc::new(external);
        }
        service.rebuild_models();
        let capabilities = service
            .model_capabilities("anthropic-free", "external")
            .expect("effective capabilities");
        assert!(capabilities.temperature);
        assert!(capabilities.top_p);
        let spec = service
            .model_spec("anthropic-free", "external")
            .expect("model spec");
        let capabilities = spec.capabilities.expect("merged capabilities");
        assert!(capabilities.temperature);
        assert!(capabilities.top_p);
    }

    #[test]
    fn models_dev_maps_reasoning_effort_capabilities_and_pricing() {
        let catalog = map_models_dev(MODELS_DEV_FIXTURE).expect("fixture must map");
        let models = catalog.providers.get("openai").expect("provider entry");
        let gpt = models.get("gpt-5.2").expect("model entry");
        assert_eq!(gpt.label.as_deref(), Some("GPT-5.2"));
        assert_eq!(
            gpt.reasoning_effort,
            Some(vec![
                ReasoningEffort::None,
                ReasoningEffort::Low,
                ReasoningEffort::Xhigh
            ])
        );
        let capabilities = gpt.capabilities.as_ref().expect("capabilities");
        assert!(capabilities.tool_use);
        assert!(capabilities.json_schema);
        assert!(capabilities.temperature);
        assert!(capabilities.image_input);
        assert!(capabilities.file_input);
        assert_eq!(gpt.input_cost_per_million_usd, Some(1.75));
        assert_eq!(gpt.cache_read_input_cost_per_million_usd, Some(0.175));
        assert_eq!(gpt.cache_creation_input_cost_per_million_usd, Some(2.5));
        assert_eq!(gpt.output_cost_per_million_usd, Some(14.0));
        assert_eq!(gpt.context_tokens, Some(400_000));
        assert_eq!(gpt.max_output_tokens, Some(128_000));
        assert_eq!(gpt.enabled, Some(false), "deprecated models stay hidden");

        let plain = models.get("plain").expect("plain model");
        assert!(!plain.capabilities.as_ref().expect("caps").tool_use);
        assert_eq!(plain.reasoning_effort, Some(Vec::new()));
        assert_eq!(plain.input_cost_per_million_usd, Some(1.0));
        assert_eq!(plain.cache_read_input_cost_per_million_usd, None);
        assert_eq!(plain.cache_creation_input_cost_per_million_usd, None);
        assert_eq!(plain.output_cost_per_million_usd, Some(2.0));
        assert_eq!(plain.context_tokens, None);
        assert_eq!(plain.max_output_tokens, None);
    }

    #[test]
    fn models_dev_cache_rates_yield_to_explicit_override() {
        let catalog = map_models_dev(MODELS_DEV_FIXTURE).expect("fixture must map");
        let base = catalog.providers["openai"]["gpt-5.2"].clone();
        let pricing = base.pricing().expect("mapped pricing");
        assert_eq!(pricing.cache_read_input_cost_per_million_usd, Some(0.175));
        assert_eq!(pricing.cache_creation_input_cost_per_million_usd, Some(2.5));
        let over = ModelSpec {
            id: base.id.clone(),
            label: None,
            capabilities: None,
            reasoning_effort: None,
            input_cost_per_million_usd: None,
            cache_creation_input_cost_per_million_usd: Some(3.0),
            cache_read_input_cost_per_million_usd: Some(0.0),
            output_cost_per_million_usd: None,
            cost_tiers: Vec::new(),
            prompt_cache_retention: None,
            prompt_cache_explicit_mode: None,
            context_tokens: None,
            max_output_tokens: None,
            enabled: None,
        };
        let merged = merge_model(&base, &over);
        assert_eq!(merged.cache_read_input_cost_per_million_usd, Some(0.0));
        assert_eq!(merged.cache_creation_input_cost_per_million_usd, Some(3.0));
        assert_eq!(merged.input_cost_per_million_usd, Some(1.75));
        assert_eq!(merged.output_cost_per_million_usd, Some(14.0));
    }

    const MODELS_DEV_TIER_FIXTURE: &str = r#"
{
  "openai": {
    "models": {
      "tiered": {
        "cost": {
          "input": 1.0,
          "output": 2.0,
          "cache_read": 0.1,
          "cache_write": 1.25,
          "tiers": [
            {
              "tier": { "type": "context", "size": 272000 },
              "input": 2.0,
              "output": 4.0,
              "cache_read": 0.2,
              "cache_write": 2.5
            }
          ]
        }
      },
      "short-band": {
        "cost": {
          "input": 3.0,
          "output": 6.0,
          "tiers": [
            {
              "tier": { "type": "context", "size": 128000 },
              "input": 6.0,
              "output": 12.0
            }
          ]
        }
      },
      "unordered": {
        "cost": {
          "input": 1.0,
          "output": 2.0,
          "tiers": [
            { "tier": { "type": "context", "size": 400000 }, "input": 4.0 },
            { "tier": { "type": "context", "size": 200000 }, "input": 2.0 }
          ]
        }
      },
      "other-band": {
        "cost": {
          "input": 1.0,
          "output": 2.0,
          "tiers": [ { "tier": { "type": "batch", "size": 1000 }, "input": 0.5 } ]
        }
      },
      "unreadable": {
        "cost": {
          "input": 1.0,
          "output": 2.0,
          "tiers": [ { "tier": { "type": "context" }, "input": 2.0 } ]
        }
      }
    }
  }
}
"#;

    #[test]
    fn models_dev_tiers_are_read_from_the_published_band() {
        let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
        let tiered = &catalog.providers["openai"]["tiered"];
        assert_eq!(tiered.cost_tiers.len(), 1);
        // The published size is the size the band starts above, so qcg's
        // inclusive-from threshold is one token past it.
        assert_eq!(tiered.cost_tiers[0].threshold_tokens, 272_001);
        assert_eq!(tiered.cost_tiers[0].input_cost_per_million_usd, Some(2.0));
        assert_eq!(tiered.cost_tiers[0].output_cost_per_million_usd, Some(4.0));
        // The tier keeps the cache rates the source published for it.
        assert_eq!(
            tiered.cost_tiers[0].cache_read_input_cost_per_million_usd,
            Some(0.2)
        );
        assert_eq!(
            tiered.cost_tiers[0].cache_creation_input_cost_per_million_usd,
            Some(2.5)
        );
        // The band size is the model's own: another model publishes
        // another size.
        let short = &catalog.providers["openai"]["short-band"];
        assert_eq!(short.cost_tiers[0].threshold_tokens, 128_001);
        assert_eq!(short.cost_tiers[0].input_cost_per_million_usd, Some(6.0));
    }

    #[test]
    fn a_request_of_the_published_size_stays_in_the_shorter_band() {
        let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
        let tiered = &catalog.providers["openai"]["tiered"];
        let base = policy::CostRates {
            input: tiered.input_cost_per_million_usd,
            cache_read: tiered.cache_read_input_cost_per_million_usd,
            cache_creation: tiered.cache_creation_input_cost_per_million_usd,
            output: tiered.output_cost_per_million_usd,
        };
        let at_size = base.resolve(policy::select_cost_tier(&tiered.cost_tiers, 272_000));
        assert_eq!(
            at_size.input,
            Some(1.0),
            "a request of exactly the published size is priced by the base row"
        );
        let above = base.resolve(policy::select_cost_tier(&tiered.cost_tiers, 272_001));
        assert_eq!(above.input, Some(2.0));
        assert_eq!(above.cache_read, Some(0.2));
    }

    #[test]
    fn tiers_published_out_of_order_are_sorted_before_they_are_validated() {
        let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
        let unordered = &catalog.providers["openai"]["unordered"];
        let thresholds = unordered
            .cost_tiers
            .iter()
            .map(|tier| tier.threshold_tokens)
            .collect::<Vec<_>>();
        assert_eq!(thresholds, vec![200_001, 400_001]);
    }

    #[test]
    fn a_row_that_is_not_a_context_band_prices_no_request() {
        let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
        let other = &catalog.providers["openai"]["other-band"];
        assert!(other.cost_tiers.is_empty());
        // The model's flat rates stay in place.
        assert_eq!(other.input_cost_per_million_usd, Some(1.0));
        assert_eq!(other.output_cost_per_million_usd, Some(2.0));
        // A model the source gives no context band for is reported, so
        // tier pricing being off is never silent.
        let warnings = &catalog.model_errors["openai"]["other-band"];
        assert!(
            warnings
                .iter()
                .any(|warning| warning.contains("model `other-band`")),
            "the warning stays keyed to its model: {warnings:?}"
        );
    }

    #[test]
    fn an_unreadable_tier_keeps_the_flat_rates_and_is_reported() {
        let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
        let unreadable = &catalog.providers["openai"]["unreadable"];
        assert!(unreadable.cost_tiers.is_empty());
        assert_eq!(unreadable.input_cost_per_million_usd, Some(1.0));
        assert_eq!(unreadable.output_cost_per_million_usd, Some(2.0));
        let warnings = &catalog.model_errors["openai"]["unreadable"];
        assert!(
            warnings
                .iter()
                .any(|warning| warning.contains("model `unreadable`")),
            "the warning stays keyed to its model: {warnings:?}"
        );
        assert!(!catalog.model_errors["openai"].contains_key("tiered"));
        // A provider whose schedule qcg could read carries no warning.
        assert!(!catalog.model_errors.contains_key("anthropic"));
    }

    #[test]
    fn catalog_tiers_show_effective_rates_at_inclusive_thresholds() {
        let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).unwrap();
        let mut model = catalog.providers["openai"]["short-band"].clone();
        model.cost_tiers[0].cache_read_input_cost_per_million_usd = Some(0.0);
        let view = model_view(&model, "external", &Default::default());
        assert_eq!(view.input_cost_per_million_usd, Some(3.0));
        assert_eq!(view.cache_creation_input_cost_per_million_usd, None);
        let tier = &view.cost_tiers[0];
        assert_eq!(tier.threshold_tokens, 128_001);
        assert_eq!(tier.input_cost_per_million_usd, Some(6.0));
        assert_eq!(tier.cache_read_input_cost_per_million_usd, Some(0.0));
        // Missing tier cache price falls back to base input, NOT tier input.
        assert_eq!(tier.cache_creation_input_cost_per_million_usd, Some(3.0));
        assert_eq!(tier.output_cost_per_million_usd, Some(12.0));
        let below = model.rates().resolve(policy::select_cost_tier(
            &model.cost_tiers,
            tier.threshold_tokens - 1,
        ));
        let at = model.rates().resolve(policy::select_cost_tier(
            &model.cost_tiers,
            tier.threshold_tokens,
        ));
        assert_eq!(below.input, view.input_cost_per_million_usd);
        assert_eq!(at.input, tier.input_cost_per_million_usd);
        assert_eq!(at.cache_read, tier.cache_read_input_cost_per_million_usd);
        assert_eq!(
            at.cache_creation,
            tier.cache_creation_input_cost_per_million_usd
        );
        assert_eq!(at.output, tier.output_cost_per_million_usd);

        model.input_cost_per_million_usd = None;
        model.output_cost_per_million_usd = None;
        model.cost_tiers[0].output_cost_per_million_usd = None;
        let json =
            serde_json::to_value(model_view(&model, "external", &Default::default())).unwrap();
        assert!(json["cost_tiers"][0]["cache_creation_input_cost_per_million_usd"].is_null());
        assert!(json["cost_tiers"][0]["output_cost_per_million_usd"].is_null());
        assert_eq!(
            json["cost_tiers"][0]["cache_read_input_cost_per_million_usd"],
            0.0
        );
        model.cost_tiers.clear();
        assert!(
            model_view(&model, "external", &Default::default())
                .cost_tiers
                .is_empty()
        );
    }

    #[test]
    fn a_registry_pinned_rate_prices_every_inherited_tier() {
        let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
        let external = catalog.providers["openai"]["tiered"].clone();
        let registry = ModelSpec {
            id: external.id.clone(),
            label: None,
            capabilities: None,
            reasoning_effort: None,
            input_cost_per_million_usd: Some(0.5),
            cache_creation_input_cost_per_million_usd: None,
            cache_read_input_cost_per_million_usd: None,
            output_cost_per_million_usd: None,
            cost_tiers: Vec::new(),
            prompt_cache_retention: None,
            prompt_cache_explicit_mode: None,
            context_tokens: None,
            max_output_tokens: None,
            enabled: None,
        };
        let merged = merge_model(&external, &registry);
        assert_eq!(merged.input_cost_per_million_usd, Some(0.5));
        assert_eq!(merged.cost_tiers.len(), 1);
        // The pinned rate prices the tier, exactly as a contract pin does.
        assert_eq!(merged.cost_tiers[0].input_cost_per_million_usd, Some(0.5));
        // The tier contributes the categories the pin leaves open.
        assert_eq!(
            merged.cost_tiers[0].cache_read_input_cost_per_million_usd,
            Some(0.2)
        );
        assert_eq!(
            merged.cost_tiers[0].cache_creation_input_cost_per_million_usd,
            Some(2.5)
        );
        assert_eq!(merged.cost_tiers[0].output_cost_per_million_usd, Some(4.0));
        assert_eq!(merged.cost_tiers[0].threshold_tokens, 272_001);
        let view = model_view(&merged, "explicit + external", &Default::default());
        assert_eq!(view.input_cost_per_million_usd, Some(0.5));
        let tier = &view.cost_tiers[0];
        assert_eq!(tier.threshold_tokens, 272_001);
        assert_eq!(tier.input_cost_per_million_usd, Some(0.5));
        assert_eq!(tier.cache_read_input_cost_per_million_usd, Some(0.2));
        assert_eq!(tier.cache_creation_input_cost_per_million_usd, Some(2.5));
        assert_eq!(tier.output_cost_per_million_usd, Some(4.0));
    }

    #[test]
    fn a_registry_tier_list_replaces_the_external_one() {
        let catalog = map_models_dev(MODELS_DEV_TIER_FIXTURE).expect("fixture must map");
        let external = catalog.providers["openai"]["tiered"].clone();
        let registry = ModelSpec {
            id: external.id.clone(),
            label: None,
            capabilities: None,
            reasoning_effort: None,
            input_cost_per_million_usd: None,
            cache_creation_input_cost_per_million_usd: None,
            cache_read_input_cost_per_million_usd: None,
            output_cost_per_million_usd: None,
            cost_tiers: vec![policy::CostTier {
                threshold_tokens: 100_000,
                input_cost_per_million_usd: Some(3.0),
                cache_read_input_cost_per_million_usd: None,
                cache_creation_input_cost_per_million_usd: None,
                output_cost_per_million_usd: None,
            }],
            prompt_cache_retention: None,
            prompt_cache_explicit_mode: None,
            context_tokens: None,
            max_output_tokens: None,
            enabled: None,
        };
        let merged = merge_model(&external, &registry);
        assert_eq!(merged.cost_tiers.len(), 1);
        assert_eq!(merged.cost_tiers[0].threshold_tokens, 100_000);
        assert_eq!(merged.cost_tiers[0].input_cost_per_million_usd, Some(3.0));
        let view = model_view(&merged, "explicit + external", &Default::default());
        assert_eq!(view.input_cost_per_million_usd, Some(1.0));
        assert_eq!(view.cost_tiers.len(), 1);
        let tier = &view.cost_tiers[0];
        assert_eq!(tier.threshold_tokens, 100_000);
        assert_eq!(tier.input_cost_per_million_usd, Some(3.0));
        assert_eq!(tier.cache_read_input_cost_per_million_usd, Some(0.1));
        assert_eq!(tier.cache_creation_input_cost_per_million_usd, Some(1.25));
        assert_eq!(tier.output_cost_per_million_usd, Some(2.0));
    }

    #[tokio::test]
    async fn a_dropped_tier_schedule_is_a_model_warning_not_provider_error() {
        use crate::provider::ProvidersFile;
        let file = ProvidersFile::parse(
            r#"
[[provider]]
id = "openai"
api = "chat_completions"
base_url = "https://example.test/v1"
[[provider.models]]
id = "unreadable"
[[provider.models.cost_tiers]]
threshold_tokens = 100_000
input_cost_per_million_usd = 3.0
"#,
        )
        .expect("registry must parse");
        let service = CatalogService::new(file.provider, None).expect("catalog service");
        {
            let mut snapshot = service
                .snapshot
                .write()
                .unwrap_or_else(|error| error.into_inner());
            snapshot.external = Arc::new(map_models_dev(MODELS_DEV_TIER_FIXTURE).unwrap());
        }
        let view = service.view(false).await;
        let provider = view
            .providers
            .iter()
            .find(|provider| provider.id == "openai")
            .expect("provider view");
        assert!(
            provider.error.is_none(),
            "model advisory is not a provider failure"
        );
        let model = provider
            .models
            .iter()
            .find(|model| model.id == "unreadable")
            .expect("the affected model remains visible");
        assert_eq!(
            model.warning.as_deref(),
            Some(
                "model `unreadable`: its context tier schedule could not be used (a tier qcg cannot read)"
            )
        );
        assert_eq!(model.source, "explicit + external");
        assert_eq!(model.input_cost_per_million_usd, Some(1.0));
        assert_eq!(model.cost_tiers.len(), 1);
        let tier = &model.cost_tiers[0];
        assert_eq!(tier.threshold_tokens, 100_000);
        assert_eq!(tier.input_cost_per_million_usd, Some(3.0));
        assert_eq!(tier.output_cost_per_million_usd, Some(2.0));
    }

    #[tokio::test]
    async fn provider_discovery_failure_remains_in_provider_error() {
        use crate::provider::ProvidersFile;
        let file = ProvidersFile::parse(
            r#"
[[provider]]
id = "openai"
api = "chat_completions"
base_url = "http://127.0.0.1:1/v1"
models_discovery = "openai"
"#,
        )
        .expect("registry must parse");
        let service = CatalogService::new(file.provider, None).expect("catalog service");
        let provider = service
            .view(false)
            .await
            .providers
            .into_iter()
            .find(|provider| provider.id == "openai")
            .expect("provider view");
        assert_eq!(
            provider.error.as_deref(),
            Some("model discovery failed"),
            "the discovery failure remains visible without its internal detail"
        );
    }

    #[tokio::test]
    async fn discovery_failure_hides_credential_file_path() {
        use crate::provider::ProvidersFile;
        let dir = temp_catalog_dir("discovery-credential-path");
        let credential_path = dir.join("private-credential-path-sentinel");
        let env_name = format!("QCG_TEST_CATALOG_CREDENTIAL_FILE_{}", std::process::id());
        // SAFETY: this test uses a process-unique environment name.
        unsafe {
            std::env::set_var(&env_name, &credential_path);
        }
        let file = ProvidersFile::parse(&format!(
            r#"
[[provider]]
id = "openai"
api = "chat_completions"
base_url = "https://example.test/v1"
api_key_file_env = "{env_name}"
models_discovery = "openai"
"#
        ))
        .expect("registry must parse");
        let service = CatalogService::new(file.provider, None).expect("catalog service");
        let view = service.view(false).await;
        let provider = view
            .providers
            .into_iter()
            .find(|provider| provider.id == "openai")
            .expect("provider view");
        assert_eq!(provider.error.as_deref(), Some("model discovery failed"));
        let output = serde_json::to_string(&provider).expect("provider serializes");
        assert!(
            !output.contains("private-credential-path-sentinel")
                && !output.contains("No such file"),
            "discovery error leaked a credential path or OS detail: {output}"
        );
        // SAFETY: restore only the unique test variable.
        unsafe {
            std::env::remove_var(&env_name);
        }
        std::fs::remove_dir_all(dir).expect("test directory cleans");
    }

    #[tokio::test]
    async fn discovery_transport_errors_hide_base_url_paths() {
        use crate::provider::ProvidersFile;
        let file = ProvidersFile::parse(
            r#"
[[provider]]
id = "local"
api = "chat_completions"
base_url = "http://127.0.0.1:0/sentinel-private-path"
models_discovery = "openai"
"#,
        )
        .expect("registry must parse");
        let service = CatalogService::new(file.provider, None).expect("catalog service");
        let provider = service
            .view(false)
            .await
            .providers
            .into_iter()
            .find(|provider| provider.id == "local")
            .expect("provider view");
        let error = provider.error.expect("transport failure remains visible");
        assert_eq!(error, "model discovery failed");
        assert!(
            !error.contains("sentinel-private-path"),
            "the configured URL path must not be exposed: {error}"
        );
    }

    #[test]
    fn explicit_models_override_external_metadata_field_by_field() {
        let external = ModelSpec {
            id: "gpt-5".into(),
            label: Some("External label".into()),
            capabilities: None,
            reasoning_effort: Some(vec![ReasoningEffort::Low, ReasoningEffort::High]),
            input_cost_per_million_usd: Some(1.0),
            cache_creation_input_cost_per_million_usd: None,
            cache_read_input_cost_per_million_usd: None,
            output_cost_per_million_usd: Some(2.0),
            cost_tiers: Vec::new(),
            prompt_cache_retention: None,
            prompt_cache_explicit_mode: None,
            context_tokens: Some(1000),
            max_output_tokens: Some(500),
            enabled: None,
        };
        let explicit = ModelSpec {
            id: "gpt-5".into(),
            label: Some("Explicit label".into()),
            capabilities: None,
            reasoning_effort: Some(vec![ReasoningEffort::Minimal]),
            input_cost_per_million_usd: None,
            cache_creation_input_cost_per_million_usd: None,
            cache_read_input_cost_per_million_usd: None,
            output_cost_per_million_usd: None,
            cost_tiers: Vec::new(),
            prompt_cache_retention: None,
            prompt_cache_explicit_mode: None,
            context_tokens: None,
            max_output_tokens: None,
            enabled: Some(false),
        };
        let merged = merge_model(&external, &explicit);
        assert_eq!(merged.label.as_deref(), Some("Explicit label"));
        assert_eq!(
            merged.reasoning_effort,
            Some(vec![ReasoningEffort::Minimal]),
            "explicit effort list wins"
        );
        assert_eq!(merged.input_cost_per_million_usd, Some(1.0));
        assert_eq!(merged.context_tokens, Some(1000));
        assert_eq!(merged.enabled, Some(false));
    }

    #[test]
    fn catalog_pricing_overrides_preserve_explicit_field_precedence() {
        let base: ModelSpec = serde_json::from_value(serde_json::json!({
            "id":"m", "input_cost_per_million_usd":2.0,
            "output_cost_per_million_usd":3.0,
            "cache_read_input_cost_per_million_usd":0.0,
            "cache_creation_input_cost_per_million_usd":4.0
        }))
        .unwrap();
        let mut over: ModelSpec = serde_json::from_value(serde_json::json!({
            "id":"m", "input_cost_per_million_usd":10.0,
            "output_cost_per_million_usd":20.0
        }))
        .unwrap();
        let merged = merge_model(&base, &over);
        assert_eq!(merged.input_cost_per_million_usd, Some(10.0));
        assert_eq!(merged.output_cost_per_million_usd, Some(20.0));
        assert_eq!(merged.cache_read_input_cost_per_million_usd, Some(0.0));
        assert_eq!(merged.cache_creation_input_cost_per_million_usd, Some(4.0));
        // Explicit fields override independently; unspecified rates retain the
        // external schedule so a partial override remains useful.
        over.output_cost_per_million_usd = None;
        let merged = merge_model(&base, &over);
        assert_eq!(merged.input_cost_per_million_usd, Some(10.0));
        assert_eq!(merged.output_cost_per_million_usd, Some(3.0));
        assert_eq!(merged.cache_read_input_cost_per_million_usd, Some(0.0));
        assert_eq!(merged.cache_creation_input_cost_per_million_usd, Some(4.0));
        over.input_cost_per_million_usd = None;
        over.cache_read_input_cost_per_million_usd = Some(0.5);
        let merged = merge_model(&base, &over);
        assert_eq!(merged.input_cost_per_million_usd, Some(2.0));
        assert_eq!(merged.output_cost_per_million_usd, Some(3.0));
        assert_eq!(merged.cache_read_input_cost_per_million_usd, Some(0.5));
        assert_eq!(merged.cache_creation_input_cost_per_million_usd, Some(4.0));
    }

    #[test]
    fn cached_external_catalog_refines_capabilities_and_pricing() {
        let dir = std::env::temp_dir().join(format!(
            "catalog-cache-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or_default()
        ));
        std::fs::create_dir_all(&dir).expect("cache dir");
        let cache = dir.join("catalog.json");
        // Fingerprint for a sourceless config (F09-02): sha256 of [0x00].
        // The cache is only trusted when it names the current sources.
        std::fs::write(
            &cache,
            format!(
                r#"{{
  "fetched_at": "{}",
  "fingerprint": "6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d",
  "providers": {{
    "openai": {{
      "gpt-from-cache": {{
        "id": "gpt-from-cache",
        "reasoning_effort": ["low", "high"],
        "input_cost_per_million_usd": 3.0,
        "cache_read_input_cost_per_million_usd": 0.0,
        "cache_creation_input_cost_per_million_usd": 4.0,
        "output_cost_per_million_usd": 12.0
      }}
    }}
  }}
}}"#,
                chrono::Utc::now().to_rfc3339()
            ),
        )
        .expect("cache write");
        let file = ProvidersFile::parse(&format!(
            r#"
[catalog]
cache = {:?}

[[provider]]
id = "openai"
api = "chat_completions"
base_url = "https://example.test/v1"
chat_token_limit_field = "max_completion_tokens"
capabilities = {{ tool_use = true, reasoning_effort = ["low"] }}
"#,
            cache.to_string_lossy()
        ))
        .expect("registry must parse");
        let service = CatalogService::new(file.provider, file.catalog).expect("catalog service");
        let capabilities = service
            .model_capabilities("openai", "gpt-from-cache")
            .expect("capabilities");
        assert!(capabilities.tool_use);
        assert_eq!(
            capabilities.reasoning_effort,
            vec![ReasoningEffort::Low, ReasoningEffort::High]
        );
        let pricing = service
            .model_pricing("openai", "gpt-from-cache")
            .expect("pricing");
        assert_eq!(pricing.input_cost_per_million_usd, Some(3.0));
        assert_eq!(pricing.cache_read_input_cost_per_million_usd, Some(0.0));
        assert_eq!(pricing.cache_creation_input_cost_per_million_usd, Some(4.0));
        assert_eq!(pricing.output_cost_per_million_usd, Some(12.0));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn openai_discovery_lists_models_over_loopback() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
        let address = listener.local_addr().expect("address");
        let handle = std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut request = [0_u8; 8192];
            let _ = stream.read(&mut request);
            let body = r#"{"data":[{"id":"alpha"},{"id":"beta"},{"id":"alpha"}]}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(response.as_bytes());
        });
        let file = ProvidersFile::parse(&format!(
            r#"
[[provider]]
id = "local"
api = "chat_completions"
base_url = "http://{address}/v1"
models_discovery = "openai"
"#
        ))
        .expect("registry must parse");
        let service = CatalogService::new(file.provider, None).expect("catalog service");
        let spec = service.provider("local").expect("provider");
        let models = service.discover(spec).await.expect("discovery");
        assert_eq!(models, vec!["alpha".to_string(), "beta".to_string()]);
        let _ = handle.join();
    }

    #[tokio::test]
    async fn discovery_normal_rotation_and_limits_share_one_path() {
        if env_process::isolated() {
            return;
        }
        // F03-03: normal listings, credential rotation, and the body limit
        // all flow through the same credentialed discovery path.
        use std::io::{Read, Write};
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
        let address = listener.local_addr().expect("address");
        let handle = std::thread::spawn(move || {
            // Four requests: key-1 listing, rotated key-2 listing, an
            // over-limit body, and a reflection attack with key-2.
            let bodies = [
                r#"{"data":[{"id":"alpha"}]}"#.to_string(),
                r#"{"data":[{"id":"alpha"}]}"#.to_string(),
                "x".repeat(2 * 1024 * 1024 + 1),
                r#"{"data":[{"id":"TEST-E2E-ROTATED-KEY-2"}]}"#.to_string(),
            ];
            for body in bodies {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") && head.len() < 65536 {
                    let mut byte = [0u8; 1];
                    match stream.read(&mut byte) {
                        Ok(0) | Err(_) => break,
                        Ok(_) => head.push(byte[0]),
                    }
                }
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });
        let file = ProvidersFile::parse(&format!(
            r#"
[[provider]]
id = "local"
api = "chat_completions"
base_url = "http://{address}/v1"
api_key_env = "TEST_DISCOVER_E2E_KEY"
models_discovery = "openai"
"#
        ))
        .expect("registry must parse");
        let service = CatalogService::new(file.provider, None).expect("catalog service");
        let spec = service.provider("local").expect("provider");
        // SAFETY: unique env name used only by this test.
        unsafe {
            std::env::set_var("TEST_DISCOVER_E2E_KEY", "TEST-E2E-KEY-1");
        }
        let models = service.discover(spec).await.expect("listing should pass");
        assert_eq!(models, vec!["alpha".to_string()]);
        // Rotation uses the same path with the new credential.
        unsafe {
            std::env::set_var("TEST_DISCOVER_E2E_KEY", "TEST-E2E-ROTATED-KEY-2");
        }
        let models = service.discover(spec).await.expect("rotated listing");
        assert_eq!(models, vec!["alpha".to_string()]);
        // Over-limit bodies fail closed on the same path.
        let error = service
            .discover(spec)
            .await
            .expect_err("over-limit body must fail");
        assert!(error.contains("exceeded"), "{error}");
        assert!(
            !error.contains("TEST-E2E-ROTATED-KEY-2"),
            "limits must not echo the credential: {error}"
        );
        // A reflection of the current credential is rejected (F03-01/02).
        let error = service
            .discover(spec)
            .await
            .expect_err("reflection must fail");
        assert!(error.contains("credential screening"), "{error}");
        assert!(
            !error.contains("TEST-E2E-ROTATED-KEY-2"),
            "rejections must not echo the credential: {error}"
        );
        unsafe {
            std::env::remove_var("TEST_DISCOVER_E2E_KEY");
        }
        let _ = handle.join();
    }

    #[test]
    fn discovery_reflection_screening_rejects_credential_echo() {
        // F03-01/F03-02: data id, models name, and JSON-escaped reflections
        // are rejected before publication, without echoing the secret.
        let secret = "TEST-TEST-SECRET-abc123xyz".to_string();
        let raw = format!(r#"{{"data":[{{"id":"{secret}"}}]}}"#).into_bytes();
        let decoded: Value = serde_json::from_slice(&raw).expect("fixture JSON");
        let reason = credential_reflection(&raw, &decoded, std::slice::from_ref(&secret))
            .expect("direct echo must be rejected");
        assert!(reason.contains("credential"), "{reason}");

        let raw_models =
            format!(r#"{{"models":[{{"name":"prefix-{secret}-suffix"}}]}}"#).into_bytes();
        let decoded_models: Value = serde_json::from_slice(&raw_models).expect("fixture JSON");
        assert!(
            credential_reflection(&raw_models, &decoded_models, std::slice::from_ref(&secret))
                .is_some(),
            "models[].name reflection must be rejected"
        );

        // Normal ids pass, and rotation (different credential) passes.
        let benign = br#"{"data":[{"id":"gpt-5"},{"name":"o3"}]}"#;
        let benign_decoded: Value = serde_json::from_slice(benign).expect("fixture JSON");
        assert!(
            credential_reflection(benign, &benign_decoded, &[secret]).is_none(),
            "benign listing must pass"
        );
        assert!(
            credential_reflection(benign, &benign_decoded, &["rotated-key-999".to_string()])
                .is_none(),
            "rotated credential must use the same path"
        );
    }

    #[test]
    fn short_escaped_credentials_match_only_exact_json_values() {
        let credential = ["secret".to_string()];
        let fragment = br#"{"value":"prefix s\u0065cret suffix"}"#;
        let decoded: Value = serde_json::from_slice(fragment).expect("fixture JSON");
        assert!(credential_reflection(fragment, &decoded, &credential).is_none());

        let exact = br#"{"value":"\u0073ecret"}"#;
        let decoded: Value = serde_json::from_slice(exact).expect("fixture JSON");
        assert!(credential_reflection(exact, &decoded, &credential).is_some());
    }

    #[test]
    fn catalog_staleness_uses_subsecond_ttl_precision() {
        let now = chrono::DateTime::parse_from_rfc3339("2025-01-02T00:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let exact = (now - chrono::Duration::seconds(60)).to_rfc3339();
        assert!(
            !snapshot_stale_at(Some(&exact), 60, now),
            "the exact TTL boundary is not older than the configured interval"
        );

        let just_older =
            (now - chrono::Duration::seconds(60) - chrono::Duration::nanoseconds(1)).to_rfc3339();
        assert!(
            snapshot_stale_at(Some(&just_older), 60, now),
            "a refresh check just beyond the TTL must be stale, even within the same second"
        );

        let future = (now + chrono::Duration::seconds(1)).to_rfc3339();
        assert!(
            snapshot_stale_at(Some(&future), 60, now),
            "future timestamps remain stale"
        );
        assert!(
            !snapshot_stale_at(Some(&just_older), u64::MAX, now),
            "unrepresentably large TTLs must not overflow or become stale"
        );
    }

    #[test]
    fn staleness_recomputes_from_time_not_a_stored_flag() {
        // F09-01: staleness derives from fetched_at + now on every read.
        assert!(snapshot_stale(None, 3600), "missing fetch is stale");
        let old = (chrono::Utc::now() - chrono::Duration::seconds(7200)).to_rfc3339();
        assert!(
            snapshot_stale(Some(old.as_str()), 3600),
            "TTL-exceeded fetch is stale"
        );
        let fresh = chrono::Utc::now().to_rfc3339();
        assert!(
            !snapshot_stale(Some(fresh.as_str()), 3600),
            "fresh fetch is not stale"
        );
        assert!(
            snapshot_stale(Some("not-a-date"), 3600),
            "unparseable is stale"
        );
    }

    #[tokio::test]
    async fn external_snapshot_is_shared_and_published_on_refresh() {
        // View/read paths share the external catalog via Arc instead of
        // deep-cloning it; only a successful refresh publishes a new Arc.
        let service = CatalogService::new(Vec::new(), None).expect("service should build");
        {
            let mut snapshot = service
                .snapshot
                .write()
                .unwrap_or_else(|error| error.into_inner());
            snapshot.external = Arc::new(
                map_models_dev(r#"{"openai":{"models":{"shared":{"tool_call":true}}}}"#).unwrap(),
            );
        }
        let before = service.read_snapshot().external.clone();
        service.rebuild_models();
        assert!(
            Arc::ptr_eq(&before, &service.read_snapshot().external.clone()),
            "rebuild must share the external snapshot instead of replacing it"
        );
        let _ = service.view(false).await;
        assert!(
            Arc::ptr_eq(&before, &service.read_snapshot().external.clone()),
            "view must share the external snapshot instead of replacing it"
        );

        let dir = temp_catalog_dir("shared-external");
        let source = dir.join("api.json");
        write_models_dev(&source, "gpt-shared");
        let config = file_source_config(&dir.join("cache.json"), &source);
        let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");
        let before = service.read_snapshot().external.clone();
        service.refresh().await.expect("refresh should succeed");
        let published = service.read_snapshot().external.clone();
        assert!(
            !Arc::ptr_eq(&before, &published),
            "a successful refresh must publish a new external snapshot"
        );
        assert!(
            published
                .providers
                .get("openai")
                .is_some_and(|models| models.contains_key("gpt-shared")),
            "the published snapshot must hold the refreshed models"
        );
        // A failed refresh keeps the previous Arc instead of clearing it.
        std::fs::remove_file(&source).expect("source removal should succeed");
        let _ = service
            .refresh()
            .await
            .expect_err("refresh must fail without its source");
        assert!(
            Arc::ptr_eq(&published, &service.read_snapshot().external.clone()),
            "a failed refresh must keep the previous external snapshot"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cache_from_other_sources_is_ignored() {
        // F09-02: a cache fingerprint from different sources is never
        // trusted as verified data for the current pins.
        let config = CatalogConfig {
            cache: None,
            refresh_seconds: 86_400,
            source: vec![CatalogSourceSpec {
                kind: CatalogSourceKind::ModelsDev,
                url: Some("https://example.test/api.json".into()),
                file: None,
                sha256: None,
            }],
        };
        let expected = config_fingerprint(&config);
        let other = CatalogConfig::default();
        assert_ne!(
            config_fingerprint(&other),
            expected,
            "different sources must fingerprint differently"
        );
    }

    #[tokio::test]
    async fn view_matches_runtime_overlay_for_partial_explicit() {
        // F09-04: a partially explicit model shows the same merged
        // capabilities/pricing in the view as runtime resolution uses.
        use crate::provider::ProvidersFile;
        let file = ProvidersFile::parse(
            r#"
[[provider]]
id = "openai"
api = "chat_completions"
base_url = "https://example.test/v1"
chat_token_limit_field = "max_completion_tokens"
capabilities = { tool_use = true }

[[provider.models]]
id = "gpt-5"
label = "Explicit label"
"#,
        )
        .expect("registry must parse");
        let service = CatalogService::new(file.provider, None).expect("catalog service");
        // Inject an external entry for the same model with pricing the
        // explicit declaration leaves unset.
        {
            let mut snapshot = service
                .snapshot
                .write()
                .unwrap_or_else(|error| error.into_inner());
            let mut models = BTreeMap::new();
            models.insert(
                "gpt-5".to_string(),
                crate::provider::ModelSpec {
                    id: "gpt-5".into(),
                    label: Some("External label".into()),
                    capabilities: None,
                    reasoning_effort: Some(vec![ReasoningEffort::Low]),
                    input_cost_per_million_usd: Some(1.0),
                    cache_creation_input_cost_per_million_usd: Some(3.0),
                    cache_read_input_cost_per_million_usd: Some(0.0),
                    output_cost_per_million_usd: Some(2.0),
                    cost_tiers: Vec::new(),
                    prompt_cache_retention: None,
                    prompt_cache_explicit_mode: None,
                    context_tokens: Some(1000),
                    max_output_tokens: Some(500),
                    enabled: None,
                },
            );
            let mut providers = BTreeMap::new();
            providers.insert("openai".to_string(), models);
            snapshot.external = Arc::new(ExternalCatalog {
                fetched_at: Some(chrono::Utc::now().to_rfc3339()),
                fingerprint: None,
                providers,
                model_errors: BTreeMap::new(),
            });
        }
        service.rebuild_models();
        let runtime_pricing = service
            .model_pricing("openai", "gpt-5")
            .expect("runtime pricing");
        assert_eq!(runtime_pricing.input_cost_per_million_usd, Some(1.0));
        let view = service.view(false).await;
        let provider = view
            .providers
            .iter()
            .find(|p| p.id == "openai")
            .expect("provider view");
        let model = provider
            .models
            .iter()
            .find(|m| m.id == "gpt-5")
            .expect("model view");
        assert_eq!(
            model.input_cost_per_million_usd, runtime_pricing.input_cost_per_million_usd,
            "view pricing must equal runtime pricing"
        );
        assert_eq!(
            runtime_pricing.cache_read_input_cost_per_million_usd,
            Some(0.0)
        );
        assert_eq!(
            runtime_pricing.cache_creation_input_cost_per_million_usd,
            Some(3.0)
        );
        assert_eq!(
            model.cache_read_input_cost_per_million_usd,
            runtime_pricing.cache_read_input_cost_per_million_usd
        );
        assert_eq!(
            model.cache_creation_input_cost_per_million_usd,
            runtime_pricing.cache_creation_input_cost_per_million_usd
        );
        assert_eq!(model.label.as_deref(), Some("Explicit label"));
    }

    #[tokio::test]
    async fn legacy_advisory_cache_survives_an_unavailable_source() {
        let dir = temp_catalog_dir("legacy-advisory");
        let cache = dir.join("cache.json");
        let mut config = file_source_config(&cache, &dir.join("unavailable.json"));
        let warning =
            "model `cached`: its context tier schedule could not be used (a tier qcg cannot read)";
        let old_warning = format!("{warning}, so its flat rates apply");
        let old_cache = serde_json::json!({
            "fetched_at": (chrono::Utc::now() - chrono::Duration::seconds(5)).to_rfc3339(),
            "fingerprint": config_fingerprint(&config),
            "providers": {"openai": {"cached": {
                "id": "cached", "label": "Cached model",
                "input_cost_per_million_usd": 3.0,
                "output_cost_per_million_usd": 12.0,
                "cache_read_input_cost_per_million_usd": 0.0,
                "cache_creation_input_cost_per_million_usd": 4.0
            }}},
            "model_errors": {"openai": [old_warning]}
        });
        std::fs::write(&cache, serde_json::to_vec(&old_cache).unwrap()).unwrap();
        let file = ProvidersFile::parse(
            r#"
[[provider]]
id = "custom"
catalog_id = "openai"
api = "chat_completions"
base_url = "https://example.test/v1"
"#,
        )
        .unwrap();
        let service = CatalogService::new(file.provider, Some(config.clone())).unwrap();
        assert!(
            service.read_snapshot().sources.is_empty(),
            "cache must load without error"
        );
        assert!(service.is_stale());
        // A failed refresh must retain the old data and its original age.
        let view = service.view(true).await;
        assert!(view.stale);
        assert_eq!(view.sources.len(), 1);
        assert_eq!(
            view.sources[0].error.as_deref(),
            Some("catalog source unavailable or invalid")
        );
        let provider = view.providers.iter().find(|p| p.id == "custom").unwrap();
        assert!(provider.error.is_none());
        let model = provider.models.iter().find(|m| m.id == "cached").unwrap();
        assert_eq!(model.warning.as_deref(), Some(warning));
        assert_eq!(model.label.as_deref(), Some("Cached model"));
        let spec = service.model_spec("custom", "cached").unwrap();
        assert!(spec.cost_tiers.is_empty());
        let pricing = service.model_pricing("custom", "cached").unwrap();
        assert_eq!(pricing.input_cost_per_million_usd, Some(3.0));
        assert_eq!(pricing.output_cost_per_million_usd, Some(12.0));
        assert_eq!(pricing.cache_read_input_cost_per_million_usd, Some(0.0));
        assert_eq!(pricing.cache_creation_input_cost_per_million_usd, Some(4.0));
        assert_eq!(
            model.input_cost_per_million_usd,
            pricing.input_cost_per_million_usd
        );
        assert_eq!(
            model.output_cost_per_million_usd,
            pricing.output_cost_per_million_usd
        );
        let (loaded, error) = load_cached_external(&config);
        assert!(error.is_none());
        let current = serde_json::to_value(&loaded).unwrap();
        assert_eq!(
            current["model_errors"],
            serde_json::json!({"openai": {"cached": [warning]}})
        );
        assert_eq!(
            current["providers"],
            serde_json::json!({"openai": {"cached": spec}})
        );
        let reloaded: ExternalCatalog = serde_json::from_value(current).unwrap();
        assert_eq!(reloaded.model_errors, loaded.model_errors);
        // Migration never bypasses verification under different sources.
        config.source[0].sha256 = Some("0".repeat(64));
        let (ignored, error) = load_cached_external(&config);
        assert!(ignored.providers.is_empty());
        assert!(error.unwrap().contains("different sources"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn advisory_cache_shapes_preserve_messages_and_reject_corruption() {
        let first = "model `one`: first advisory";
        let second = "model `two`: second advisory";
        let third = "model `one`: another advisory";
        let obsolete = format!("{first}, so its flat rates apply");
        let similar = "model `one`: unchanged, so its flat rates apply here";
        for errors in [
            serde_json::json!({"p": [obsolete, second, third, similar], "empty": []}),
            serde_json::json!({"p": {"one": [obsolete, third, similar], "two": [second]}, "empty": {}}),
        ] {
            let loaded: ExternalCatalog = serde_json::from_value(serde_json::json!({
                "model_errors": errors
            }))
            .unwrap();
            assert_eq!(loaded.model_errors["p"]["one"], [first, third, similar]);
            assert_eq!(loaded.model_errors["p"]["two"], [second]);
            assert!(loaded.model_errors["empty"].is_empty());
        }
        for value in [
            serde_json::json!({}),
            serde_json::json!({"model_errors": {}}),
        ] {
            assert!(
                serde_json::from_value::<ExternalCatalog>(value)
                    .unwrap()
                    .model_errors
                    .is_empty()
            );
        }
        for errors in [
            serde_json::json!({"p": ["unattributed advisory"]}),
            serde_json::json!({"p": [3]}),
            serde_json::json!({"p": {"one": [3]}}),
            serde_json::Value::Null,
        ] {
            assert!(
                serde_json::from_value::<ExternalCatalog>(
                    serde_json::json!({"model_errors": errors})
                )
                .is_err()
            );
        }
    }

    #[tokio::test]
    async fn discovery_base_url_fallback_keeps_missing_and_nonunicode_distinct() {
        if env_process::isolated() {
            return;
        }
        const NAME: &str = "QCG_TEST_CATALOG_BASE_URL_FALLBACK";
        let file = ProvidersFile::parse(
            r#"
[[provider]]
id = "p"
api = "chat_completions"
base_url = "https://example.test/v1"
"#,
        )
        .unwrap();
        let service = CatalogService::empty();
        let mut spec = file.provider[0].clone();
        spec.base_url_env = Some(NAME.into());
        unsafe {
            std::env::remove_var(NAME);
        }
        // Stop at URL validation, before any network request.
        spec.base_url = Some("not a URL".into());
        assert!(
            service
                .discover_openai(&spec)
                .await
                .unwrap_err()
                .contains("base URL is invalid")
        );
        spec.base_url = None;
        assert!(
            service
                .discover_openai(&spec)
                .await
                .unwrap_err()
                .contains("has no base URL")
        );
        unsafe {
            std::env::set_var(NAME, "not a URL");
        }
        assert!(
            service
                .discover_openai(&spec)
                .await
                .unwrap_err()
                .contains("base URL is invalid")
        );
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            unsafe {
                std::env::set_var(NAME, std::ffi::OsString::from_vec(vec![0xff]));
            }
            // Non-Unicode must not silently fall back to the registry URL.
            spec.base_url = Some("not a URL".into());
            assert!(
                service
                    .discover_openai(&spec)
                    .await
                    .unwrap_err()
                    .contains("not valid UTF-8")
            );
        }
        unsafe {
            std::env::remove_var(NAME);
        }
    }

    #[test]
    fn every_optional_model_field_obeys_the_same_overlay_precedence() {
        let base: ModelSpec = serde_json::from_value(serde_json::json!({
            "id": "base", "label": "External", "capabilities": {"tool_use": true},
            "reasoning_effort": ["high"],
            "input_cost_per_million_usd": 1.0, "output_cost_per_million_usd": 2.0,
            "cache_read_input_cost_per_million_usd": 0.1,
            "cache_creation_input_cost_per_million_usd": 3.0,
            "prompt_cache_retention": "retention_24h", "prompt_cache_explicit_mode": true,
            "context_tokens": 1000, "max_output_tokens": 100, "enabled": true
        }))
        .unwrap();
        let replacements = serde_json::json!({
            "label": "Explicit", "capabilities": {"tool_use": false},
            "reasoning_effort": [],
            "input_cost_per_million_usd": 0.0, "output_cost_per_million_usd": 0.0,
            "cache_read_input_cost_per_million_usd": 0.0,
            "cache_creation_input_cost_per_million_usd": 0.0,
            "prompt_cache_retention": "ttl_12h", "prompt_cache_explicit_mode": false,
            "context_tokens": 2000, "max_output_tokens": 200, "enabled": false
        });
        let inherited = serde_json::to_value(merge_model(
            &base,
            &ModelSpec {
                id: "explicit".into(),
                ..Default::default()
            },
        ))
        .unwrap();
        let mut expected = serde_json::to_value(&base).unwrap();
        expected["id"] = "explicit".into();
        assert_eq!(inherited, expected);
        for (field, value) in replacements.as_object().unwrap() {
            let mut over = serde_json::json!({"id": "explicit"});
            over[field] = value.clone();
            let over: ModelSpec = serde_json::from_value(over).unwrap();
            let declared = serde_json::to_value(&over).unwrap();
            let mut expected = expected.clone();
            // Capabilities have their own defaults; compare the full parsed field.
            expected[field] = declared[field].clone();
            assert_eq!(
                serde_json::to_value(merge_model(&base, &over)).unwrap(),
                expected,
                "{field}"
            );
        }
    }

    fn file_source_config(cache: &std::path::Path, source: &std::path::Path) -> CatalogConfig {
        CatalogConfig {
            cache: Some(cache.to_string_lossy().into_owned()),
            refresh_seconds: 1,
            source: vec![CatalogSourceSpec {
                kind: CatalogSourceKind::ModelsDev,
                url: None,
                file: Some(source.to_string_lossy().into_owned()),
                sha256: None,
            }],
        }
    }

    fn write_models_dev(path: &std::path::Path, model: &str) {
        std::fs::write(
            path,
            format!(r#"{{"openai": {{"models": {{"{model}": {{"tool_call": true}}}}}}}}"#),
        )
        .expect("fixture should write");
    }

    #[tokio::test]
    async fn cache_cannot_replace_its_local_file_source() {
        let dir = temp_catalog_dir("cache-source-collision");
        let source = dir.join("api.json");
        write_models_dev(&source, "gpt-source");
        let original = std::fs::read(&source).expect("source should read");
        let config = file_source_config(&source, &source);
        let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");

        let error = service
            .refresh()
            .await
            .expect_err("cache must not replace its source");
        assert!(error.contains("must not replace"), "{error}");
        assert_eq!(
            std::fs::read(&source).expect("source should remain"),
            original
        );
        assert!(
            service.is_stale(),
            "a rejected cache write must not publish fresh data"
        );
        assert!(
            service
                .view(false)
                .await
                .sources
                .iter()
                .any(|status| status.kind == "cache" && status.error.is_some())
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cache_cannot_replace_file_source_through_symlinked_parent() {
        use std::os::unix::fs::symlink;

        let dir = temp_catalog_dir("cache-source-alias");
        let real = dir.join("real");
        std::fs::create_dir(&real).expect("source directory should create");
        let source = real.join("api.json");
        write_models_dev(&source, "gpt-source");
        let original = std::fs::read(&source).expect("source should read");
        let alias = dir.join("alias");
        symlink(&real, &alias).expect("directory symlink should create");
        let config = file_source_config(&alias.join("api.json"), &source);
        let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");

        let error = service
            .refresh()
            .await
            .expect_err("aliased cache must not replace its source");
        assert!(error.contains("must not replace"), "{error}");
        assert_eq!(
            std::fs::read(&source).expect("source should remain"),
            original
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    async fn read_request_headers(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
        let mut headers = Vec::new();
        let mut chunk = [0_u8; 512];
        while !headers.windows(4).any(|window| window == b"\r\n\r\n") {
            let read = stream.read(&mut chunk).await.expect("request should read");
            assert_ne!(read, 0, "request closed before its headers completed");
            headers.extend_from_slice(&chunk[..read]);
        }
        headers
    }

    #[tokio::test]
    async fn oversized_local_catalog_and_cache_fail_with_visible_errors() {
        let dir = temp_catalog_dir("bounded");
        let path = dir.join("catalog.json");
        let file = std::fs::File::create(&path).expect("catalog file");
        file.set_len(MODELS_DEV_BODY_LIMIT_BYTES as u64 + 1)
            .expect("oversized sparse file");
        let config = CatalogConfig {
            cache: Some(path.to_string_lossy().into_owned()),
            source: vec![CatalogSourceSpec {
                kind: CatalogSourceKind::ModelsDev,
                url: None,
                file: Some(path.to_string_lossy().into_owned()),
                sha256: None,
            }],
            ..Default::default()
        };
        let service = CatalogService::new(vec![], Some(config.clone())).expect("catalog service");
        assert_eq!(
            service.refresh().await.unwrap_err(),
            "catalog source unavailable or invalid"
        );
        let (cached, error) = load_cached_external(&config);
        assert!(cached.providers.is_empty());
        assert!(
            error
                .expect("cache error must be visible")
                .contains("exceeds")
        );
        std::fs::remove_dir_all(dir).expect("cleanup");
    }

    fn temp_catalog_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "catalog-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or_default()
        ));
        std::fs::create_dir_all(&dir).expect("dir should create");
        dir
    }

    #[tokio::test]
    async fn staleness_returns_after_ttl_and_view_agrees() {
        // F09-01: a successful refresh clears staleness, the TTL expiry
        // brings it back, and the view reports the same value so the
        // resident loop refreshes again.
        let dir = temp_catalog_dir("stale");
        let source = dir.join("api.json");
        write_models_dev(&source, "gpt-stale");
        let config = file_source_config(&dir.join("cache.json"), &source);
        let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");
        assert!(service.is_stale(), "missing fetch starts stale");
        service.refresh().await.expect("refresh should succeed");
        assert!(!service.is_stale(), "fresh fetch is not stale");
        let view = service.view(false).await;
        assert!(!view.stale, "the view must agree while fresh");
        // Age the snapshot past its one-second TTL; the comparison is in
        // whole seconds, so two seconds exercises expiry without sleeping.
        {
            let mut snapshot = service
                .snapshot
                .write()
                .unwrap_or_else(|error| error.into_inner());
            Arc::make_mut(&mut snapshot.external).fetched_at =
                Some((chrono::Utc::now() - chrono::Duration::seconds(2)).to_rfc3339());
        }
        assert!(service.is_stale(), "TTL expiry must restore staleness");
        assert!(
            service.view(false).await.stale,
            "the view must agree once stale"
        );
        service.refresh().await.expect("re-refresh should succeed");
        assert!(!service.is_stale(), "re-refresh clears staleness again");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn local_catalog_paths_and_errors_are_redacted_from_statuses() {
        let dir = temp_catalog_dir("local-status-redaction");
        let source_path = dir.join("private-source-sentinel.json");
        let cache_path = dir.join("private-cache-sentinel.json");
        std::fs::write(&cache_path, b"invalid-cache-secret").expect("cache fixture writes");
        let config = CatalogConfig {
            cache: Some(cache_path.to_string_lossy().into_owned()),
            refresh_seconds: 3600,
            source: vec![CatalogSourceSpec {
                kind: CatalogSourceKind::ModelsDev,
                url: None,
                file: Some(source_path.to_string_lossy().into_owned()),
                sha256: None,
            }],
        };
        let debug = format!("{config:?}");
        assert!(
            !debug.contains("private-source-sentinel") && !debug.contains("private-cache-sentinel"),
            "catalog config Debug leaked a filesystem path: {debug}"
        );
        let service = CatalogService::new(Vec::new(), Some(config)).expect("catalog service");

        let cache_view = service.view(false).await;
        assert_eq!(cache_view.sources[0].kind, "cache");
        assert_eq!(cache_view.sources[0].location, "<catalog cache>");
        assert_eq!(
            cache_view.sources[0].error.as_deref(),
            Some("catalog cache unavailable or invalid")
        );
        let cache_output = serde_json::to_string(&cache_view).expect("cache view serializes");
        assert!(
            !cache_output.contains("private-cache-sentinel")
                && !cache_output.contains("invalid-cache-secret"),
            "cache status leaked its path or contents: {cache_output}"
        );

        let source_view = service.view(true).await;
        assert_eq!(source_view.sources[0].kind, "models_dev");
        assert_eq!(source_view.sources[0].location, "<local file>");
        assert_eq!(
            source_view.sources[0].error.as_deref(),
            Some("catalog source unavailable or invalid")
        );
        let source_output = serde_json::to_string(&source_view).expect("source view serializes");
        assert!(
            !source_output.contains("private-source-sentinel")
                && !source_output.contains("could not be read"),
            "source status leaked its path or dynamic failure details: {source_output}"
        );
        std::fs::remove_dir_all(dir).expect("test directory cleans");
    }

    #[test]
    fn catalog_url_redaction_removes_userinfo_path_query_and_fragment() {
        let value = "https://user:password@catalog.example:8443/private/sentinel.json?api_key=query-secret#fragment";
        assert_eq!(
            redact_catalog_url(value),
            "https://catalog.example:8443/<path-redacted>"
        );
        let source = CatalogSourceSpec {
            kind: CatalogSourceKind::ModelsDev,
            url: Some(value.into()),
            file: None,
            sha256: None,
        };
        let debug = format!("{source:?}");
        assert!(debug.contains("catalog.example:8443/<path-redacted>"));
        assert!(
            ![
                "user",
                "password",
                "private",
                "sentinel",
                "json",
                "api_key",
                "query-secret",
                "fragment"
            ]
            .iter()
            .any(|secret| debug.contains(secret)),
            "source Debug output leaked URL credentials: {debug}"
        );
    }

    #[test]
    fn catalog_url_validation_errors_hide_path_and_query_credentials() {
        let config = CatalogConfig {
            source: vec![CatalogSourceSpec {
                kind: CatalogSourceKind::ModelsDev,
                url: Some(
                    "http://catalog.example/private/sentinel.json?api_key=query-secret".into(),
                ),
                file: None,
                sha256: None,
            }],
            ..CatalogConfig::default()
        };
        let error = config.validate().expect_err("non-loopback HTTP is refused");
        assert!(
            error.contains("catalog.example/<path-redacted>"),
            "validation should retain the safe origin: {error}"
        );
        assert!(
            !["private", "sentinel", "json", "api_key", "query-secret"]
                .iter()
                .any(|secret| error.contains(secret)),
            "validation leaked URL path or query data: {error}"
        );
    }

    #[tokio::test]
    async fn catalog_url_paths_and_credentials_are_hidden_from_source_status() {
        let dir = temp_catalog_dir("source-url-redaction");
        let listener = AsyncTcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let address = listener.local_addr().expect("listener address");
        let (request_seen_tx, mut request_seen_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("request should connect");
            let request = read_request_headers(&mut stream).await;
            request_seen_tx
                .send(request)
                .expect("test observes the request");
            stream
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await
                .expect("error response writes");
        });
        let config = CatalogConfig {
            cache: Some(dir.join("catalog.json").to_string_lossy().into_owned()),
            refresh_seconds: 3600,
            source: vec![CatalogSourceSpec {
                kind: CatalogSourceKind::ModelsDev,
                url: Some(format!(
                    "http://{address}/path-secret-sentinel/models.json?api_key=query-sentinel&version=1"
                )),
                file: None,
                sha256: None,
            }],
        };
        let service = CatalogService::new(Vec::new(), Some(config)).expect("catalog service");
        assert!(
            service.refresh().await.is_err(),
            "HTTP failure should remain visible"
        );
        let request = match request_seen_rx.try_recv() {
            Ok(request) => request,
            Err(error) => {
                server.abort();
                panic!("local source did not observe request before refresh returned: {error:?}");
            }
        };
        assert!(
            request.starts_with(
                b"GET /path-secret-sentinel/models.json?api_key=query-sentinel&version=1 HTTP/1.1\r\n"
            ),
            "the configured request URL must remain unchanged"
        );
        server.await.expect("local source does not panic");
        let view = service.view(false).await;
        let output = serde_json::to_string(&view).expect("catalog view serializes");
        assert!(output.contains(&address.to_string()));
        assert!(output.contains("<path-redacted>"));
        assert!(
            ![
                "path-secret-sentinel",
                "models.json",
                "query-sentinel",
                "api_key"
            ]
            .iter()
            .any(|secret| output.contains(secret)),
            "source status or error leaked URL path/query data: {output}"
        );
        std::fs::remove_dir_all(&dir).expect("test directory cleans");
    }

    #[tokio::test]
    async fn catalog_transport_errors_hide_url_paths_and_credentials() {
        let dir = temp_catalog_dir("source-url-transport-error");
        let listener = AsyncTcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let address = listener.local_addr().expect("listener address");
        let (request_seen_tx, mut request_seen_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("request should connect");
            let request = read_request_headers(&mut stream).await;
            request_seen_tx
                .send(request)
                .expect("test observes the request");
            drop(stream);
        });
        let config = CatalogConfig {
            cache: Some(dir.join("catalog.json").to_string_lossy().into_owned()),
            refresh_seconds: 3600,
            source: vec![CatalogSourceSpec {
                kind: CatalogSourceKind::ModelsDev,
                url: Some(format!(
                    "http://{address}/path-transport-secret/models.json?token=transport-secret"
                )),
                file: None,
                sha256: None,
            }],
        };
        let service = CatalogService::new(Vec::new(), Some(config)).expect("catalog service");
        let error = service
            .refresh()
            .await
            .expect_err("server close should fail the response");
        let request = match request_seen_rx.try_recv() {
            Ok(request) => request,
            Err(error) => {
                server.abort();
                panic!("local source did not observe request before refresh returned: {error:?}");
            }
        };
        assert!(
            request.starts_with(
                b"GET /path-transport-secret/models.json?token=transport-secret HTTP/1.1\r\n"
            ),
            "the configured request URL must remain unchanged"
        );
        server.await.expect("local source does not panic");
        let view = service.view(false).await;
        let output = serde_json::to_string(&view).expect("catalog view serializes");
        assert!(
            !["path-transport-secret", "transport-secret", "models.json"]
                .iter()
                .any(|secret| error.contains(secret) || output.contains(secret)),
            "transport diagnostic leaked URL path/query data: {error}; {output}"
        );
        assert!(output.contains("<path-redacted>"));
        assert!(output.contains(&address.to_string()));
        std::fs::remove_dir_all(&dir).expect("test directory cleans");
    }

    #[tokio::test]
    async fn refresh_guard_covers_remote_fetch() {
        let dir = temp_catalog_dir("refresh-lock");
        let listener = AsyncTcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let address = listener.local_addr().expect("listener address");
        let (request_seen_tx, request_seen_rx) = oneshot::channel();
        let (release_response_tx, release_response_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("request should connect");
            read_request_headers(&mut stream).await;
            request_seen_tx
                .send(())
                .expect("test observes in-flight request");
            release_response_rx.await.expect("test releases response");
            let body = r#"{"openai":{"models":{"held":{"tool_call":true}}}}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("response writes");
        });
        let config = CatalogConfig {
            cache: Some(dir.join("catalog.json").to_string_lossy().into_owned()),
            refresh_seconds: 3600,
            source: vec![CatalogSourceSpec {
                kind: CatalogSourceKind::ModelsDev,
                url: Some(format!("http://{address}/models.json")),
                file: None,
                sha256: None,
            }],
        };
        let service = Arc::new(
            CatalogService::new(Vec::new(), Some(config)).expect("catalog service should build"),
        );
        let refresh_service = Arc::clone(&service);
        let mut refresh = tokio::spawn(async move { refresh_service.refresh().await });
        tokio::select! {
            biased;
            _ = &mut refresh => panic!("refresh completes before its local request is observed"),
            request = tokio::time::timeout(Duration::from_secs(5), request_seen_rx) => {
                request
                    .expect("refresh request reaches the local source within five seconds")
                    .expect("request sender stays available until the local source sees it");
            }
        }
        let guard_held_during_fetch = service.refresh_lock.try_lock().is_err();
        release_response_tx
            .send(())
            .expect("refresh response releases");
        refresh
            .await
            .expect("refresh does not panic")
            .expect("refresh succeeds");
        server.await.expect("local source does not panic");
        assert!(
            guard_held_during_fetch,
            "refresh serialization must cover remote fetch, not just publication"
        );
        assert!(
            service
                .read_snapshot()
                .external
                .providers
                .get("openai")
                .is_some_and(|models| models.contains_key("held"))
        );
        std::fs::remove_dir_all(&dir).expect("test directory cleans");
    }

    #[tokio::test]
    async fn concurrent_refreshes_converge_on_a_complete_snapshot() {
        // F09-03: concurrent callers serialize across publication, publish
        // complete snapshots, and both report success.
        let dir = temp_catalog_dir("concurrent");
        let source = dir.join("api.json");
        write_models_dev(&source, "gpt-race");
        let config = file_source_config(&dir.join("cache.json"), &source);
        let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");
        let (first, second) = tokio::join!(service.refresh(), service.refresh());
        first.expect("first refresh should succeed");
        second.expect("concurrent refresh should succeed");
        let snapshot = service
            .snapshot
            .read()
            .unwrap_or_else(|error| error.into_inner());
        assert!(
            snapshot
                .external
                .providers
                .get("openai")
                .is_some_and(|models| models.contains_key("gpt-race")),
            "the snapshot must be complete after concurrent refresh"
        );
        assert!(snapshot.external.fetched_at.is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn cache_save_failures_are_reported_not_silent() {
        // F09-03: when the cache cannot persist, refresh fails loudly,
        // records the cache error, and keeps the previous snapshot instead
        // of advertising fresh data it did not store.
        let dir = temp_catalog_dir("save-fail");
        let source = dir.join("api.json");
        write_models_dev(&source, "gpt-lost");
        let blocker = dir.join("blocker");
        std::fs::write(&blocker, b"not a directory").expect("blocker should write");
        let config = file_source_config(&blocker.join("cache.json"), &source);
        let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");
        let error = service
            .refresh()
            .await
            .expect_err("an unwritable cache must fail refresh");
        assert!(error.contains("cache"), "{error}");
        assert!(
            service.is_stale(),
            "the snapshot must stay stale when persistence failed"
        );
        assert!(
            service
                .snapshot
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .sources
                .iter()
                .any(|status| status.kind == "cache" && status.error.is_some()),
            "the cache failure must stay visible per source"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cache_publish_writes_file_and_leaves_no_temp() {
        // F09-03: a successful publish writes the cache file atomically and
        // leaves no owned temp behind.
        let dir = temp_catalog_dir("publish-ok");
        let cache = dir.join("cache.json");
        let config = CatalogConfig {
            cache: Some(cache.to_string_lossy().into_owned()),
            refresh_seconds: 60,
            source: Vec::new(),
        };
        let catalog = ExternalCatalog {
            fetched_at: Some(chrono::Utc::now().to_rfc3339()),
            ..ExternalCatalog::default()
        };
        write_cache(&config, &catalog, sync_temp_file, sync_parent_dir)
            .expect("publish should succeed");
        assert!(cache.is_file(), "the cache file must exist after publish");
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .expect("parent must list")
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".llm-catalog-")
                    && entry.path().extension().is_some_and(|ext| ext == "tmp")
            })
            .collect();
        assert!(leftovers.is_empty(), "no temp must remain: {leftovers:?}");
        let (loaded, error) = load_cached_external(&config);
        assert!(error.is_none(), "published cache must reload");
        assert_eq!(
            loaded.fetched_at, catalog.fetched_at,
            "published data must round-trip"
        );
        assert_eq!(
            loaded.fingerprint.as_deref(),
            Some(config_fingerprint(&config).as_str()),
            "publish must stamp the current fingerprint"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_publish_removes_owned_temp() {
        // F09-03: when the atomic rename fails after the temp is written,
        // the owned temp is removed so no `.llm-catalog-*.tmp` leaks.
        let dir = temp_catalog_dir("publish-fail-cleanup");
        // The cache target is a directory, so the temp writes fine and the
        // rename of a file onto a directory fails deterministically.
        let target = dir.join("target");
        std::fs::create_dir_all(&target).expect("cache target directory");
        let config = CatalogConfig {
            cache: Some(target.to_string_lossy().into_owned()),
            refresh_seconds: 60,
            source: Vec::new(),
        };
        let catalog = ExternalCatalog {
            fetched_at: Some(chrono::Utc::now().to_rfc3339()),
            ..ExternalCatalog::default()
        };
        let error = write_cache(&config, &catalog, sync_temp_file, sync_parent_dir)
            .expect_err("rename must fail");
        assert!(error.contains("cache"), "{error}");
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .expect("parent must list")
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".llm-catalog-")
                    && entry.path().extension().is_some_and(|ext| ext == "tmp")
            })
            .collect();
        assert!(
            leftovers.is_empty(),
            "the owned temp must be removed after publish failure: {leftovers:?}"
        );
        assert!(target.is_dir(), "the cache target directory must remain");
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn leftover_temps(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
        std::fs::read_dir(dir)
            .expect("parent must list")
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with(".llm-catalog-"))
                    && path.extension().is_some_and(|ext| ext == "tmp")
            })
            .collect()
    }

    #[test]
    fn file_sync_failure_stops_before_rename_with_static_write_error() {
        // File `sync_all` failure must stop before the rename: the previous
        // cache stays in place, the error is a static write error without
        // OS details, and the owned temp is removed.
        fn fail_file_sync(_: &std::fs::File) -> std::io::Result<()> {
            Err(std::io::Error::other("injected file sync failure"))
        }
        let dir = temp_catalog_dir("file-sync-fail");
        let cache = dir.join("cache.json");
        let config = CatalogConfig {
            cache: Some(cache.to_string_lossy().into_owned()),
            refresh_seconds: 60,
            source: Vec::new(),
        };
        let mut old_providers = BTreeMap::new();
        old_providers.insert(
            "old-model".to_string(),
            ModelSpec {
                id: "old-model".to_string(),
                ..ModelSpec::default()
            },
        );
        let old = ExternalCatalog {
            fetched_at: Some("2026-01-01T00:00:00Z".to_string()),
            fingerprint: None,
            providers: BTreeMap::from([("openai".to_string(), old_providers)]),
            ..ExternalCatalog::default()
        };
        write_cache(&config, &old, sync_temp_file, sync_parent_dir)
            .expect("old cache must publish");
        let before = std::fs::read(&cache).expect("old cache must read");
        let mut new_providers = BTreeMap::new();
        new_providers.insert(
            "new-model".to_string(),
            ModelSpec {
                id: "new-model".to_string(),
                ..ModelSpec::default()
            },
        );
        let new = ExternalCatalog {
            fetched_at: Some("2026-02-01T00:00:00Z".to_string()),
            fingerprint: None,
            providers: BTreeMap::from([("openai".to_string(), new_providers)]),
            ..ExternalCatalog::default()
        };
        let error = write_cache(&config, &new, fail_file_sync, sync_parent_dir)
            .expect_err("file sync failure must fail");
        assert_eq!(error, "catalog cache could not be written");
        assert!(
            !error.contains("injected"),
            "dynamic sync details must not leak: {error}"
        );
        assert_eq!(
            std::fs::read(&cache).expect("cache must remain"),
            before,
            "the previous cache must stay in place when file sync fails"
        );
        let (loaded, load_error) = load_cached_external(&config);
        assert!(load_error.is_none(), "old cache must still reload");
        assert!(
            loaded.providers["openai"].contains_key("old-model"),
            "old data must be preserved"
        );
        assert!(
            !loaded.providers["openai"].contains_key("new-model"),
            "new data must not be published"
        );
        assert!(
            leftover_temps(&dir).is_empty(),
            "the owned temp must be removed after file sync failure"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn dir_sync_failure_reports_durability_error_and_retains_snapshot() {
        // After the atomic rename the complete new cache is on disk, so a
        // parent-directory open/sync failure must not roll it back and must
        // not claim the previous file remained. The error is a static
        // durability error and `refresh` keeps its previous in-memory
        // snapshot instead of advertising data it could not make durable.
        fn fail_parent_sync(_: &std::path::Path) -> std::io::Result<()> {
            Err(std::io::Error::other("injected parent sync failure"))
        }
        let dir = temp_catalog_dir("dir-sync-fail");
        let source = dir.join("api.json");
        write_models_dev(&source, "gpt-old");
        let cache = dir.join("cache.json");
        let config = file_source_config(&cache, &source);
        let service = CatalogService::new(Vec::new(), Some(config)).expect("service should build");
        service
            .refresh()
            .await
            .expect("initial refresh should succeed");
        assert!(
            service
                .read_snapshot()
                .external
                .providers
                .get("openai")
                .is_some_and(|models| models.contains_key("gpt-old")),
            "old snapshot must publish"
        );
        write_models_dev(&source, "gpt-new");
        let error = service
            .refresh_with_sync(sync_temp_file, fail_parent_sync)
            .await
            .expect_err("parent sync failure must fail refresh");
        assert_eq!(error, "catalog cache could not be made durable");
        assert!(
            !error.contains("injected"),
            "dynamic sync details must not leak: {error}"
        );
        {
            let snapshot = service.read_snapshot();
            assert!(
                snapshot
                    .external
                    .providers
                    .get("openai")
                    .is_some_and(|models| models.contains_key("gpt-old")),
                "refresh must retain its previous snapshot on durability failure"
            );
            assert!(
                !snapshot
                    .external
                    .providers
                    .get("openai")
                    .is_some_and(|models| models.contains_key("gpt-new")),
                "un-durable data must not publish in memory"
            );
            assert!(
                snapshot
                    .sources
                    .iter()
                    .any(|status| status.kind == "cache" && status.error.is_some()),
                "the durability failure must stay visible per source"
            );
        }
        // The rename already published the complete new cache; it is kept on
        // disk (not rolled back) even though the in-memory snapshot stayed old.
        let bytes = std::fs::read(&cache).expect("new cache must remain on disk");
        let stored: ExternalCatalog =
            serde_json::from_slice(&bytes).expect("new cache must be complete JSON");
        assert!(
            stored.providers["openai"].contains_key("gpt-new"),
            "the complete new cache must remain after parent sync failure"
        );
        assert!(
            leftover_temps(&dir).is_empty(),
            "no temp must remain after parent sync failure"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn catalog_source_rejects_loopback_prefix_impersonation() {
    for url in [
        "http://localhost.evil.com/models",
        "http://127.0.0.1.evil.com/models",
    ] {
        let config = CatalogConfig {
            source: vec![CatalogSourceSpec {
                kind: CatalogSourceKind::ModelsDev,
                url: Some(url.into()),
                file: None,
                sha256: None,
            }],
            ..CatalogConfig::default()
        };
        assert!(config.validate().is_err(), "accepted {url}");
    }
    for url in [
        "https://catalog.example.test/models",
        "http://localhost:8080/models",
        "http://127.0.0.1/models",
    ] {
        let config = CatalogConfig {
            source: vec![CatalogSourceSpec {
                kind: CatalogSourceKind::ModelsDev,
                url: Some(url.into()),
                file: None,
                sha256: None,
            }],
            ..CatalogConfig::default()
        };
        config
            .validate()
            .unwrap_or_else(|error| panic!("rejected {url}: {error}"));
    }
}

#[cfg(test)]
mod env_process {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/test-support/environment.rs"
    ));
}
