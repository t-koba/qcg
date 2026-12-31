use async_trait::async_trait;
use futures_util::StreamExt;
use reqwest::Client;
use serde_json::{Value, json};
use sse_stream::SseStream;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;
#[cfg(test)]
use tokio::sync::mpsc;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::{Duration, sleep};
use url::Url;

use crate::config::{
    BodyReadError, credential_placeholder, interpolate_env, json_contains_credential,
    read_body_bounded, read_credential_file, validate_base_url, validate_query_parameters,
};
use crate::parse::{
    llm_http_error, llm_response_error, parse_chat_completions_response, parse_responses_response,
};
use crate::payload::{anthropic_payload, chat_completions_payload, responses_payload};
use crate::provider::{
    ApiFlavor, ChatTokenLimitField, DEFAULT_RETRY_BACKOFF_EXPONENT_CAP,
    DEFAULT_RETRY_RATE_LIMIT_FLOOR_MS, LlmProvider, ModelPricing, PromptCacheField,
    PromptCacheRetention, ProviderSpec,
};
use crate::stream::HttpStreamAccumulator;
use crate::types::{
    CacheWritePolicy, Capabilities, ChatRequest, ChatResponse, ChatStreamEvent, LlmError,
    LlmErrorKind, PromptCache,
};
use crate::validate::{
    validate_multimodal_capabilities, validate_profile_request,
    validate_structured_output_capabilities,
};

const DEFAULT_RESPONSE_BODY_LIMIT_BYTES: usize = 16 * 1024 * 1024;

/// Bounded inspection budget for non-success error bodies. The structured
/// `error.code` is recognized only within this prefix and within the
/// configured `response_body_limit_bytes`; larger bodies yield no code.
const ERROR_CODE_INSPECT_LIMIT_BYTES: usize = 8 * 1024;

/// Returns the sanitized provider `error.code` from a parsed error body, or
/// `None` when the supported `{"error":{"code":"..."}}` shape is absent or
/// the code is malformed. Never retains the raw body.
pub(crate) fn extract_provider_error_code(value: &serde_json::Value) -> Option<String> {
    let raw = value.get("error")?.get("code")?.as_str()?;
    crate::retry::sanitize_provider_error_code(raw)
}

/// Parses raw representable `Retry-After` seconds without applying delay policy.
/// Supports delta-seconds and the existing RFC 2822 / IMF-fixdate date forms.
/// Missing, invalid, past, unrepresentable, or non-UTF-8 headers yield `None`.
pub(crate) fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let raw = headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim();
    if raw.is_empty() {
        return None;
    }
    if raw.bytes().all(|b| b.is_ascii_digit()) {
        return raw.parse().ok();
    }
    // Past dates yield no observation; delay policy belongs to RetryPolicy.
    let timestamp = chrono::DateTime::parse_from_rfc2822(raw)
        .map(|dt| dt.timestamp())
        .or_else(|_| {
            chrono::NaiveDateTime::parse_from_str(raw, "%a, %d %b %Y %H:%M:%S GMT")
                .map(|naive| naive.and_utc().timestamp())
        })
        .ok()?;
    let now = chrono::Utc::now().timestamp();
    let delta = timestamp.checked_sub(now)?;
    if delta <= 0 {
        return None;
    }
    u64::try_from(delta).ok()
}

/// Bounded read of a non-success response body for `error.code` inspection.
/// Returns `None` when the body exceeds `limit`, fails to stream, or is not
/// UTF-8, so the caller preserves current behavior without a code.
async fn read_error_body_bounded(response: reqwest::Response, limit: usize) -> Option<String> {
    String::from_utf8(read_body_bounded(response, limit).await.ok()?).ok()
}

#[derive(Debug, thiserror::Error)]
enum SseBodyError {
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error("response body limit exceeded")]
    LimitExceeded,
}

pub struct HttpProvider {
    spec: ProviderSpec,
    base_url: Option<Url>,
    query: BTreeMap<String, String>,
    chat_token_limit_field: ChatTokenLimitField,
    response_body_limit_bytes: usize,
    config_errors: Vec<String>,
    client: Option<Client>,
    concurrency: Option<Arc<Semaphore>>,
    rate_window: Arc<Mutex<VecDeque<Instant>>>,
    circuit: Arc<Mutex<CircuitState>>,
    circuit_breaker_failures: usize,
    circuit_breaker_cooldown: Duration,
    timeout_seconds: u64,
}

#[derive(Default)]
struct CircuitState {
    consecutive_failures: usize,
    open_until: Option<Instant>,
}

impl HttpProvider {
    pub(crate) fn from_spec(spec: ProviderSpec, limits: &policy::OperationalLimits) -> Self {
        let timeout_seconds =
            policy::effective_provider_timeout_seconds(spec.timeout_seconds, limits);
        let mut config_errors = Vec::new();
        let has_credential = spec.api_key_env.is_some() || spec.api_key_file_env.is_some();
        let credential_source_env = spec
            .api_key_env
            .as_deref()
            .or(spec.api_key_file_env.as_deref());
        let raw_base_url = match spec.base_url_env.as_deref() {
            Some(name) => match std::env::var(name) {
                Ok(value) => Some(value),
                Err(std::env::VarError::NotPresent) => spec.base_url.clone(),
                Err(std::env::VarError::NotUnicode(_)) => {
                    config_errors.push(format!("environment variable `{name}` is not valid UTF-8"));
                    None
                }
            },
            None => spec.base_url.clone(),
        };
        let base_url = raw_base_url.ok_or_else(|| {
            let source = spec.base_url_env.as_deref().unwrap_or("base_url");
            format!("set `{source}` before running the generator")
        }).and_then(|raw| {
            if let Some(name) = credential_placeholder(&raw, credential_source_env) {
                return Err(format!(
                    "provider `{}` base_url must not interpolate credential environment variable `{name}`",
                    spec.id
                ));
            }
            interpolate_env(&raw)
                .and_then(|resolved| validate_base_url(&resolved, has_credential))
                .map_err(|error| format!("provider `{}` has an invalid base_url: {error}", spec.id))
        }).map_err(|error| config_errors.push(error)).ok();
        let mut query = BTreeMap::new();
        let query_is_safe = match validate_query_parameters(&spec.query, credential_source_env) {
            Ok(()) => true,
            Err(error) => {
                config_errors.push(format!(
                    "provider `{}` has an invalid query: {error}",
                    spec.id
                ));
                false
            }
        };
        for (key, value) in &spec.query {
            if !query_is_safe {
                continue;
            }
            match interpolate_env(value) {
                Ok(resolved) => {
                    query.insert(key.clone(), resolved);
                }
                Err(error) => config_errors.push(error),
            }
        }
        let client = match Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
        {
            Ok(client) => Some(client),
            Err(error) => {
                config_errors.push(format!(
                    "provider `{}` could not initialize its HTTP client: {error}",
                    spec.id
                ));
                None
            }
        };
        Self {
            base_url,
            query,
            chat_token_limit_field: spec
                .chat_token_limit_field
                .unwrap_or(ChatTokenLimitField::MaxTokens),
            response_body_limit_bytes: spec
                .response_body_limit_bytes
                .unwrap_or(DEFAULT_RESPONSE_BODY_LIMIT_BYTES),
            config_errors,
            client,
            concurrency: spec
                .max_concurrency
                .map(|limit| Arc::new(Semaphore::new(limit))),
            rate_window: Arc::new(Mutex::new(VecDeque::new())),
            circuit: Arc::new(Mutex::new(CircuitState::default())),
            circuit_breaker_failures: spec.circuit_breaker_failures.unwrap_or(5),
            circuit_breaker_cooldown: Duration::from_secs(
                spec.circuit_breaker_cooldown_seconds.unwrap_or(30),
            ),
            timeout_seconds,
            spec,
        }
    }

    pub fn capabilities_for_model(&self, model: &str) -> Capabilities {
        self.spec.capabilities_for_model(model)
    }

    pub fn pricing_for_model(&self, model: &str) -> Option<ModelPricing> {
        self.spec.pricing_for_model(model)
    }

    /// Resolves the cache mechanism for one request. An `auto` request against
    /// a provider that does not advertise support fails explicitly instead of
    /// silently dropping the declared policy.
    fn prompt_cache_field_for(
        &self,
        req: &ChatRequest,
        capabilities: &Capabilities,
    ) -> Result<Option<PromptCacheField>, LlmError> {
        // Off and write-disable never emit auto hints; the disable mechanism
        // is validated separately.
        if req.prompt_cache != PromptCache::Auto || req.cache_write == CacheWritePolicy::Forbid {
            return Ok(None);
        }
        if !capabilities.prompt_cache {
            return Err(LlmError::new(
                self.message("does not support prompt caching"),
            ));
        }
        self.spec.prompt_cache_field.map(Some).ok_or_else(|| {
            LlmError::new(self.message("enables prompt caching without a `prompt_cache_field`"))
        })
    }

    /// Fail-closed validation for the advanced cache controls. Runs before
    /// any network dispatch, per route, so every fallback route is
    /// revalidated against its own declared mechanisms.
    pub(crate) fn check_cache_policy(
        &self,
        req: &ChatRequest,
        capabilities: &Capabilities,
    ) -> Result<(Option<PromptCacheRetention>, bool), LlmError> {
        let invalid = |message: &str| {
            LlmError::new(format!(
                "provider `{}` model `{}` {message}",
                self.spec.id, req.model
            ))
        };
        if self.spec.api == ApiFlavor::SystemOne {
            if req.prompt_cache == PromptCache::Auto
                || req.cache_write == CacheWritePolicy::Forbid
                || req.cache_retention.is_some()
            {
                return Err(invalid(
                    "cannot use advanced cache policies on a system_one route: remove cache, cache_write_policy and cache_retention",
                ));
            }
            return Ok((None, false));
        }
        if req.cache_retention.is_some() {
            if req.prompt_cache != PromptCache::Auto {
                return Err(invalid("cache_retention requires cache = \"auto\""));
            }
            if req.cache_write == CacheWritePolicy::Forbid {
                return Err(invalid(
                    "cache_retention requires cache_write_policy = \"allow\"",
                ));
            }
            let mechanism = self.spec.retention_for_model(&req.model).ok_or_else(|| invalid(
                "does not declare an extended-retention mechanism: add `prompt_cache_retention` for this model or row"
            ))?;
            if !mechanism.supports_api(self.spec.api) {
                return Err(invalid(
                    "declares an extended-retention mechanism that is not valid for its api",
                ));
            }
            if !capabilities.prompt_cache {
                return Err(invalid(
                    "cannot use cache_retention without prompt caching support",
                ));
            }
            return Ok((Some(mechanism), false));
        }
        let explicit_disable = req.cache_write == CacheWritePolicy::Forbid
            && matches!(
                self.spec.api,
                ApiFlavor::ChatCompletions | ApiFlavor::Responses
            );
        if req.cache_write == CacheWritePolicy::Forbid
            && self.spec.api == ApiFlavor::AnthropicMessages
        {
            return Err(invalid(
                "cannot guarantee no cache writes: Anthropic may cache tool/thinking continuations and server-tool results without qcg markers",
            ));
        }
        if explicit_disable && !self.spec.explicit_mode_for_model(&req.model) {
            return Err(invalid(
                "cannot disable caching: declare `prompt_cache_explicit_mode = true` for this model or row",
            ));
        }
        Ok((None, explicit_disable))
    }

    /// Refuses a hosted web search the endpoint or the model cannot honor.
    /// The check runs before the network call, and the message names the
    /// provider, the model and what to change.
    fn check_provider_web_search(
        &self,
        req: &ChatRequest,
        capabilities: &Capabilities,
    ) -> Result<(), LlmError> {
        let Some(search) = &req.provider_web_search else {
            return Ok(());
        };
        if !matches!(
            self.spec.api,
            ApiFlavor::Responses | ApiFlavor::AnthropicMessages
        ) {
            return Err(LlmError::new(format!(
                "provider `{}` model `{}` cannot use provider web search: use a Responses or Anthropic Messages endpoint or remove `provider_web_search`",
                self.spec.id, req.model
            )));
        }
        if !capabilities.web_search {
            return Err(LlmError::new(format!(
                "provider `{}` model `{}` does not support provider web search: select a model whose registry row advertises the `web_search` capability or remove `provider_web_search`",
                self.spec.id, req.model
            )));
        }
        if self.spec.api == ApiFlavor::AnthropicMessages {
            let invalid = |detail| {
                LlmError::new(format!(
                    "provider `{}` model `{}`: {detail}",
                    self.spec.id, req.model
                ))
            };
            if search.search_context_size.is_some() {
                return Err(invalid(
                    "Anthropic web search does not support `search_context_size`",
                ));
            }
            if search.max_calls == 0
                || (!search.allowed_domains.is_empty() && !search.blocked_domains.is_empty())
            {
                return Err(invalid(
                    "Anthropic web search requires positive max_calls and at most one domain list",
                ));
            }
            if req.tools.iter().any(|tool| tool.name == "web_search") {
                return Err(invalid(
                    "client tool `web_search` conflicts with Anthropic hosted search",
                ));
            }
            if crate::payload::native_response_schema(req).is_some()
                || matches!(
                    req.tool_choice,
                    Some(
                        model::ToolChoice::Tool { .. }
                            | model::ToolChoice::Mode(model::ToolChoiceMode::None)
                    )
                )
            {
                return Err(invalid(
                    "Anthropic hosted search cannot run with a forced response or exclusive tool choice; use prompt structured output and an open tool choice",
                ));
            }
        }
        Ok(())
    }

    fn request_payload(
        &self,
        req: &ChatRequest,
        capabilities: &Capabilities,
    ) -> Result<Value, LlmError> {
        self.check_provider_web_search(req, capabilities)?;
        let (cache_retention, cache_explicit_disable) =
            self.check_cache_policy(req, capabilities)?;
        let prompt_cache = self.prompt_cache_field_for(req, capabilities)?;
        Ok(match self.spec.api {
            ApiFlavor::ChatCompletions => chat_completions_payload(
                req,
                req.seed.is_some() && capabilities.seed,
                self.chat_token_limit_field,
                prompt_cache,
                cache_retention,
                cache_explicit_disable,
            ),
            ApiFlavor::Responses => {
                responses_payload(req, prompt_cache, cache_retention, cache_explicit_disable)
            }
            ApiFlavor::AnthropicMessages => {
                let uses = req
                    .provider_web_search
                    .as_ref()
                    .map_or(Ok(None), |search| {
                        crate::anthropic::tool_max_uses(req, search)
                    })?;
                anthropic_payload(req, prompt_cache, cache_retention, uses)
            }
            ApiFlavor::SystemOne => {
                return Err(LlmError::new("system_one requires typed decisions"));
            }
        })
    }

    fn default_path(api: ApiFlavor) -> &'static str {
        match api {
            ApiFlavor::ChatCompletions => "chat/completions",
            ApiFlavor::Responses => "responses",
            ApiFlavor::AnthropicMessages => "messages",
            ApiFlavor::SystemOne => "systemone",
        }
    }

    pub(crate) fn endpoint_for(&self, model: &str) -> Result<Url, String> {
        let mut url = self
            .base_url
            .clone()
            .ok_or_else(|| "provider base_url is not configured".to_owned())?;
        let path = self
            .spec
            .path_template
            .as_deref()
            .unwrap_or(Self::default_path(self.spec.api))
            .to_owned();
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| "provider base_url cannot be used as a base URL".to_owned())?;
            segments.pop_if_empty();
            for segment in path
                .trim_matches('/')
                .split('/')
                .filter(|segment| !segment.is_empty())
            {
                if segment.contains("{model}") {
                    // `{model}` expands as path segments so namespaced models
                    // such as `typesafe/jev` reach
                    // `.../ai/run/typesafe/jev` instead of a single
                    // percent-encoded `typesafe%2Fjev` segment. Each piece is
                    // still pushed as a segment, so `?`, `#`, and `%` stay
                    // encoded and cannot escape into query or fragment.
                    // Empty, `.`, and `..` pieces are rejected fail-closed so
                    // a model name can never traverse the path.
                    if model.trim().is_empty() || model.chars().any(char::is_control) {
                        return Err(
                            "provider model contains an empty or invalid path segment".to_owned()
                        );
                    }
                    let replaced = segment.replace("{model}", model);
                    for piece in replaced.split('/') {
                        if piece.is_empty() || matches!(piece, "." | "..") {
                            return Err("provider model contains an empty or unsafe path segment"
                                .to_owned());
                        }
                        segments.push(piece);
                    }
                } else {
                    segments.push(segment);
                }
            }
        }
        if !self.query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in &self.query {
                pairs.append_pair(key, value);
            }
        }
        Ok(url)
    }

    fn credential_for_request(&self) -> Result<Option<String>, LlmError> {
        match (
            self.spec.api_key_env.as_deref(),
            self.spec.api_key_file_env.as_deref(),
        ) {
            (Some(name), None) => match std::env::var(name) {
                Ok(value) if !value.is_empty() => Ok(Some(value)),
                Ok(_) | Err(_) => Err(LlmError::new(format!(
                    "set `{name}` before running the generator"
                ))),
            },
            (None, Some(name)) => {
                let path = std::env::var(name).map_err(|_| {
                    LlmError::new(format!("set `{name}` before running the generator"))
                })?;
                read_credential_file(Path::new(&path))
                    .map(Some)
                    .map_err(|error| {
                        LlmError::new(format!("credential file from `{name}` is invalid: {error}"))
                    })
            }
            (None, None) => Ok(None),
            (Some(_), Some(_)) => Err(LlmError::new(
                "provider declares multiple credential sources",
            )),
        }
    }

    fn credential_configuration_error(&self) -> Option<String> {
        self.credential_for_request()
            .err()
            .map(|error| error.message)
    }

    pub(crate) async fn acquire_request_slot(
        &self,
    ) -> Result<Option<SemaphorePermit<'_>>, LlmError> {
        {
            let mut circuit = self.circuit.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(until) = circuit.open_until {
                if until > Instant::now() {
                    return Err(LlmError {
                        message: self.message("circuit breaker is open"),
                        kind: LlmErrorKind::CircuitOpen,
                        ..Default::default()
                    });
                }
                circuit.open_until = None;
                circuit.consecutive_failures = 0;
            }
        }
        if let Some(limit) = self.spec.requests_per_minute {
            loop {
                let delay = {
                    let mut window = self
                        .rate_window
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    let now = Instant::now();
                    while window.front().is_some_and(|started| {
                        now.duration_since(*started) >= Duration::from_secs(60)
                    }) {
                        window.pop_front();
                    }
                    if window.len() < limit {
                        window.push_back(now);
                        None
                    } else {
                        window.front().map(|started| {
                            Duration::from_secs(60).saturating_sub(now.duration_since(*started))
                        })
                    }
                };
                match delay {
                    Some(delay) => sleep(delay).await,
                    None => break,
                }
            }
        }
        match &self.concurrency {
            Some(semaphore) => semaphore
                .acquire()
                .await
                .map(Some)
                .map_err(|_| LlmError::new("provider concurrency limiter closed")),
            None => Ok(None),
        }
    }

    pub(crate) fn record_request_result<T>(&self, result: &Result<T, LlmError>) {
        let mut circuit = self.circuit.lock().unwrap_or_else(PoisonError::into_inner);
        match result {
            Ok(_) => {
                circuit.consecutive_failures = 0;
                circuit.open_until = None;
            }
            Err(error) if error.is_retryable() && error.kind != LlmErrorKind::CircuitOpen => {
                circuit.consecutive_failures = circuit.consecutive_failures.saturating_add(1);
                if circuit.consecutive_failures >= self.circuit_breaker_failures {
                    circuit.open_until = Some(Instant::now() + self.circuit_breaker_cooldown);
                }
            }
            Err(_) => {}
        }
    }

    async fn with_request_slot<T>(
        &self,
        request: impl std::future::Future<Output = Result<T, LlmError>>,
    ) -> Result<T, LlmError> {
        let _slot = self.acquire_request_slot().await?;
        let result = request.await;
        self.record_request_result(&result);
        result
    }

    async fn send(&self, payload: Value, req: &ChatRequest) -> Result<ChatResponse, LlmError> {
        let (mut value, credential) = self.send_json(payload, &req.model).await?;
        let search = req.provider_web_search.is_some();
        let billing = self.spec.web_search_billing.unwrap_or_default();
        match self.spec.api {
            ApiFlavor::ChatCompletions => parse_chat_completions_response(&value),
            ApiFlavor::Responses => parse_responses_response(&value, search, billing),
            ApiFlavor::AnthropicMessages => {
                crate::anthropic::parse_response(&mut value, search, billing)
                    .and_then(|response| crate::anthropic::seal_response(req, response))
            }
            ApiFlavor::SystemOne => {
                return Err(LlmError::new("system_one requires typed decisions"));
            }
        }
        .and_then(|mut response| {
            if response.coalesce_text()
                && let Some(key) = credential.as_deref().filter(|key| !key.is_empty())
                && response.content.iter().any(
                    |part| matches!(part, crate::ChatContent::Text(text) if text.contains(key)),
                )
            {
                return Err(LlmError::new(
                    self.message("response contained its configured credential"),
                ));
            }
            Ok(response)
        })
        .map_err(|mut error| {
            // Only screened successful HTTP bodies reach here. Validate the
            // counters independently when output parsing or sealing failed.
            let usage = &value["usage"];
            error.failed_usage = match self.spec.api {
                ApiFlavor::AnthropicMessages => crate::anthropic::response_usage(usage),
                _ => crate::usage::openai_usage(usage, self.spec.api == ApiFlavor::ChatCompletions),
            }
            .ok()
            .map(Box::new);
            error
        })
    }

    fn message(&self, detail: impl std::fmt::Display) -> String {
        format!("{} provider {detail}", self.spec.id)
    }

    async fn send_request(
        &self,
        payload: Value,
        model: &str,
    ) -> Result<(reqwest::Response, Option<String>), LlmError> {
        if let Some(error) = self.configuration_error_for(&self.spec.id) {
            return Err(LlmError::new(error));
        }
        let credential = self.credential_for_request()?;
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| LlmError::new(self.message("HTTP client is unavailable")))?;
        let endpoint = self.endpoint_for(model).map_err(|error| {
            LlmError::new(format!(
                "provider `{}` has an invalid endpoint: {error}",
                self.spec.id
            ))
        })?;
        let mut builder = client.post(endpoint).json(&payload);
        if let Some(key) = credential.as_deref() {
            builder = match &self.spec.auth_header {
                Some(header) => builder.header(header.as_str(), key),
                None => builder.bearer_auth(key),
            };
        }
        if self.spec.api == ApiFlavor::AnthropicMessages {
            builder = builder.header(
                "anthropic-version",
                self.spec.anthropic_api_version().map_err(LlmError::new)?,
            );
        }
        let response = builder.send().await.map_err(llm_http_error)?;
        let status = response.status();
        if !status.is_success() {
            let status_u16 = status.as_u16();
            // Bounded, credential-free inspection of the error response.
            // Headers are read before the body is consumed; the body is
            // inspected only within the configured body bound (capped at the
            // error-code budget) and only the sanitized `error.code` string
            // and bounded `Retry-After` delay are retained. Raw bodies and
            // credentials are never stored or surfaced.
            let retry_after_secs = parse_retry_after(response.headers());
            let inspect_limit = self
                .response_body_limit_bytes
                .min(ERROR_CODE_INSPECT_LIMIT_BYTES);
            let mut error = LlmError::http_status(
                status_u16,
                format!("{} provider returned HTTP {}", self.spec.id, status_u16),
            );
            // Malformed, non-UTF-8, oversized, or unrecognized bodies yield no
            // code. Screening always finishes before any code is retained.
            if let Some(text) = read_error_body_bounded(response, inspect_limit).await
                && let Ok(value) = self.screened_json(&text, credential.as_deref(), "response")?
            {
                error.provider_code = extract_provider_error_code(&value);
            }
            error.retry_after_secs = retry_after_secs;
            return Err(error);
        }
        Ok((response, credential))
    }

    // Screening is independent of JSON validity: error bodies may be malformed,
    // while success/SSE callers retain their distinct parse-error diagnostics.
    fn screened_json(
        &self,
        text: &str,
        credential: Option<&str>,
        context: &str,
    ) -> Result<Result<Value, serde_json::Error>, LlmError> {
        let key = credential.filter(|key| !key.is_empty());
        let reflected = || {
            LlmError::new(self.message(format_args!(
                "{context} contained its configured credential"
            )))
        };
        if key.is_some_and(|key| text.contains(key)) {
            return Err(reflected());
        }
        let parsed = serde_json::from_str(text);
        if let Ok(value) = &parsed
            && key.is_some_and(|key| json_contains_credential(value, key, 0))
        {
            return Err(reflected());
        }
        Ok(parsed)
    }

    fn hosted_search_error(&self, req: &ChatRequest, mut error: LlmError) -> LlmError {
        if self.hosted_search_dispatch_guard(&req.provider)
            && req.provider_web_search.is_some()
            && error.facts.dispatch != model::RequestDispatch::NotSent
            && !matches!(error.kind, crate::LlmErrorKind::HttpStatus(400..=499))
        {
            error.unresolved_hosted_search = true;
        }
        error
    }

    fn prepare_request(&self, req: &mut ChatRequest) -> Result<Value, LlmError> {
        let capabilities = self.capabilities_for_model(&req.model);
        req.structured_output = validate_profile_request(req, self.spec.api, &capabilities)?;
        validate_multimodal_capabilities(req, &capabilities)?;
        validate_structured_output_capabilities(req, self.spec.api, &capabilities)?;
        let payload = self.request_payload(req, &capabilities)?;
        crate::validate::validate_request_capabilities(req, &capabilities)?;
        Ok(payload)
    }

    async fn send_json(
        &self,
        payload: Value,
        model: &str,
    ) -> Result<(Value, Option<String>), LlmError> {
        let (response, credential) = self.send_request(payload, model).await?;
        let body = read_body_bounded(response, self.response_body_limit_bytes)
            .await
            .map_err(|error| match error {
                BodyReadError::Http(error) => llm_response_error(error),
                BodyReadError::Overflow => LlmError::invalid_response(
                    self.message("response exceeded the configured body limit"),
                ),
                BodyReadError::Limit => LlmError::invalid_response(format!(
                    "{} provider response exceeded response_body_limit_bytes ({})",
                    self.spec.id, self.response_body_limit_bytes
                )),
            })?;
        let body = String::from_utf8(body).map_err(|_| {
            LlmError::invalid_response(self.message("returned a response body that was not UTF-8"))
        })?;
        if body.trim().is_empty() {
            return Err(LlmError::empty_response(
                self.message("returned an empty response body"),
            ));
        }
        let value = self
            .screened_json(&body, credential.as_deref(), "response")?
            .map_err(|error| {
                LlmError::invalid_response(
                    self.message(format_args!("returned invalid JSON: {error}")),
                )
            })?;
        // Messages embeds tool inputs in the envelope rather than JSON strings.
        // Inspect original tokens before trusting the decoded input; independent
        // usage counters are still available for rejected responses.
        if self.spec.api == ApiFlavor::AnthropicMessages
            && let Err(message) = model::validate_json_number_tokens(&body)
        {
            let mut error = LlmError::invalid_response(self.message(message));
            error.failed_usage = crate::anthropic::response_usage(&value["usage"])
                .ok()
                .map(Box::new);
            return Err(error);
        }
        Ok((value, credential))
    }

    async fn send_stream(
        &self,
        payload: Value,
        req: &ChatRequest,
        events: &mut crate::ChatStream,
    ) -> Result<(), LlmError> {
        let provider_web_search = req.provider_web_search.is_some();
        let (response, credential) = self.send_request(payload, &req.model).await?;
        let body = response.bytes_stream().scan(
            Some(self.response_body_limit_bytes),
            |remaining, chunk| {
                let item = remaining.take().map(|budget| match chunk {
                    Ok(chunk) if chunk.len() <= budget => {
                        // Count raw bytes before parsing, including SSE framing.
                        *remaining = Some(budget - chunk.len());
                        Ok(chunk)
                    }
                    Ok(_) => {
                        // Reject the crossing chunk in full before parsing.
                        Err(SseBodyError::LimitExceeded)
                    }
                    Err(error) => Err(SseBodyError::Http(error)),
                });
                std::future::ready(item)
            },
        );
        let mut stream = SseStream::from_bytes_stream(body);
        let mut accumulator = HttpStreamAccumulator::new(
            self.spec.api,
            provider_web_search,
            self.spec.web_search_billing.unwrap_or_default(),
        )?;
        // Pre-publication gate for the provider credential (B04): text
        // deltas pass through it, and only prefixes proven free of the
        // credential are released downstream. A metadata-mixed window can
        // hide a split secret while the published text stream reveals it,
        // so detection runs on the emitted text itself, per channel.
        let mut credential_gate = crate::text_gate::SensitiveTextGate::new(credential.as_deref());
        let mut emitted = String::new();
        let credential_error =
            |()| LlmError::new(self.message("stream contained its configured credential"));
        // Keep validated usage available when the accumulator cannot build a
        // completion; an invalid usage update clears the snapshot.
        let mut usage = None;
        async {
            let response = loop {
                let Some(event) = stream.next().await else {
                    break accumulator.finish()?;
                };
                let event = event.map_err(|error| {
                    if let sse_stream::Error::Body(error) = error
                        && let Ok(error) = error.downcast::<SseBodyError>()
                    {
                        return match *error {
                            SseBodyError::Http(error) => llm_response_error(error),
                            SseBodyError::LimitExceeded => LlmError::invalid_response(format!(
                                "{} provider stream exceeded response_body_limit_bytes ({})",
                                self.spec.id, self.response_body_limit_bytes
                            )),
                        };
                    }
                    LlmError::invalid_response(self.message("returned invalid SSE"))
                })?;
                let Some(data) = event.data else {
                    continue;
                };
                if data.trim() == "[DONE]" {
                    break accumulator.finish()?;
                }
                let value = self
                    .screened_json(&data, credential.as_deref(), "stream")?
                    .map_err(|_| {
                        LlmError::invalid_response(
                            self.message("returned invalid JSON in its SSE stream"),
                        )
                    })?;
                let kind = value.get("type").and_then(Value::as_str);
                if self.spec.api == ApiFlavor::AnthropicMessages
                    && kind == Some("content_block_start")
                {
                    model::validate_json_number_tokens(&data)
                        .map_err(LlmError::invalid_response)?;
                }
                // A Responses terminal frame can report billed tokens even if
                // the provider failed or its output cannot be accepted.
                if self.spec.api == ApiFlavor::Responses
                    && matches!(
                        kind,
                        Some("response.failed" | "response.completed" | "response.incomplete")
                    )
                {
                    usage = crate::usage::openai_usage(&value["response"]["usage"], false).ok();
                }
                if kind.is_some_and(|kind| {
                    kind == "error" || kind.ends_with(".failed") || kind.ends_with(".error")
                }) {
                    return Err(LlmError::new(self.message("stream reported an error")));
                }
                emitted.clear();
                let ingested = accumulator.ingest(value, &mut emitted);
                if self.spec.api != ApiFlavor::Responses {
                    usage = accumulator.reported_usage();
                }
                let completed = ingested?;
                if !emitted.is_empty() {
                    let text = credential_gate.push(&emitted).map_err(credential_error)?;
                    if !text.is_empty() {
                        events.send(ChatStreamEvent::TextDelta { text }).await?;
                    }
                }
                if let Some(response) = completed {
                    break response;
                }
            };
            let mut response = if self.spec.api == ApiFlavor::AnthropicMessages {
                crate::anthropic::seal_response(req, response)?
            } else {
                response
            };
            response.coalesce_text();
            if credential.as_deref().is_some_and(|key| {
                !key.is_empty()
                    && json_contains_credential(
                        &serde_json::to_value(&response).unwrap_or(Value::Null),
                        key,
                        0,
                    )
            }) {
                return Err(credential_error(()));
            }
            let text = credential_gate.finish().map_err(credential_error)?;
            if !text.is_empty() {
                events.send(ChatStreamEvent::TextDelta { text }).await?;
            }
            events.send(ChatStreamEvent::Completed { response }).await
        }
        .await
        .map_err(|mut error| {
            error.failed_usage = usage.map(Box::new);
            error
        })
    }
}

#[async_trait]
impl LlmProvider for HttpProvider {
    fn id(&self) -> &str {
        &self.spec.id
    }

    fn hosted_search_dispatch_guard(&self, provider: &str) -> bool {
        provider == self.spec.id && self.spec.api == ApiFlavor::AnthropicMessages
    }

    fn timeout_seconds(&self) -> u64 {
        self.timeout_seconds
    }

    fn retry_policy(&self) -> crate::RetryPolicy {
        self.spec.retry_policy.clone()
    }

    fn retry_attempts(&self) -> usize {
        self.spec.retry_attempts.unwrap_or(3)
    }

    fn retry_base_backoff(&self) -> Duration {
        Duration::from_millis(self.spec.retry_base_backoff_ms.unwrap_or(200))
    }

    fn stream_retry_attempts(&self) -> usize {
        self.spec.stream_retry_attempts.unwrap_or(0) as usize
    }

    fn retry_rate_limit_floor(&self) -> Duration {
        Duration::from_millis(
            self.spec
                .retry_rate_limit_floor_ms
                .unwrap_or(DEFAULT_RETRY_RATE_LIMIT_FLOOR_MS),
        )
    }

    fn retry_backoff_exponent_cap(&self) -> u32 {
        self.spec
            .retry_backoff_exponent_cap
            .unwrap_or(DEFAULT_RETRY_BACKOFF_EXPONENT_CAP)
    }

    fn capabilities(&self) -> Capabilities {
        self.spec.capabilities.clone()
    }

    fn model_capabilities_for(&self, provider: &str, model: &str) -> Option<Capabilities> {
        (provider == self.spec.id).then(|| self.capabilities_for_model(model))
    }

    fn model_pricing_for(&self, provider: &str, model: &str) -> Option<ModelPricing> {
        (provider == self.spec.id)
            .then(|| self.pricing_for_model(model))
            .flatten()
    }

    fn prompt_cache_retention_for(
        &self,
        provider: &str,
        model: &str,
    ) -> Option<PromptCacheRetention> {
        (provider == self.spec.id)
            .then(|| self.spec.retention_for_model(model))
            .flatten()
    }

    fn prompt_cache_ttl_write_multiplier_for(&self, provider: &str, model: &str) -> Option<f64> {
        (provider == self.spec.id)
            .then(|| self.spec.ttl_write_multiplier_for_model(model))
            .flatten()
    }

    fn configuration_error_for(&self, provider: &str) -> Option<String> {
        if provider != self.id() {
            return None;
        }
        let mut errors = self.config_errors.clone();
        if let Some(error) = self.credential_configuration_error() {
            errors.push(error);
        }
        (!errors.is_empty()).then(|| errors.join("; "))
    }

    fn credential_env_names(&self) -> Vec<String> {
        self.spec
            .api_key_env
            .iter()
            .chain(self.spec.api_key_file_env.iter())
            .cloned()
            .collect()
    }

    fn supports_decisions_for(&self, provider: &str) -> bool {
        provider == self.spec.id && self.spec.api == ApiFlavor::SystemOne
    }

    async fn decide(
        &self,
        req: crate::DecisionRequest,
    ) -> Result<crate::DecisionResponse, LlmError> {
        if !self.supports_decisions_for(&req.provider) {
            return Err(LlmError::new("provider does not support typed decisions"));
        }
        req.validate()?;
        self.with_request_slot(async {
            let payload = req.payload_for(
                self.spec.decision_model_in_body,
                self.spec.decision_input_wrapper,
            );
            let (value, _) = self.send_json(payload, &req.model).await?;
            // Capture only protocol-valid usage, independently of the answer
            // shape: malformed answers can still follow a billed request.
            let usage = crate::reported_decision_usage(&value, self.spec.decision_response_wrapper);
            let response =
                match crate::parse_decision_response(value, self.spec.decision_response_wrapper) {
                    Ok(response) => response,
                    Err(mut error) => {
                        error.failed_usage = usage.map(Box::new);
                        return Err(error);
                    }
                };
            if let Err(mut error) = response.validate(&req) {
                error.failed_usage = Some(Box::new(response.token_usage()));
                return Err(error);
            }
            Ok(response)
        })
        .await
    }

    async fn complete(&self, mut req: ChatRequest) -> Result<ChatResponse, LlmError> {
        let payload = self.prepare_request(&mut req)?;
        self.with_request_slot(async {
            self.send(payload, &req)
                .await
                .map_err(|error| self.hosted_search_error(&req, error))
        })
        .await
    }

    async fn stream(
        &self,
        mut req: ChatRequest,
        events: &mut crate::ChatStream,
    ) -> Result<(), LlmError> {
        let mut payload = self.prepare_request(&mut req)?;
        payload["stream"] = Value::Bool(true);
        if self.spec.api == ApiFlavor::ChatCompletions {
            payload["stream_options"] = json!({ "include_usage": true });
        }
        self.with_request_slot(async {
            self.send_stream(payload, &req, events)
                .await
                .map_err(|error| self.hosted_search_error(&req, error))
        })
        .await
    }
}

#[cfg(test)]
mod loopback_stream_tests {
    use super::*;
    use crate::types::ChatMessage;
    use model::StructuredOutputMode;
    use serde_json::json;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    const CANARY: &str = "canary-credential-12345";

    /// Serves one canned SSE stream over loopback: real bytes, real HTTP
    /// framing, real chunk splits. No mocks.
    fn spawn_sse_stream(chunks: Vec<String>) -> (String, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("test listener should bind");
        let address = listener
            .local_addr()
            .expect("test listener should have an address");
        let handle = std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut request = [0_u8; 8192];
            let _ = stream.read(&mut request);
            let mut response =
                b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
                    .to_vec();
            for chunk in chunks {
                response.extend_from_slice(format!("data: {chunk}\n\n").as_bytes());
            }
            let _ = stream.write_all(&response);
        });
        (format!("http://{address}"), handle)
    }

    fn spawn_json_response(body: &'static str) -> (String, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("test listener should bind");
        let address = listener
            .local_addr()
            .expect("test listener should have an address");
        let handle = std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut request = Vec::new();
            let mut header_end = None;
            let mut content_length = 0;
            while header_end.is_none() || request.len() < header_end.unwrap() + content_length {
                let mut buffer = [0_u8; 1024];
                let count = stream
                    .read(&mut buffer)
                    .expect("test request should arrive");
                if count == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..count]);
                if header_end.is_none()
                    && let Some(end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n")
                {
                    let end = end + 4;
                    let headers = String::from_utf8_lossy(&request[..end]);
                    content_length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.trim()
                                .eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    header_end = Some(end);
                }
                assert!(request.len() <= 16 * 1024, "test request is too large");
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(response.as_bytes());
        });
        (format!("http://{address}"), handle)
    }

    fn loopback_anthropic_provider(base_url: String) -> HttpProvider {
        let spec: ProviderSpec = serde_json::from_value(json!({
            "id": "loopback",
            "api": "anthropic_messages",
            "api_version": "2023-06-01",
            "base_url": base_url,
            "capabilities": {"web_search": true},
            "retry_attempts": 1,
            "timeout_seconds": 30,
        }))
        .expect("test provider spec should parse");
        HttpProvider::from_spec(spec, &policy::OperationalLimits::default())
    }

    /// Writes raw SSE body parts without adding data framing. The response is
    /// close-delimited, but the socket stays open until the client has returned
    /// (or timed out), so the body limit cannot rely on EOF. Parts need not
    /// correspond to TCP packets or reqwest chunks.
    fn spawn_raw_sse_stream(
        body_parts: Vec<String>,
    ) -> (
        String,
        std::sync::mpsc::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("test listener should bind");
        let address = listener
            .local_addr()
            .expect("test listener should have an address");
        listener
            .set_nonblocking(true)
            .expect("test listener should be nonblocking");
        let (release, released) = std::sync::mpsc::channel();
        let server = tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if Instant::now() >= deadline
                            || !matches!(
                                released.try_recv(),
                                Err(std::sync::mpsc::TryRecvError::Empty)
                            )
                        {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("test listener failed: {error}"),
                }
            };
            // Some Unix platforms inherit O_NONBLOCK from the listener on
            // accepted sockets; request reads below rely on blocking I/O with
            // the configured timeout instead.
            socket
                .set_nonblocking(false)
                .expect("test socket should be blocking");
            socket
                .set_read_timeout(Some(Duration::from_secs(2)))
                .expect("test socket should set read timeout");
            socket
                .set_write_timeout(Some(Duration::from_secs(2)))
                .expect("test socket should set write timeout");
            let mut request = Vec::new();
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let mut buffer = [0_u8; 1024];
                let count = socket
                    .read(&mut buffer)
                    .expect("test request should arrive");
                assert!(count > 0, "test request ended before its headers");
                request.extend_from_slice(&buffer[..count]);
                assert!(request.len() <= 8192, "test request headers are too large");
            }
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n",
                )
                .expect("test response headers should write");
            for part in body_parts {
                if Instant::now() >= deadline || socket.write_all(part.as_bytes()).is_err() {
                    // A client that already refused the body may close early.
                    break;
                }
            }
            let _ = released.recv_timeout(Duration::from_secs(10));
        });
        (format!("http://{address}"), release, server)
    }

    async fn run_raw_stream(
        api: &str,
        body_parts: Vec<String>,
        limit: usize,
    ) -> (Result<(), LlmError>, String, bool) {
        let (base_url, release, server) = spawn_raw_sse_stream(body_parts);
        let spec: ProviderSpec = serde_json::from_value(json!({
            "id": "loopback",
            "api": api,
            "base_url": base_url,
            "capabilities": {"streaming": true},
            "response_body_limit_bytes": limit,
        }))
        .expect("test provider spec should parse");
        let provider = HttpProvider::from_spec(spec, &policy::OperationalLimits::default());
        let (events, mut receiver) = mpsc::channel(16);
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            provider.stream(sample_stream_request(), &mut events.into()),
        )
        .await;
        // Release even on timeout, before any assertions can panic. Joining is
        // separately bounded, and the server also bounds every blocking wait.
        let _ = release.send(());
        tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .expect("raw SSE server cleanup must not hang")
            .expect("raw SSE server must not panic");
        let result = result.expect("raw stream must return without waiting for EOF");
        let (published, completed) = collect_text(&mut receiver);
        (result, published, completed)
    }

    #[tokio::test]
    async fn failed_sse_reports_only_valid_provider_usage() {
        let invalid = json!({"prompt_tokens": -1, "completion_tokens": 1});
        for (case, updates, expected) in [
            (
                "valid usage",
                vec![json!({"prompt_tokens": 17, "completion_tokens": 5})],
                Some((17, 5)),
            ),
            (
                "zero usage",
                vec![json!({"prompt_tokens": 0, "completion_tokens": 0})],
                Some((0, 0)),
            ),
            ("negative tokens", vec![invalid.clone()], None),
            (
                "invalid update clears earlier usage",
                vec![
                    json!({"prompt_tokens": 17, "completion_tokens": 5}),
                    invalid,
                ],
                None,
            ),
            (
                "cached tokens exceed prompt tokens",
                vec![json!({"prompt_tokens": 1, "completion_tokens": 0,
                    "prompt_tokens_details": {"cached_tokens": 2}})],
                None,
            ),
            ("no usage updates", Vec::new(), None),
        ] {
            let mut chunks = updates
                .into_iter()
                .map(|usage| format!("data: {}\n\n", json!({"usage": usage})))
                .collect::<Vec<_>>();
            chunks.push("data: {\"type\":\"error\",\"message\":\"private-body\"}\n\n".into());
            let (result, _, completed) = run_raw_stream("chat_completions", chunks, 4096).await;
            let error = result.unwrap_err();
            assert_eq!(
                error.message, "loopback provider stream reported an error",
                "{case}"
            );
            assert_eq!(
                error.failed_usage.map(|usage| (usage.input, usage.output)),
                expected,
                "{case}"
            );
            assert!(
                !completed,
                "{case}: a failed stream must not report completion"
            );
        }
    }

    #[tokio::test]
    async fn rejected_responses_terminals_keep_only_valid_usage() {
        for (kind, input, expected) in [
            ("response.failed", 17, Some((17, 5))),
            ("response.completed", 17, Some((17, 5))), // no usable output
            ("response.failed", -1, None),
        ] {
            let frame = json!({"type":kind, "response":{
                "usage":{"input_tokens":input,"output_tokens":5}, "output":[]
            }});
            let (result, _, completed) =
                run_raw_stream("responses", vec![format!("data: {frame}\n\n")], 4096).await;
            assert!(!completed);
            assert_eq!(
                result
                    .unwrap_err()
                    .failed_usage
                    .map(|u| (u.input, u.output)),
                expected,
                "{frame}"
            );
        }
    }

    async fn assert_raw_stream_limit(case: &str, body_parts: Vec<String>, limit: usize) {
        let (result, _, completed) = run_raw_stream("chat_completions", body_parts, limit).await;
        let error = result.expect_err("excess raw body must fail the stream");
        assert_eq!(error.kind, LlmErrorKind::InvalidResponse, "{case}: {error}");
        assert_eq!(
            error.message,
            format!("loopback provider stream exceeded response_body_limit_bytes ({limit})"),
            "{case}"
        );
        assert!(
            !completed,
            "{case}: a capped stream must not report completion"
        );
    }

    #[tokio::test]
    async fn rejected_decision_response_keeps_validated_usage() {
        for (wrapper, body, expected_usage) in [
            (
                "auto",
                r#"{"model":"decision-model","answers":{},"usage":{"input_tokens":7,"output_tokens":3}}"#,
                Some((7, 3)),
            ),
            (
                "auto",
                r#"{"model":"decision-model","answers":{"accept":{"type":"noul","noul":"not-a-number"}},"usage":{"input_tokens":7,"output_tokens":3}}"#,
                Some((7, 3)),
            ),
            (
                "result",
                r#"{"success":true,"result":{"model":"decision-model","answers":{"accept":{"type":"noul","noul":"not-a-number"}},"usage":{"input_tokens":7,"output_tokens":3}}}"#,
                Some((7, 3)),
            ),
            (
                "auto",
                r#"{"model":"decision-model","answers":{},"usage":{"input_tokens":-1,"output_tokens":3}}"#,
                None,
            ),
        ] {
            let (base_url, server) = spawn_json_response(body);
            let spec: ProviderSpec = serde_json::from_value(json!({
                "id": "loopback",
                "api": "system_one",
                "base_url": base_url,
                "decision_response_wrapper": wrapper,
                "retry_attempts": 1,
                "timeout_seconds": 30,
            }))
            .expect("test provider spec should parse");
            let provider = HttpProvider::from_spec(spec, &policy::OperationalLimits::default());
            let request = crate::DecisionRequest {
                provider: "loopback".into(),
                model: "decision-model".into(),
                state: json!({"ready": true}),
                questions: BTreeMap::from([(
                    "accept".into(),
                    crate::DecisionQuestion::Noul {
                        instructions: json!("Accept?"),
                        criteria: None,
                    },
                )]),
            };
            let error = provider
                .decide(request)
                .await
                .expect_err("an invalid decision answer must fail");
            server.join().expect("test server must finish");
            assert_eq!(
                error.failed_usage.map(|usage| (usage.input, usage.output)),
                expected_usage
            );
        }
    }

    #[tokio::test]
    async fn direct_anthropic_search_failure_marks_dispatch_as_unresolved() {
        let (base_url, server) = spawn_json_response(
            r#"{"content":[{"type":"tool_use","id":"call1","name":"lookup","input":{"id":18446744073709551617}}],"stop_reason":"tool_use","usage":{"input_tokens":9,"output_tokens":3}}"#,
        );
        let provider = loopback_anthropic_provider(base_url);
        let mut request = sample_stream_request();
        request.model = "canary-model".into();
        request.stream = false;
        request.provider_web_search = Some(model::ProviderWebSearch::default());
        let error = provider
            .complete(request)
            .await
            .expect_err("invalid provider response must fail");
        server.join().expect("test server must finish");
        assert!(error.unresolved_hosted_search);
        assert!(error.message.contains("numbers must be integers"));
        assert_eq!(error.failed_usage.unwrap().output, 3);
    }

    #[tokio::test]
    async fn raw_stream_body_limit_bounds_the_body_before_eof() {
        // The cap counts bytes that arrived, not terminated events: an
        // unfinished data line, cumulative data lines and comment lines all
        // count toward it.
        for (case, body_parts) in [
            (
                "unfinished data line",
                vec![format!("data: {}", "x".repeat(65))],
            ),
            ("cumulative data lines", vec!["data: x\n".to_owned(); 12]),
            ("comment lines", vec![": heartbeat\n".to_owned(); 8]),
        ] {
            assert_raw_stream_limit(case, body_parts, 64).await;
        }
        // A complete stream at and just below the cap still publishes.
        let body = format!(
            ": heartbeat\n\ndata: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            chat_chunk("hello, ", None),
            chat_chunk("world", Some("stop")),
        );
        for (case, limit) in [("at cap", body.len()), ("below cap", body.len() + 1)] {
            let (result, published, completed) =
                run_raw_stream("chat_completions", vec![body.clone()], limit).await;
            result.unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(published, "hello, world", "{case}");
            assert!(completed, "{case}: a valid stream must report completion");
        }
    }

    fn chat_chunk(content: &str, finish_reason: Option<&str>) -> String {
        let mut chunk = json!({
            "id": "chatcmpl-canarydemo",
            "object": "chat.completion.chunk",
            "model": "canary-model",
            "choices": [{
                "delta": {"content": content, "role": "assistant"},
                "finish_reason": finish_reason,
            }],
        });
        if finish_reason.is_some() {
            chunk["usage"] = json!({"prompt_tokens": 1, "completion_tokens": 2});
        }
        chunk.to_string()
    }

    fn loopback_provider(base_url: String, cred_env: &str) -> HttpProvider {
        let spec: ProviderSpec = serde_json::from_value(json!({
            "id": "loopback",
            "api": "chat_completions",
            "base_url": base_url,
            "api_key_env": cred_env,
            "capabilities": {"streaming": true},
            "retry_attempts": 1,
            "timeout_seconds": 30,
        }))
        .expect("test provider spec should parse");
        HttpProvider::from_spec(spec, &policy::OperationalLimits::default())
    }

    #[test]
    fn native_schema_string_length_is_checked_per_route_and_forwarded_verbatim() {
        use StructuredOutputMode::*;
        let mut provider = loopback_provider("https://example.test".into(), "TEST_KEY");
        // Route validation must reach the capability check, not fail on an
        // unset credential environment.
        provider.spec.api_key_env = None;
        provider.spec.capabilities.json_schema = true;
        let mut req = sample_stream_request();
        let schema = json!({
            "type":"object", "additionalProperties":false, "required":["names"],
            "properties":{"names":{"type":"array", "items":{"$ref":"#/$defs/name"}}},
            "$defs":{"name":{"anyOf":[{"type":"string","minLength":1,"maxLength":3},{"type":"null"}]}}
        });
        req.response_schema = Some(schema.clone());
        assert!(
            provider
                .prepare_request(&mut req)
                .unwrap()
                .get("response_format")
                .is_none()
        );
        provider.spec.capabilities.json_schema_string_length = true;
        for mode in [Auto, NativeStrict, NativeCompatible] {
            req.structured_output = mode;
            let payload = provider.prepare_request(&mut req).unwrap();
            let format = &payload["response_format"]["json_schema"];
            assert_eq!(format["schema"], schema, "{mode:?}");
            assert_eq!(format["strict"], mode != NativeCompatible, "{mode:?}");
            provider.spec.capabilities.json_schema_string_length = false;
            let error = crate::validate_route_capabilities(&provider, &req)
                .expect_err("string-length schema must be refused without its capability");
            let expected = if mode == NativeCompatible {
                "native_compatible response_schema contains unsupported keywords"
            } else {
                "native_strict response_schema contains unsupported keywords or is not fully closed"
            };
            assert_eq!(error.to_string(), expected, "{mode:?}");
            provider.spec.capabilities.json_schema_string_length = true;
            crate::validate_route_capabilities(&provider, &req)
                .expect("string-length schema must validate with its capability");
        }
        // The capability admits length keywords, not impossible bounds.
        req.response_schema.as_mut().unwrap()["$defs"]["name"] =
            json!({"type": "string", "maxLength": -1});
        let error = provider
            .prepare_request(&mut req)
            .expect_err("negative maxLength must be refused");
        assert!(
            error.to_string().contains("response_schema is invalid"),
            "{error}"
        );
    }

    fn sample_stream_request() -> ChatRequest {
        ChatRequest {
            provider: "loopback".into(),
            model: "canary-model".into(),
            system: None,
            messages: vec![ChatMessage::text("user", "hello")],
            tools: vec![],
            response_schema: None,
            structured_output: StructuredOutputMode::Auto,
            temperature: None,
            top_p: None,
            max_tokens: 128,
            stop_sequences: vec![],
            seed: None,
            reasoning_effort: None,
            tool_choice: None,
            parallel_tool_calls: None,
            verbosity: None,
            stream: true,
            prompt_cache: PromptCache::Off,
            cache_write: CacheWritePolicy::Allow,
            cache_retention: None,
            provider_web_search: None,
        }
    }

    fn collect_text(receiver: &mut mpsc::Receiver<ChatStreamEvent>) -> (String, bool) {
        let mut text = String::new();
        let mut completed = false;
        while let Ok(event) = receiver.try_recv() {
            match event {
                ChatStreamEvent::TextDelta { text: delta } => text.push_str(&delta),
                ChatStreamEvent::Completed { .. } => completed = true,
            }
        }
        (text, completed)
    }

    #[tokio::test]
    async fn split_credential_across_chunks_never_publishes() {
        if env_process::isolated() {
            return;
        }
        // B04: the audit counterexample shape — canary split across text
        // deltas with per-chunk metadata that defeats metadata-mixed
        // windows. The published stream must never complete the canary,
        // and the call must fail instead of completing.
        // SAFETY: environment mutation is serialized with ENV_LOCK; unique variable name.
        // The guard below lives until the end of the test, so the matching
        // remove_var runs under the same held guard (re-acquiring here
        // would self-deadlock: the right side evaluates before the old
        // guard drops).
        let _guard = crate::ENV_LOCK.lock().await;
        // SAFETY: lock held.
        unsafe {
            std::env::set_var("TEST_LOOPBACK_CRED_SPLIT", CANARY);
        }
        let (base_url, server) = spawn_sse_stream(vec![
            chat_chunk("canary-", None),
            chat_chunk("credential-12345", Some("stop")),
        ]);
        let provider = loopback_provider(base_url, "TEST_LOOPBACK_CRED_SPLIT");
        let (events, mut receiver) = mpsc::channel(16);
        let result = provider
            .stream(sample_stream_request(), &mut events.into())
            .await;
        let (published, completed) = collect_text(&mut receiver);
        let _ = server.join();
        // Direct replies have no delta gate. Even independently clean blocks
        // must not assemble into the configured credential.
        let (base_url, server) = spawn_json_response(
            r#"{"content":[{"type":"text","text":"canary-"},{"type":"text","text":"credential-12345"}],"stop_reason":"end_turn","usage":{"input_tokens":8,"output_tokens":3}}"#,
        );
        let mut provider = loopback_anthropic_provider(base_url);
        provider.spec.api_key_env = Some("TEST_LOOPBACK_CRED_SPLIT".into());
        let mut request = sample_stream_request();
        request.stream = false;
        let direct = provider.complete(request).await;
        server.join().unwrap();
        // SAFETY: the start-of-test ENV_LOCK guard is still held.
        unsafe {
            std::env::remove_var("TEST_LOOPBACK_CRED_SPLIT");
        }
        let error = direct.expect_err("split credential must fail the direct response");
        assert_eq!(
            error.to_string(),
            "loopback provider response contained its configured credential"
        );
        assert_eq!(error.failed_usage.unwrap().output, 3);
        let error = result.expect_err("split credential must fail the stream");
        assert_eq!(
            error.to_string(),
            "loopback provider stream contained its configured credential"
        );
        assert!(
            !published.contains(CANARY),
            "published prefixes must never complete the credential, got: {published}"
        );
        assert!(!completed, "a refused stream must not report completion");
    }

    #[tokio::test]
    async fn auto_prompt_cache_without_provider_support_is_explicit_error() {
        // The registry row does not advertise prompt caching, so the
        // declared `auto` policy must fail instead of being dropped.
        let spec: ProviderSpec = serde_json::from_value(json!({
            "id": "no-cache",
            "api": "chat_completions",
            "base_url": "http://127.0.0.1:9",
        }))
        .expect("test provider spec should parse");
        let provider = HttpProvider::from_spec(spec, &policy::OperationalLimits::default());
        let mut request = sample_stream_request();
        request.stream = false;
        request.prompt_cache = PromptCache::Auto;
        let error = provider
            .complete(request)
            .await
            .expect_err("unsupported prompt_cache must fail");
        assert_eq!(
            error.to_string(),
            "no-cache provider does not support prompt caching"
        );
    }

    #[tokio::test]
    async fn clean_stream_publishes_in_full() {
        if env_process::isolated() {
            return;
        }
        // The gate must not disturb honest streams: every byte publishes
        // and the stream completes.
        // SAFETY: environment mutation is serialized with ENV_LOCK; unique variable name.
        // The guard below lives until the end of the test (see above).
        let _guard = crate::ENV_LOCK.lock().await;
        // SAFETY: lock held.
        unsafe {
            std::env::set_var("TEST_LOOPBACK_CRED_CLEAN", CANARY);
        }
        let (base_url, server) = spawn_sse_stream(vec![
            chat_chunk("hello, ", None),
            chat_chunk("world", Some("stop")),
        ]);
        let provider = loopback_provider(base_url, "TEST_LOOPBACK_CRED_CLEAN");
        let (events, mut receiver) = mpsc::channel(16);
        provider
            .stream(sample_stream_request(), &mut events.into())
            .await
            .expect("clean stream should succeed");
        let (published, completed) = collect_text(&mut receiver);
        let _ = server.join();
        // SAFETY: the start-of-test ENV_LOCK guard is still held.
        unsafe {
            std::env::remove_var("TEST_LOOPBACK_CRED_CLEAN");
        }
        assert_eq!(published, "hello, world");
        assert!(completed, "clean stream must report completion");
    }
}

#[cfg(test)]
mod stream_credential_tests {
    use super::*;

    #[test]
    fn escaped_credential_reflection_is_detected_after_decoding() {
        let key = "sk-secret-credential-12345";
        // The raw text never contains the key; only the decoded JSON does.
        let escaped = serde_json::from_str::<Value>(
            r#"{"text": "prefix \u0073k-secret-credential-12345 suffix"}"#,
        )
        .unwrap();
        assert!(json_contains_credential(&escaped, key, 0));
    }
}

#[cfg(test)]
mod env_process {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/test-support/environment.rs"
    ));
}
