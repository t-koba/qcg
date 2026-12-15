use crate::config::{is_env_name, is_provider_id};
use policy::is_loopback_host;
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchMethod {
    Get,
    Post,
}

fn default_search_method() -> SearchMethod {
    SearchMethod::Get
}

fn default_query_param() -> String {
    "q".into()
}

fn default_title_pointer() -> String {
    "/title".into()
}

fn default_url_pointer() -> String {
    "/url".into()
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchProviderSpec {
    pub id: String,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub endpoint_env: Option<String>,
    #[serde(default = "default_search_method")]
    pub method: SearchMethod,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub query: BTreeMap<String, String>,
    #[serde(default)]
    pub body: BTreeMap<String, Value>,
    #[serde(default = "default_query_param")]
    pub query_param: String,
    #[serde(default)]
    pub query_is_array: bool,
    #[serde(default)]
    pub limit_param: Option<String>,
    pub results_pointer: String,
    #[serde(default = "default_title_pointer")]
    pub title_pointer: String,
    #[serde(default = "default_url_pointer")]
    pub url_pointer: String,
    #[serde(default)]
    pub snippet_pointer: Option<String>,
    #[serde(default)]
    pub api_key_env: Option<String>,
    #[serde(default)]
    pub auth_header: Option<String>,
    #[serde(default)]
    pub auth_query_param: Option<String>,
    #[serde(default)]
    pub auth_prefix: String,
}

impl std::fmt::Debug for SearchProviderSpec {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SearchProviderSpec")
            .field("id", &self.id)
            .field("endpoint", &self.endpoint.as_ref().map(|_| "<configured>"))
            .field("endpoint_env", &self.endpoint_env)
            .field("method", &self.method)
            .field("header_names", &self.headers.keys().collect::<Vec<_>>())
            .field("query_names", &self.query.keys().collect::<Vec<_>>())
            .field("body_field_names", &self.body.keys().collect::<Vec<_>>())
            .field("query_param", &self.query_param)
            .field("query_is_array", &self.query_is_array)
            .field("limit_param", &self.limit_param)
            .field("results_pointer", &self.results_pointer)
            .field("title_pointer", &self.title_pointer)
            .field("url_pointer", &self.url_pointer)
            .field("snippet_pointer", &self.snippet_pointer)
            .field("api_key_env", &self.api_key_env)
            .field("auth_header", &self.auth_header)
            .field("auth_query_param", &self.auth_query_param)
            .field(
                "auth_prefix",
                &(!self.auth_prefix.is_empty()).then_some("<redacted>"),
            )
            .finish()
    }
}

impl SearchProviderSpec {
    pub(crate) fn validate(&self) -> Result<(), String> {
        let invalid = |message: &str| format!("search provider `{}` {message}", self.id);
        if !is_provider_id(&self.id) {
            return Err(format!(
                "search provider id `{}` must contain only lowercase ASCII letters, digits, `.`, `_`, or `-`",
                self.id
            ));
        }
        if self.endpoint.is_none() && self.endpoint_env.is_none() {
            return Err(invalid("must declare `endpoint` or `endpoint_env`"));
        }
        for (field, name) in [
            ("endpoint_env", self.endpoint_env.as_deref()),
            ("api_key_env", self.api_key_env.as_deref()),
        ] {
            if let Some(name) = name
                && !is_env_name(name)
            {
                return Err(invalid(&format!(
                    "has an invalid `{field}` environment variable name `{name}`"
                )));
            }
        }
        if let Some(endpoint) = self.endpoint.as_deref() {
            validate_endpoint(&self.id, endpoint, self.api_key_env.is_some())?;
        }
        validate_parameter_name(&self.id, "query_param", &self.query_param)?;
        if let Some(value) = self.limit_param.as_deref() {
            validate_parameter_name(&self.id, "limit_param", value)?;
        }
        if let Some(value) = self.auth_query_param.as_deref() {
            validate_parameter_name(&self.id, "auth_query_param", value)?;
            if self.query.contains_key(value) {
                return Err(invalid(&format!(
                    "static query must not override auth_query_param `{value}`"
                )));
            }
        }
        for name in self.query.keys() {
            validate_parameter_name(&self.id, "static query parameter", name)?;
        }
        if self.body.keys().any(String::is_empty) {
            return Err(invalid("body field names must not be empty"));
        }
        if self.method == SearchMethod::Get && (!self.body.is_empty() || self.query_is_array) {
            return Err(invalid(
                "may use `body` and `query_is_array` only with method = \"post\"",
            ));
        }
        let reserved = |name: &str| {
            if self.method == SearchMethod::Get {
                self.query.contains_key(name)
            } else {
                self.body.contains_key(name)
            }
        };
        let kind = if self.method == SearchMethod::Get {
            "query"
        } else {
            "body"
        };
        if reserved(&self.query_param) {
            return Err(invalid(&format!(
                "static {kind} must not override query_param `{}`",
                self.query_param
            )));
        }
        if self.limit_param.as_ref().is_some_and(|name| reserved(name)) {
            return Err(invalid(&format!(
                "static {kind} must not override limit_param"
            )));
        }
        if self
            .limit_param
            .as_ref()
            .is_some_and(|name| name == &self.query_param)
        {
            return Err(invalid("limit_param must differ from query_param"));
        }
        if self.auth_query_param.as_ref().is_some_and(|name| {
            name == &self.query_param || self.limit_param.as_ref() == Some(name)
        }) {
            return Err(invalid(
                "auth_query_param must differ from query_param and limit_param",
            ));
        }
        for (header, value) in &self.headers {
            if reqwest::header::HeaderName::from_bytes(header.as_bytes()).is_err()
                || value.contains(['\r', '\n'])
            {
                return Err(invalid(&format!(
                    "has an invalid static HTTP header `{header}`"
                )));
            }
            if self
                .auth_header
                .as_deref()
                .is_some_and(|auth| auth.eq_ignore_ascii_case(header))
            {
                return Err(invalid(&format!(
                    "static headers must not override auth_header `{header}`"
                )));
            }
        }
        match (
            self.api_key_env.as_deref(),
            self.auth_header.as_deref(),
            self.auth_query_param.as_deref(),
        ) {
            (None, None, None) if self.auth_prefix.is_empty() => {}
            (Some(_), Some(header), None) => {
                if reqwest::header::HeaderName::from_bytes(header.as_bytes()).is_err() {
                    return Err(invalid(&format!("has an invalid auth_header `{header}`")));
                }
                if self.auth_prefix.contains(['\r', '\n']) {
                    return Err(invalid("auth_prefix must not contain a line break"));
                }
            }
            (Some(_), None, Some(_)) if self.auth_prefix.is_empty() => {}
            _ => {
                return Err(invalid(
                    "must pair api_key_env with exactly one of auth_header or auth_query_param",
                ));
            }
        }
        for (field, value) in [
            ("results_pointer", self.results_pointer.as_str()),
            ("title_pointer", self.title_pointer.as_str()),
            ("url_pointer", self.url_pointer.as_str()),
        ] {
            validate_json_pointer(&self.id, field, value)?;
        }
        if let Some(value) = self.snippet_pointer.as_deref() {
            validate_json_pointer(&self.id, "snippet_pointer", value)?;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct SearchProfile {
    pub id: String,
    pub endpoint: Option<Url>,
    pub method: SearchMethod,
    pub headers: BTreeMap<String, String>,
    pub query: BTreeMap<String, String>,
    pub body: BTreeMap<String, Value>,
    pub query_param: String,
    pub query_is_array: bool,
    pub limit_param: Option<String>,
    pub results_pointer: String,
    pub title_pointer: String,
    pub url_pointer: String,
    pub snippet_pointer: Option<String>,
    credential_env: Option<String>,
    pub auth_header: Option<String>,
    pub auth_query_param: Option<String>,
    pub auth_prefix: String,
    config_errors: Vec<String>,
}

impl std::fmt::Debug for SearchProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchProfile")
            .field("id", &self.id)
            .field("endpoint", &self.endpoint)
            .field("method", &self.method)
            .field("credential_env", &self.credential_env)
            .field("config_errors", &self.config_errors)
            .finish_non_exhaustive()
    }
}

impl SearchProfile {
    fn from_spec(spec: SearchProviderSpec) -> Self {
        let mut config_errors = Vec::new();
        let raw_endpoint = match spec.endpoint_env.as_deref() {
            Some(name) => match std::env::var(name) {
                Ok(value) => Some(value),
                Err(std::env::VarError::NotPresent) => spec.endpoint.clone(),
                Err(std::env::VarError::NotUnicode(_)) => {
                    config_errors.push(format!("environment variable `{name}` is not valid UTF-8"));
                    None
                }
            },
            None => spec.endpoint.clone(),
        };
        let endpoint = raw_endpoint.and_then(|raw| {
            validate_endpoint(&spec.id, &raw, spec.api_key_env.is_some())
                .map_err(|error| config_errors.push(error))
                .ok()
        });
        if endpoint.is_none() && config_errors.is_empty() {
            let source = spec.endpoint_env.as_deref().unwrap_or("endpoint");
            config_errors.push(format!("set `{source}` before running the generator"));
        }
        Self {
            id: spec.id,
            endpoint,
            method: spec.method,
            headers: spec.headers,
            query: spec.query,
            body: spec.body,
            query_param: spec.query_param,
            query_is_array: spec.query_is_array,
            limit_param: spec.limit_param,
            results_pointer: spec.results_pointer,
            title_pointer: spec.title_pointer,
            url_pointer: spec.url_pointer,
            snippet_pointer: spec.snippet_pointer,
            credential_env: spec.api_key_env,
            auth_header: spec.auth_header,
            auth_query_param: spec.auth_query_param,
            auth_prefix: spec.auth_prefix,
            config_errors,
        }
    }

    pub fn host(&self) -> Option<&str> {
        self.endpoint.as_ref().and_then(Url::host_str)
    }

    pub fn credential(&self) -> Result<Option<String>, String> {
        let Some(name) = self.credential_env.as_deref() else {
            return Ok(None);
        };
        match std::env::var(name) {
            Ok(value) if !value.is_empty() => Ok(Some(value)),
            Ok(_) | Err(_) => Err(format!("set `{name}` before running the generator")),
        }
    }

    pub fn configuration_error(&self) -> Option<String> {
        let mut errors = self.config_errors.clone();
        if let Some(error) = self.credential().err() {
            errors.push(error);
        }
        (!errors.is_empty()).then(|| errors.join("; "))
    }
}

#[derive(Debug, Clone)]
pub struct SearchRuntime {
    profiles: BTreeMap<String, SearchProfile>,
    default_provider: Option<String>,
    pub registry_present: bool,
}

impl SearchRuntime {
    pub fn unavailable() -> Self {
        Self {
            profiles: BTreeMap::new(),
            default_provider: None,
            registry_present: false,
        }
    }

    pub(crate) fn from_specs(
        default_provider: Option<String>,
        specs: Vec<SearchProviderSpec>,
    ) -> Self {
        let profiles = specs
            .into_iter()
            .map(SearchProfile::from_spec)
            .map(|profile| (profile.id.clone(), profile))
            .collect();
        Self {
            profiles,
            default_provider,
            registry_present: true,
        }
    }

    pub fn resolve(&self, requested: Option<&str>) -> Result<&SearchProfile, String> {
        let id = requested
            .filter(|value| !value.trim().is_empty())
            .or(self.default_provider.as_deref())
            .ok_or_else(|| {
                "web.search provider is required because no default search provider is configured"
                    .to_string()
            })?;
        let profile = self.profiles.get(id).ok_or_else(|| {
            let hint = if self.registry_present {
                "enable its row in providers.toml"
            } else {
                "no providers registry was found; pass --providers <PATH>, set PROVIDERS, or place providers.toml next to the binary"
            };
            format!("search provider `{id}` is not registered; {hint}")
        })?;
        profile.configuration_error().map_or(Ok(profile), Err)
    }

    pub fn default_provider(&self) -> Option<&str> {
        self.default_provider.as_deref()
    }

    pub fn provider_ids(&self) -> Vec<&str> {
        self.profiles.keys().map(String::as_str).collect()
    }

    pub fn credential_env_names(&self) -> Vec<String> {
        self.profiles
            .values()
            .filter_map(|profile| profile.credential_env.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }
}

fn validate_endpoint(id: &str, value: &str, credentialed: bool) -> Result<Url, String> {
    let url = Url::parse(value)
        .map_err(|error| format!("search provider `{id}` has an invalid endpoint: {error}"))?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.host_str().is_none()
    {
        return Err(format!(
            "search provider `{id}` endpoint must be an HTTP(S) URL without credentials, query, or fragment"
        ));
    }
    if credentialed && url.scheme() != "https" && !url.host_str().is_some_and(is_loopback_host) {
        return Err(format!(
            "search provider `{id}` requires HTTPS for a credentialed remote endpoint"
        ));
    }
    Ok(url)
}

fn validate_parameter_name(provider: &str, field: &str, value: &str) -> Result<(), String> {
    if value.is_empty()
        || value
            .bytes()
            .any(|byte| byte.is_ascii_control() || matches!(byte, b'&' | b'=' | b'#'))
    {
        return Err(format!(
            "search provider `{provider}` {field} must be a non-empty HTTP parameter name"
        ));
    }
    Ok(())
}

fn validate_json_pointer(provider: &str, field: &str, value: &str) -> Result<(), String> {
    if !value.starts_with('/')
        || value
            .split('~')
            .skip(1)
            .any(|suffix| !suffix.starts_with('0') && !suffix.starts_with('1'))
    {
        return Err(format!(
            "search provider `{provider}` {field} must be an RFC 6901 JSON Pointer"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_runtime(text: &str) -> Result<SearchRuntime, String> {
        let file = crate::ProvidersFile::parse(text)?;
        let default = file.default.and_then(|default| default.search);
        Ok(SearchRuntime::from_specs(default, file.search_provider))
    }

    #[test]
    fn search_provider_spec_debug_hides_configured_values() {
        let spec: SearchProviderSpec = toml::from_str(
            r#"
                id = "debug"
                endpoint = "https://search.example.test/search"
                method = "post"
                headers = { "X-Private-Token" = "debug-header-secret" }
                query = { tenant = "debug-query-secret" }
                body = { private_field = "debug-body-secret" }
                query_param = "query"
                results_pointer = "/results"
                api_key_env = "SEARCH_DEBUG_KEY"
                auth_header = "X-API-Key"
                auth_prefix = "debug-prefix-secret"
            "#,
        )
        .unwrap();
        spec.validate()
            .expect("valid search provider configuration");

        let debug = format!("{spec:?}");
        for secret in [
            "search.example.test",
            "debug-header-secret",
            "debug-query-secret",
            "debug-body-secret",
            "debug-prefix-secret",
        ] {
            assert!(!debug.contains(secret), "{debug}");
        }
        assert_eq!(spec.headers["X-Private-Token"], "debug-header-secret");
        assert_eq!(spec.query["tenant"], "debug-query-secret");
        assert_eq!(
            spec.body["private_field"],
            serde_json::json!("debug-body-secret")
        );
        assert_eq!(spec.auth_prefix, "debug-prefix-secret");
    }

    #[test]
    fn registry_resolves_default_and_keeps_credentials_out_of_debug() {
        if env_process::isolated() {
            return;
        }
        let env_name = format!("SEARCH_TEST_KEY_{}", std::process::id());
        // SAFETY: environment mutation is serialized with the crate ENV_LOCK.
        let _guard = crate::ENV_LOCK.blocking_lock();
        // SAFETY: lock held.
        unsafe { std::env::set_var(&env_name, "search-secret") };
        let runtime = parse_runtime(&format!(
            r#"
[default]
search = "tinyfish-api"

[[search_provider]]
id = "tinyfish-api"
endpoint = "https://api.search.tinyfish.ai"
query_param = "query"
results_pointer = "/results"
snippet_pointer = "/snippet"
api_key_env = "{env_name}"
auth_header = "X-API-Key"
"#
        ))
        .expect("registry should parse");
        let profile = runtime.resolve(None).expect("default should resolve");
        assert_eq!(profile.id, "tinyfish-api");
        assert!(!format!("{profile:?}").contains("search-secret"));
        unsafe { std::env::remove_var(&env_name) };
    }

    #[test]
    fn registry_supports_post_array_queries_and_static_body() {
        let runtime = parse_runtime(
            r#"
[[search_provider]]
id = "parallel-fast"
endpoint = "https://api.parallel.ai/v1/search"
method = "post"
query_param = "search_queries"
query_is_array = true
body = { mode = "fast" }
results_pointer = "/results"
url_pointer = "/url"
title_pointer = "/title"
snippet_pointer = "/excerpts"
"#,
        )
        .expect("registry should parse");
        let profile = runtime
            .resolve(Some("parallel-fast"))
            .expect("profile should resolve");
        assert_eq!(profile.method, SearchMethod::Post);
        assert!(profile.query_is_array);
        assert_eq!(profile.body["mode"], "fast");
    }

    #[test]
    fn registry_rejects_unsafe_or_ambiguous_authentication() {
        let error = parse_runtime(
            r#"
[[search_provider]]
id = "unsafe"
endpoint = "https://search.example.test"
results_pointer = "/results"
api_key_env = "SEARCH_KEY"
auth_header = "Authorization"
auth_query_param = "api_key"
"#,
        )
        .expect_err("ambiguous authentication should fail");
        assert!(
            error
                .to_string()
                .contains("must pair api_key_env with exactly one")
        );
    }

    #[test]
    fn registry_rejects_static_fields_that_override_runtime_inputs() {
        let error = parse_runtime(
            r#"
[[search_provider]]
id = "ambiguous"
endpoint = "https://search.example.test"
query_param = "q"
query = { q = "fixed" }
results_pointer = "/results"
"#,
        )
        .expect_err("static query must not override the model query");
        assert!(error.contains("must not override query_param"), "{error}");

        let error = parse_runtime(
            r#"
[[search_provider]]
id = "ambiguous"
endpoint = "https://search.example.test"
method = "post"
query_param = "query"
limit_param = "query"
results_pointer = "/results"
"#,
        )
        .expect_err("query and limit parameters must differ");
        assert!(error.contains("must differ from query_param"), "{error}");
    }

    #[test]
    fn missing_registry_has_actionable_guidance() {
        let error = SearchRuntime::unavailable()
            .resolve(Some("missing-search-provider"))
            .expect_err("missing registry should fail");
        assert!(error.contains("--providers"));
        assert!(error.contains("PROVIDERS"));
    }
}

#[cfg(test)]
mod env_process {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/test-support/environment.rs"
    ));
}
