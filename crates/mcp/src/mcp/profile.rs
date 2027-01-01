#[cfg(feature = "mcp-oauth")]
use crate::bounded_http::BoundedHttpClient;
#[cfg(feature = "mcp-oauth")]
use crate::http_egress::{check_ip_literal, client_builder};
#[cfg(feature = "mcp-oauth")]
use async_trait::async_trait;
#[cfg(feature = "mcp-oauth")]
use reqwest::redirect::Policy;
#[cfg(feature = "mcp-oauth")]
use rmcp::transport::auth::{
    AuthClient, AuthError, CredentialStore, InMemoryCredentialStore, OAuthHttpClient,
    OAuthHttpClientFuture, OAuthHttpRedirectPolicy, OAuthHttpRequest, OAuthState,
    StoredCredentials,
};
#[cfg(feature = "mcp-oauth")]
use std::collections::BTreeSet;
use std::io::{self, Write};
use std::sync::Arc;
#[cfg(feature = "mcp-oauth")]
use std::time::{Duration, Instant};
#[cfg(feature = "mcp-oauth")]
use tokio::sync::Mutex as AsyncMutex;
use url::Url;

use super::error::McpError;
use super::spec::McpServerSpec;
use super::transport::{McpAuth, McpTransport};
#[cfg(feature = "mcp-oauth")]
use super::validate::{auth_error, is_secure_remote_url, validate_oauth_operation_url};

#[cfg(feature = "mcp-oauth")]
const KEYRING_SERVICE: &str = "mcp.oauth";

#[derive(Clone)]
pub struct McpProfile {
    pub(crate) spec: Arc<McpServerSpec>,
    pub(crate) url: Option<Url>,
}

impl std::fmt::Debug for McpProfile {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("McpProfile")
            .field("spec", &self.spec)
            .field("url", &self.url.as_ref().map(|_| "<configured>"))
            .finish()
    }
}

impl McpProfile {
    /// Bind private handles to the actual HTTP endpoint and static identity,
    /// not just a registry alias which can be repointed between processes.
    pub(crate) fn task_recipient_scope(&self, credential: &CredentialGuard) -> Option<[u8; 32]> {
        use sha2::{Digest, Sha256};

        let credentials = match credential {
            CredentialGuard::None => &[][..],
            CredentialGuard::Static(values) => values.as_slice(),
            #[cfg(test)]
            CredentialGuard::DelayForTest { .. } => return None,
            #[cfg(feature = "mcp-oauth")]
            CredentialGuard::OAuth(_) => return None,
        };
        let identity = serde_json::to_vec(&(
            self.id(),
            self.url.as_ref()?.as_str(),
            &self.spec.headers,
            self.auth_name(),
            &self.spec.auth_header,
            &self.spec.auth_prefix,
            credentials,
        ))
        .ok()?;
        Some(Sha256::digest(identity).into())
    }

    pub fn id(&self) -> &str {
        &self.spec.id
    }

    pub fn transport(&self) -> McpTransport {
        self.spec.transport
    }

    pub fn transport_name(&self) -> &'static str {
        match self.spec.transport {
            McpTransport::StreamableHttp => "streamable_http",
            McpTransport::Stdio => "stdio",
        }
    }

    pub fn auth_name(&self) -> &'static str {
        match self.spec.auth {
            McpAuth::None => "none",
            McpAuth::Bearer => "bearer",
            McpAuth::Header => "header",
            McpAuth::Oauth => "oauth",
        }
    }

    pub fn allowed_hosts(&self) -> &[String] {
        &self.spec.allowed_hosts
    }

    pub fn allowed_destinations(&self) -> &[String] {
        &self.spec.allowed_destinations
    }

    /// Remote tool names the operator has verified cannot fetch URLs or hosts.
    /// Empty by default, so every undeclared tool stays fail-closed.
    pub fn non_network_tools(&self) -> &[String] {
        &self.spec.non_network_tools
    }

    /// Operator destination decider argv for this server, if configured.
    /// `None` (default) keeps the static ceiling exactly.
    pub fn destination_decider(&self) -> Option<&[String]> {
        (!self.spec.destination_decider.is_empty())
            .then_some(self.spec.destination_decider.as_slice())
    }

    /// Bound for one decider invocation (documented default when unset).
    pub fn destination_decider_timeout_seconds(&self) -> u64 {
        policy::effective_decider_timeout_seconds(self.spec.destination_decider_timeout_seconds)
    }

    pub fn command(&self) -> &[String] {
        &self.spec.command
    }

    pub fn timeout_seconds(&self) -> u64 {
        self.spec.timeout_seconds
    }

    pub fn max_response_bytes(&self) -> usize {
        self.spec.max_response_bytes
    }

    /// Writes compact JSON tool arguments, stopping at the profile's byte limit.
    /// Use a sink to check the size without retaining a second copy of the arguments.
    pub fn write_tool_arguments(
        &self,
        arguments: &serde_json::Value,
        output: impl Write,
    ) -> Result<(), McpError> {
        struct BoundedOutput<W> {
            inner: W,
            remaining: usize,
        }

        impl<W: Write> Write for BoundedOutput<W> {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                if bytes.len() > self.remaining {
                    return Err(io::ErrorKind::FileTooLarge.into());
                }
                let written = self.inner.write(bytes)?;
                self.remaining -= written;
                Ok(written)
            }

            fn flush(&mut self) -> io::Result<()> {
                self.inner.flush()
            }
        }

        let limit = self.max_response_bytes();
        serde_json::to_writer(
            BoundedOutput {
                inner: output,
                remaining: limit,
            },
            arguments,
        )
        .map_err(|error| {
            if error.io_error_kind() == Some(io::ErrorKind::FileTooLarge) {
                McpError::Configuration(format!(
                    "MCP tool arguments exceed MCP profile limit of {limit} bytes"
                ))
            } else {
                McpError::Configuration("could not encode MCP tool arguments".into())
            }
        })
    }

    pub fn credential_env_names(&self) -> Vec<String> {
        let mut names = self.spec.env_from.values().cloned().collect::<Vec<_>>();
        names.extend(self.spec.credential_env.iter().cloned());
        names.extend(self.spec.oauth_client_id_env.iter().cloned());
        names.extend(self.spec.oauth_client_secret_env.iter().cloned());
        names.sort();
        names.dedup();
        names
    }
}

#[cfg(feature = "mcp-oauth")]
#[derive(Clone)]
pub(crate) enum ProfileCredentialStore {
    Keyring(KeyringCredentialStore),
    Memory(InMemoryCredentialStore),
    #[cfg(test)]
    PendingForTest,
    #[cfg(test)]
    DelayedClearForTest {
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        completed: Arc<tokio::sync::Notify>,
    },
    #[cfg(test)]
    DelayedSaveForTest {
        backing: InMemoryCredentialStore,
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    },
}

#[cfg(feature = "mcp-oauth")]
#[derive(Clone)]
pub(crate) struct AuthorizationSessionCredentialStore {
    persistent: ProfileCredentialStore,
    issuer: Option<String>,
    // Outer `Option` marks the pending preloaded read; inner `Option` is its value.
    initial_credentials: Arc<AsyncMutex<Option<Option<StoredCredentials>>>>,
    volatile: Arc<AsyncMutex<Option<StoredCredentials>>>,
}

#[cfg(feature = "mcp-oauth")]
impl AuthorizationSessionCredentialStore {
    #[cfg(test)]
    pub(crate) fn new(persistent: ProfileCredentialStore, issuer: Option<String>) -> Self {
        Self {
            persistent,
            issuer,
            initial_credentials: Arc::new(AsyncMutex::new(None)),
            volatile: Arc::new(AsyncMutex::new(None)),
        }
    }

    pub(crate) fn with_initial_credentials(
        persistent: ProfileCredentialStore,
        issuer: Option<String>,
        initial_credentials: Option<StoredCredentials>,
    ) -> Self {
        Self {
            persistent,
            issuer,
            initial_credentials: Arc::new(AsyncMutex::new(Some(initial_credentials))),
            volatile: Arc::new(AsyncMutex::new(None)),
        }
    }
}

#[derive(Clone)]
pub(crate) enum CredentialGuard {
    None,
    Static(Vec<String>),
    #[cfg(test)]
    DelayForTest {
        delay: std::time::Duration,
        lookups: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    },
    #[cfg(feature = "mcp-oauth")]
    OAuth(AuthClient<BoundedHttpClient>),
}

impl std::fmt::Debug for CredentialGuard {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::None => "CredentialGuard::None",
            Self::Static(_) => "CredentialGuard::Static(<redacted>)",
            #[cfg(test)]
            Self::DelayForTest { .. } => "CredentialGuard::DelayForTest(<redacted>)",
            #[cfg(feature = "mcp-oauth")]
            Self::OAuth(_) => "CredentialGuard::OAuth(<redacted>)",
        })
    }
}

impl CredentialGuard {
    pub(crate) async fn values(&self) -> Result<Vec<String>, McpError> {
        match self {
            Self::None => Ok(Vec::new()),
            Self::Static(values) => Ok(values.clone()),
            #[cfg(test)]
            Self::DelayForTest { delay, lookups } => {
                lookups.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tokio::time::sleep(*delay).await;
                Ok(Vec::new())
            }
            #[cfg(feature = "mcp-oauth")]
            Self::OAuth(client) => client
                .get_access_token()
                .await
                .map(|value| vec![value])
                .map_err(auth_error),
        }
    }
}
#[cfg(feature = "mcp-oauth")]
#[async_trait]
impl CredentialStore for ProfileCredentialStore {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        let credentials = match self {
            Self::Keyring(store) => store.load().await?,
            Self::Memory(store) => store.load().await?,
            #[cfg(test)]
            Self::PendingForTest => std::future::pending::<Option<StoredCredentials>>().await,
            #[cfg(test)]
            Self::DelayedClearForTest { .. } => None,
            #[cfg(test)]
            Self::DelayedSaveForTest { backing, .. } => backing.load().await?,
        };
        if credentials
            .as_ref()
            .is_some_and(|credentials| credentials.issuer.is_none())
        {
            // Never hand legacy, issuerless credentials to the SDK. Returning
            // them as absent avoids a read-then-delete race with a newer save.
            return Ok(None);
        }
        Ok(credentials)
    }

    async fn save(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        if credentials.issuer.is_none() {
            return Err(AuthError::CredentialStoreError(
                "refusing to store MCP OAuth credentials without an authorization-server issuer"
                    .into(),
            ));
        }
        match self {
            Self::Keyring(store) => store.save(credentials).await,
            Self::Memory(store) => store.save(credentials).await,
            #[cfg(test)]
            Self::PendingForTest => Err(AuthError::CredentialStoreError(
                "pending test store cannot save credentials".into(),
            )),
            #[cfg(test)]
            Self::DelayedClearForTest { .. } => Err(AuthError::CredentialStoreError(
                "delayed clear test store cannot save credentials".into(),
            )),
            #[cfg(test)]
            Self::DelayedSaveForTest {
                backing,
                started,
                release,
            } => {
                started.notify_one();
                release.notified().await;
                backing.save(credentials).await
            }
        }
    }

    async fn clear(&self) -> Result<(), AuthError> {
        match self {
            Self::Keyring(store) => store.clear().await,
            Self::Memory(store) => store.clear().await,
            #[cfg(test)]
            Self::PendingForTest => Ok(()),
            #[cfg(test)]
            Self::DelayedSaveForTest { backing, .. } => backing.clear().await,
            #[cfg(test)]
            Self::DelayedClearForTest {
                started,
                release,
                completed,
            } => {
                started.notify_one();
                release.notified().await;
                completed.notify_one();
                Ok(())
            }
        }
    }
}

#[cfg(feature = "mcp-oauth")]
#[async_trait]
impl CredentialStore for AuthorizationSessionCredentialStore {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        if let Some(credentials) = self.volatile.lock().await.clone() {
            return Ok(Some(credentials));
        }
        let initial_credentials = self.initial_credentials.lock().await.take();
        let credentials = match initial_credentials {
            Some(credentials) => credentials,
            None => self.persistent.load().await?,
        };
        if credentials.as_ref().is_some_and(|credentials| {
            credentials.token_response.is_some()
                && !matches!(
                    (self.issuer.as_deref(), credentials.issuer.as_deref()),
                    (Some(current), Some(saved)) if current == saved
                )
        }) {
            // Do not let the SDK clear a mismatched snapshot; the store may already
            // contain a newer token saved by another runtime.
            return Ok(None);
        }
        Ok(credentials)
    }

    async fn save(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        if credentials.token_response.is_some() {
            match (self.issuer.as_deref(), credentials.issuer.as_deref()) {
                (Some(current), Some(saved)) if current == saved => {
                    return self.persistent.save(credentials).await;
                }
                (Some(_), Some(_)) => {
                    return Err(AuthError::CredentialStoreError(
                        "refusing to store MCP OAuth credentials for a mismatched authorization-server issuer".into(),
                    ));
                }
                (None, _) => {
                    // With no validated issuer, the SDK may record the token endpoint
                    // as a fallback identity. Keep that token session-local; never
                    // write it to persistent storage.
                    *self.volatile.lock().await = Some(credentials);
                    return Ok(());
                }
                _ => {
                    return Err(AuthError::CredentialStoreError(
                        "refusing to store MCP OAuth credentials when the authorization-server issuer is missing or unknown".into(),
                    ));
                }
            }
        }
        self.persistent.save(credentials).await
    }

    async fn clear(&self) -> Result<(), AuthError> {
        *self.volatile.lock().await = None;
        self.persistent.clear().await
    }
}

#[cfg(feature = "mcp-oauth")]
#[derive(Debug, Clone)]
pub(crate) struct KeyringCredentialStore {
    account: String,
}
#[cfg(feature = "mcp-oauth")]
impl KeyringCredentialStore {
    pub(crate) fn new(account: impl Into<String>) -> Self {
        Self {
            account: account.into(),
        }
    }
}
#[cfg(feature = "mcp-oauth")]
pub(crate) fn keyring_store_error(
    context: &'static str,
    error: credential_store::Error,
) -> AuthError {
    // Keyring errors carry no tokens; keep the prefix stable for `auth_error`.
    AuthError::CredentialStoreError(format!(
        "OS keyring unavailable ({context}): {error}; authorize from the loopback Connections panel on a host with an unlocked OS keyring, or set oauth_store=\"memory\" for ephemeral process-local credentials"
    ))
}
#[cfg(feature = "mcp-oauth")]
pub(crate) fn decode_load_result(
    secret: Result<Vec<u8>, credential_store::Error>,
) -> Result<Option<StoredCredentials>, AuthError> {
    match secret {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|error| AuthError::InternalError(error.to_string())),
        Err(credential_store::Error::NoEntry) => Ok(None),
        Err(error) => Err(keyring_store_error("load", error)),
    }
}
#[cfg(feature = "mcp-oauth")]
pub(crate) fn decode_clear_result(
    result: Result<(), credential_store::Error>,
) -> Result<(), AuthError> {
    match result {
        Ok(()) | Err(credential_store::Error::NoEntry) => Ok(()),
        Err(error) => Err(keyring_store_error("clear", error)),
    }
}
#[cfg(feature = "mcp-oauth")]
#[async_trait]
impl CredentialStore for KeyringCredentialStore {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        let account = self.account.clone();
        tokio::task::spawn_blocking(move || {
            let entry = credential_store::Entry::new(KEYRING_SERVICE, &account)
                .map_err(|error| keyring_store_error("open", error))?;
            decode_load_result(entry.get_secret())
        })
        .await
        .map_err(|error| AuthError::InternalError(error.to_string()))?
    }
    async fn save(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        let account = self.account.clone();
        let secret = serde_json::to_vec(&credentials)
            .map_err(|error| AuthError::InternalError(error.to_string()))?;
        tokio::task::spawn_blocking(move || {
            credential_store::Entry::new(KEYRING_SERVICE, &account)
                .and_then(|entry| entry.set_secret(&secret))
                .map_err(|error| keyring_store_error("save", error))
        })
        .await
        .map_err(|error| AuthError::InternalError(error.to_string()))?
    }
    async fn clear(&self) -> Result<(), AuthError> {
        let account = self.account.clone();
        tokio::task::spawn_blocking(move || {
            let entry = credential_store::Entry::new(KEYRING_SERVICE, &account)
                .map_err(|error| keyring_store_error("open", error))?;
            decode_clear_result(entry.delete_credential())
        })
        .await
        .map_err(|error| AuthError::InternalError(error.to_string()))?
    }
}
#[cfg(feature = "mcp-oauth")]
pub(crate) struct PendingAuthorization {
    pub(crate) server_id: String,
    pub(crate) state: OAuthState,
    pub(crate) expires_at: Instant,
}
#[cfg(feature = "mcp-oauth")]
#[derive(Debug)]
pub(crate) struct AllowedOAuthHttpClient {
    client: reqwest::Client,
    stop_client: reqwest::Client,
    allowed_hosts: BTreeSet<String>,
    max_response_bytes: usize,
    deny_private_ips: bool,
}

#[cfg(feature = "mcp-oauth")]
impl AllowedOAuthHttpClient {
    pub(crate) fn new(profile: &McpProfile) -> Result<Self, McpError> {
        Self::with_builder(profile, || {
            client_builder(profile.spec.timeout_seconds, profile.spec.deny_private_ips)
        })
    }

    fn with_builder(
        profile: &McpProfile,
        builder: impl Fn() -> reqwest::ClientBuilder,
    ) -> Result<Self, McpError> {
        let allowed_hosts = profile
            .spec
            .allowed_hosts
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        let redirect_hosts = allowed_hosts.clone();
        let deny_private_ips = profile.spec.deny_private_ips;
        let client = builder()
            .redirect(Policy::custom(move |attempt| {
                if attempt.previous().len() >= 5 {
                    return attempt.stop();
                }
                let previous_host = attempt.previous().last().and_then(|url| url.host_str());
                match attempt.url().host_str() {
                    Some(host)
                        if redirect_hosts.contains(host)
                            && previous_host == Some(host)
                            && attempt
                                .previous()
                                .last()
                                .is_some_and(|url| url.scheme() == attempt.url().scheme()) =>
                    {
                        if deny_private_ips && let Err(error) = check_ip_literal(attempt.url()) {
                            return attempt.error(error);
                        }
                        attempt.follow()
                    }
                    _ => attempt.stop(),
                }
            }))
            .build()
            .map_err(|error| McpError::Configuration(error.to_string()))?;
        let stop_client = builder()
            .redirect(Policy::none())
            .build()
            .map_err(|error| McpError::Configuration(error.to_string()))?;
        Ok(Self {
            client,
            stop_client,
            allowed_hosts,
            max_response_bytes: profile.spec.max_response_bytes,
            deny_private_ips,
        })
    }

    async fn execute_request(
        &self,
        request: oauth2::HttpRequest,
        redirect_policy: OAuthHttpRedirectPolicy,
        timeout: Option<Duration>,
    ) -> Result<oauth2::HttpResponse, rmcp::transport::auth::OAuthHttpClientError> {
        let url = Url::parse(&request.uri().to_string())?;
        validate_oauth_operation_url(&url)?;
        let host = url
            .host_str()
            .ok_or_else(|| "OAuth request URL omitted a host".to_string())?;
        if !self.allowed_hosts.contains(host) {
            return Err(format!("OAuth request host `{host}` is not allowed").into());
        }
        if !is_secure_remote_url(&url) {
            return Err("OAuth request URL must use HTTPS, or HTTP on loopback".into());
        }
        if self.deny_private_ips {
            check_ip_literal(&url)?;
        }
        let mut request = reqwest::Request::try_from(request)?;
        if let Some(timeout) = timeout {
            *request.timeout_mut() = Some(timeout);
        }
        let stop = redirect_policy == OAuthHttpRedirectPolicy::Stop;
        let client = if stop {
            &self.stop_client
        } else {
            &self.client
        };
        let response = client.execute(request).await?;
        validate_oauth_operation_url(response.url())?;
        if !stop {
            if let Some(host) = response.url().host_str()
                && !self.allowed_hosts.contains(host)
            {
                return Err(format!("OAuth redirect host `{host}` is not allowed").into());
            }
            if !is_secure_remote_url(response.url()) {
                return Err("OAuth redirect URL must use HTTPS, or HTTP on loopback".into());
            }
        }
        bounded_oauth_response(response, self.max_response_bytes).await
    }
}

#[cfg(feature = "mcp-oauth")]
impl OAuthHttpClient for AllowedOAuthHttpClient {
    fn execute(&self, operation: OAuthHttpRequest) -> OAuthHttpClientFuture<'_> {
        Box::pin(async move {
            let OAuthHttpRequest {
                request,
                redirect_policy,
                timeout,
                ..
            } = operation;
            self.execute_request(request, redirect_policy, timeout)
                .await
        })
    }
}

#[cfg(feature = "mcp-oauth")]
async fn bounded_oauth_response(
    response: reqwest::Response,
    max_response_bytes: usize,
) -> Result<oauth2::HttpResponse, rmcp::transport::auth::OAuthHttpClientError> {
    use futures_util::StreamExt as _;

    let mut builder = oauth2::http::Response::builder()
        .status(response.status())
        .version(response.version());
    for (name, value) in response.headers() {
        builder = builder.header(name, value);
    }
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if chunk.len() > max_response_bytes.saturating_sub(body.len()) {
            return Err(format!("OAuth response exceeded {max_response_bytes} bytes").into());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(builder.body(body)?)
}

#[cfg(all(test, feature = "mcp-oauth"))]
mod credential_tests;
#[cfg(all(test, feature = "mcp-oauth"))]
mod egress_tests;
