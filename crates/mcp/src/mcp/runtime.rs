#[cfg(feature = "mcp-oauth")]
use crate::bounded_http::BoundedHttpClient;
use crate::bounded_stdio::BoundedChildTransport;
use rmcp::ClientHandler;
use rmcp::model::{
    ClientCapabilities, ClientConfig, ElicitationCapability, FormElicitationCapability,
    Implementation, ProtocolVersion, TASKS_EXTENSION_ID, UrlElicitationCapability,
};
use rmcp::service::{NotificationContext, RoleClient};
use rmcp::transport::StreamableHttpClientTransport;
#[cfg(feature = "mcp-oauth")]
use rmcp::transport::auth::{
    AuthClient, AuthError, AuthorizationManager, AuthorizationRequest, AuthorizationSession,
    CredentialStore, InMemoryCredentialStore, OAuthState,
};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use std::collections::{BTreeMap, BTreeSet, HashMap};
#[cfg(feature = "test-probe")]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
#[cfg(feature = "mcp-oauth")]
use std::time::Instant;
use tokio::sync::{Mutex, watch};
use tokio_util::sync::CancellationToken;
#[cfg(feature = "mcp-oauth")]
use url::Url;

use super::access::{McpAccess, McpCommandIsolation, mcp_container_backend};
use super::error::{McpError, McpTaskHandle, TaskSessionOrigin};
#[cfg(feature = "mcp-oauth")]
use super::profile::{
    AllowedOAuthHttpClient, AuthorizationSessionCredentialStore, KeyringCredentialStore,
    PendingAuthorization, ProfileCredentialStore,
};
use super::profile::{CredentialGuard, McpProfile};
use super::public::{is_reserved_public_id, shipped_public_profiles, validate_public_spec};
use super::session::{
    McpSession, TASK_CANCEL_TIMEOUT, deadline_after, mcp_http_client, wait_for_deadline,
};
use super::spec::McpServerSpec;
#[cfg(feature = "mcp-oauth")]
use super::transport::OAuthCredentialStore;
use super::transport::{McpAuth, McpLifecycle, McpTransport};
#[cfg(feature = "mcp-oauth")]
use super::validate::{auth_error, is_secure_remote_url, validate_redirect_uri};
use super::validate::{forbidden_process_env_name, required_env};

pub(crate) struct McpClient {
    lifecycle: McpLifecycle,
    pub(super) tool_list_changes: OnceLock<watch::Sender<Option<u64>>>,
}

impl McpClient {
    pub(crate) fn new(lifecycle: McpLifecycle) -> Self {
        Self {
            lifecycle,
            tool_list_changes: OnceLock::new(),
        }
    }
}

#[cfg(not(feature = "mcp-oauth"))]
fn oauth_feature_error(server_id: &str) -> McpError {
    McpError::Configuration(format!(
        "MCP server `{server_id}` uses OAuth, which requires the `mcp-oauth` cargo feature"
    ))
}

#[cfg(feature = "mcp-oauth")]
fn oauth_callback_state(callback_url: &str) -> Result<String, McpError> {
    let callback =
        Url::parse(callback_url).map_err(|error| McpError::Authorization(error.to_string()))?;
    callback
        .query_pairs()
        .find_map(|(name, value)| (name == "state").then(|| value.into_owned()))
        .ok_or_else(|| McpError::Authorization("OAuth callback omitted state".into()))
}

/// Static failure class for a best-effort paused-task cancel diagnostic.
/// Only the class is reported, never the error message: messages can reflect
/// the private task handle, credentials, or endpoint details.
fn cancel_failure_kind(error: &McpError) -> &'static str {
    match error {
        McpError::Configuration(_) => "configuration",
        McpError::AuthorizationRequired { .. } => "authorization_required",
        McpError::Authorization(_) => "authorization",
        McpError::Transport(_) | McpError::TransportDiagnostic { .. } => "transport",
        McpError::RemoteError { .. } => "remote",
        McpError::ProtocolIncompatible { .. } => "protocol",
        McpError::ToolFailed { .. } => "tool",
        McpError::ToolListChanged => "tool_list_changed",
        McpError::TaskFailed => "task",
        McpError::TaskUnrecoverable => "task_unrecoverable",
        McpError::TimedOut { .. } => "timeout",
        McpError::Canceled => "canceled",
    }
}

fn cancel_error_cause(error: &McpError) -> String {
    let cause = error
        .diagnostic_detail()
        .map(str::to_owned)
        .unwrap_or_else(|| error.to_string());
    policy::sanitize_diagnostic_value(&cause)
}

pub(super) fn signal_tool_list_changed(changes: &watch::Sender<Option<u64>>) {
    changes.send_modify(|revision| *revision = revision.map(|value| value.wrapping_add(1)));
}

impl ClientHandler for McpClient {
    async fn on_tool_list_changed(&self, context: NotificationContext<RoleClient>) {
        if let Some(changes) = self.tool_list_changes.get()
            && context
                .peer
                .peer_info()
                .is_some_and(|info| info.protocol_version < ProtocolVersion::V_2026_07_28)
        {
            signal_tool_list_changed(changes);
        }
    }

    fn get_info(&self) -> ClientConfig {
        let mut capabilities = ClientCapabilities::default();
        capabilities.extensions = Some(BTreeMap::from([(
            TASKS_EXTENSION_ID.to_string(),
            Default::default(),
        )]));
        // URL elicitation rides the modern Discover/MRTR `input_required`
        // path only; legacy `initialize` keeps its prior (no-elicitation)
        // advertisement. Modern clients support both form and URL because
        // qcg implements both modes on that lifecycle.
        capabilities.elicitation = match self.lifecycle {
            McpLifecycle::Discover => Some(
                ElicitationCapability::new()
                    .with_form(FormElicitationCapability::new().with_schema_validation(true))
                    .with_url(UrlElicitationCapability::new()),
            ),
            McpLifecycle::Initialize => None,
        };
        ClientConfig::new(
            capabilities,
            Implementation::new(policy::default_service_name(), env!("CARGO_PKG_VERSION")),
        )
    }
}

struct McpRuntimeInner {
    profiles: BTreeMap<String, McpProfile>,
    #[cfg(feature = "mcp-oauth")]
    stores: BTreeMap<String, ProfileCredentialStore>,
    #[cfg(feature = "mcp-oauth")]
    authorized_clients: Mutex<HashMap<String, AuthClient<BoundedHttpClient>>>,
    #[cfg(feature = "mcp-oauth")]
    pending: Mutex<HashMap<String, PendingAuthorization>>,
    active_sessions: BTreeMap<String, Arc<AtomicUsize>>,
    lifecycle_gates: BTreeMap<String, Arc<Mutex<()>>>,
    #[cfg(feature = "test-probe")]
    force_session_bound_task_handles_for_test: AtomicBool,
}

#[derive(Clone)]
pub struct McpRuntime {
    container_timeouts: policy::ContainerTimeouts,
    inner: Arc<McpRuntimeInner>,
}

/// An OAuth session that is not visible to callbacks until its response is ready.
pub struct PreparedAuthorization {
    authorization_url: String,
    #[cfg(feature = "mcp-oauth")]
    csrf: String,
    #[cfg(feature = "mcp-oauth")]
    pending: PendingAuthorization,
    #[cfg(feature = "mcp-oauth")]
    inner: Arc<McpRuntimeInner>,
    #[cfg(feature = "mcp-oauth")]
    _lifecycle: tokio::sync::OwnedMutexGuard<()>,
}

impl PreparedAuthorization {
    pub fn authorization_url(&self) -> &str {
        &self.authorization_url
    }

    /// Build the response before publishing the pending session. An error
    /// leaves any existing authorization flow untouched.
    pub async fn commit_with<T, E>(
        self,
        prepare_response: impl FnOnce(&str) -> Result<T, E>,
    ) -> Result<T, E> {
        let response = prepare_response(&self.authorization_url)?;
        #[cfg(feature = "mcp-oauth")]
        self.commit_pending().await;
        Ok(response)
    }

    #[cfg(feature = "mcp-oauth")]
    async fn commit_pending(self) {
        let Self {
            csrf,
            pending: authorization,
            inner,
            _lifecycle: lifecycle,
            ..
        } = self;
        let mut pending = inner.pending.lock().await;
        let now = Instant::now();
        pending.retain(|_, value| {
            value.expires_at > now && value.server_id != authorization.server_id
        });
        pending.insert(csrf, authorization);
        drop(pending);
        drop(lifecycle);
    }
}

// A failed setup returns the reservation; a live session owns it until
// its transport is released, including when task cancellation defers drop.
pub(super) struct ActiveSessionReservation(Arc<AtomicUsize>);

impl ActiveSessionReservation {
    fn acquire(counter: Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self(counter)
    }
}

impl Drop for ActiveSessionReservation {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl std::fmt::Debug for McpRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("McpRuntime")
            .field("profiles", &self.inner.profiles.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl McpRuntime {
    pub fn with_container_timeouts(mut self, timeouts: policy::ContainerTimeouts) -> Self {
        self.container_timeouts = timeouts;
        self
    }

    pub fn unavailable() -> Self {
        Self::from_specs(Vec::new()).expect("empty MCP registry is valid")
    }

    /// Registry containing the shipped anonymous public MCP profiles. Used
    /// when no providers registry was resolved; their rows come from the
    /// shipped configuration embedded at build time.
    pub fn public_defaults() -> Self {
        Self::from_specs(shipped_public_profiles().to_vec())
            .expect("shipped public MCP profiles are valid")
    }

    /// Builds a runtime from a providers registry. `public` is the trusted
    /// resolved public-profile table; absent means use the shipped defaults.
    /// Reserved ids may only be configured there, never as regular
    /// `mcp_server` rows.
    pub fn from_config(
        public: Option<Vec<McpServerSpec>>,
        mut regular: Vec<McpServerSpec>,
    ) -> Result<Self, String> {
        let mut public = match public {
            Some(specs) => specs,
            None => shipped_public_profiles().to_vec(),
        };
        for spec in &mut public {
            spec.mark_operator_registry();
            validate_public_spec(spec)?;
        }
        for spec in &mut regular {
            // Rows passed to this constructor come from the providers
            // registry, so their process environment is operator policy.
            spec.mark_operator_registry();
            if is_reserved_public_id(&spec.id) {
                return Err(format!(
                    "MCP server id `{}` is reserved for a public profile; configure it in `public_mcp_server`",
                    spec.id
                ));
            }
        }
        regular.extend(public);
        Self::from_specs(regular)
    }

    pub fn from_specs(specs: Vec<McpServerSpec>) -> Result<Self, String> {
        let mut profiles = BTreeMap::new();
        #[cfg(feature = "mcp-oauth")]
        let mut stores = BTreeMap::new();
        let mut active_sessions = BTreeMap::new();
        let mut lifecycle_gates = BTreeMap::new();
        for spec in specs {
            let url = spec.validate_with_url()?;
            let id = spec.id.clone();
            if profiles.contains_key(&id) {
                return Err(format!("duplicate MCP server id `{id}`"));
            }
            #[cfg(not(feature = "mcp-oauth"))]
            if spec.auth == McpAuth::Oauth {
                return Err(format!(
                    "MCP server `{id}` uses OAuth, which requires the `mcp-oauth` cargo feature"
                ));
            }
            #[cfg(feature = "mcp-oauth")]
            let keyring_account = match spec.url.as_deref() {
                Some(url) => format!("{}@{url}", spec.id),
                None => spec.id.clone(),
            };
            #[cfg(feature = "mcp-oauth")]
            let store = match spec.oauth_store {
                OAuthCredentialStore::Keyring => {
                    ProfileCredentialStore::Keyring(KeyringCredentialStore::new(keyring_account))
                }
                OAuthCredentialStore::Memory => {
                    ProfileCredentialStore::Memory(InMemoryCredentialStore::new())
                }
            };
            profiles.insert(
                id.clone(),
                McpProfile {
                    spec: Arc::new(spec),
                    url,
                },
            );
            #[cfg(feature = "mcp-oauth")]
            stores.insert(id.clone(), store);
            active_sessions.insert(id.clone(), Arc::new(AtomicUsize::new(0)));
            lifecycle_gates.insert(id, Arc::new(Mutex::new(())));
        }
        Ok(Self {
            container_timeouts: policy::ContainerTimeouts::default(),
            inner: Arc::new(McpRuntimeInner {
                profiles,
                #[cfg(feature = "mcp-oauth")]
                stores,
                #[cfg(feature = "mcp-oauth")]
                authorized_clients: Mutex::new(HashMap::new()),
                #[cfg(feature = "mcp-oauth")]
                pending: Mutex::new(HashMap::new()),
                active_sessions,
                lifecycle_gates,
                #[cfg(feature = "test-probe")]
                force_session_bound_task_handles_for_test: AtomicBool::new(false),
            }),
        })
    }

    pub fn resolve(&self, id: &str) -> Result<&McpProfile, McpError> {
        self.inner
            .profiles
            .get(id)
            .ok_or_else(|| McpError::Configuration(format!("MCP server `{id}` is not registered")))
    }

    #[cfg(feature = "test-probe")]
    /// Simulates session-bound task handles across all connections in deterministic tests.
    pub fn force_session_bound_task_handles_for_test(&self) {
        self.inner
            .force_session_bound_task_handles_for_test
            .store(true, Ordering::Release);
    }

    pub fn server_ids(&self) -> Vec<&str> {
        self.inner.profiles.keys().map(String::as_str).collect()
    }

    pub fn credential_env_names(&self) -> Vec<String> {
        self.inner
            .profiles
            .values()
            .flat_map(McpProfile::credential_env_names)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    pub async fn is_authorized(&self, server_id: &str) -> Result<bool, McpError> {
        let profile = self.resolve(server_id)?;
        if profile.spec.auth != McpAuth::Oauth {
            return Ok(true);
        }
        self.oauth_authorization_status(profile, server_id).await
    }

    #[cfg(feature = "mcp-oauth")]
    async fn oauth_authorization_status(
        &self,
        profile: &McpProfile,
        server_id: &str,
    ) -> Result<bool, McpError> {
        if self
            .inner
            .authorized_clients
            .lock()
            .await
            .contains_key(server_id)
        {
            return Ok(true);
        }
        let seconds = profile.spec.timeout_seconds;
        let store = self.store(profile)?;
        let load = store.load();
        let credentials = match deadline_after(tokio::time::Instant::now(), seconds) {
            Some(deadline) => tokio::time::timeout_at(deadline, load)
                .await
                .map_err(|_| McpError::TimedOut { seconds })?
                .map_err(auth_error)?,
            None => load.await.map_err(auth_error)?,
        };
        Ok(credentials.is_some_and(|credentials| {
            credentials.token_response.is_some() && credentials.issuer.is_some()
        }))
    }

    #[cfg(not(feature = "mcp-oauth"))]
    async fn oauth_authorization_status(
        &self,
        _profile: &McpProfile,
        server_id: &str,
    ) -> Result<bool, McpError> {
        Err(McpError::Configuration(format!(
            "MCP server `{server_id}` uses OAuth, which requires the `mcp-oauth` cargo feature"
        )))
    }

    /// Prepare OAuth state without replacing an existing flow. Call
    /// [`PreparedAuthorization::commit_with`] only after the response is ready.
    pub async fn prepare_authorization(
        &self,
        server_id: &str,
        redirect_uri: &str,
    ) -> Result<PreparedAuthorization, McpError> {
        let profile = self.resolve(server_id)?;
        if profile.spec.auth != McpAuth::Oauth {
            return Err(McpError::Configuration(format!(
                "MCP server `{server_id}` does not use OAuth"
            )));
        }
        self.prepare_oauth_authorization(server_id, profile, redirect_uri)
            .await
    }

    #[cfg(feature = "mcp-oauth")]
    async fn prepare_oauth_authorization(
        &self,
        server_id: &str,
        profile: &McpProfile,
        redirect_uri: &str,
    ) -> Result<PreparedAuthorization, McpError> {
        let seconds = profile.spec.timeout_seconds;
        let deadline = deadline_after(tokio::time::Instant::now(), seconds);
        // Share one budget across the gate, credential loading, and OAuth setup.
        let operation = self.prepare_oauth_authorization_inner(server_id, profile, redirect_uri);
        tokio::pin!(operation);
        tokio::select! {
            biased;
            _ = wait_for_deadline(deadline) => Err(McpError::TimedOut { seconds }),
            result = &mut operation => result,
        }
    }

    #[cfg(feature = "mcp-oauth")]
    async fn prepare_oauth_authorization_inner(
        &self,
        server_id: &str,
        profile: &McpProfile,
        redirect_uri: &str,
    ) -> Result<PreparedAuthorization, McpError> {
        let lifecycle_gate = self.lifecycle_gate(server_id)?;
        let lifecycle = lifecycle_gate.lock_owned().await;
        if self
            .inner
            .authorized_clients
            .lock()
            .await
            .contains_key(server_id)
        {
            return Err(McpError::Configuration(format!(
                "MCP server `{server_id}` is already authorized"
            )));
        }
        let manager = match self.authorization_manager(profile, true).await? {
            OAuthState::Unauthorized(manager) => manager,
            OAuthState::Authorized(_) => {
                return Err(McpError::Configuration(format!(
                    "MCP server `{server_id}` is already authorized"
                )));
            }
            _ => {
                return Err(McpError::Authorization(
                    "unexpected OAuth state before authorization".into(),
                ));
            }
        };
        validate_redirect_uri(redirect_uri)?;
        let request = Self::authorization_request(profile, redirect_uri)?;
        let session = AuthorizationSession::new(manager, request)
            .await
            .map_err(|(_, error)| auth_error(error))?;
        let state = OAuthState::Session(session);
        let authorization_url = state.get_authorization_url().await.map_err(auth_error)?;
        let authorization_url_parsed = Url::parse(&authorization_url)
            .map_err(|error| McpError::Authorization(error.to_string()))?;
        let authorization_host = authorization_url_parsed
            .host_str()
            .ok_or_else(|| McpError::Authorization("authorization URL omitted a host".into()))?;
        if !is_secure_remote_url(&authorization_url_parsed)
            || !authorization_url_parsed.username().is_empty()
            || authorization_url_parsed.password().is_some()
            || authorization_url_parsed.fragment().is_some()
            || !profile
                .spec
                .allowed_hosts
                .iter()
                .any(|host| host == authorization_host)
        {
            return Err(McpError::Authorization(format!(
                "authorization URL host `{authorization_host}` is not allowed"
            )));
        }
        let csrf = authorization_url_parsed
            .query_pairs()
            .find_map(|(name, value)| (name == "state").then(|| value.into_owned()))
            .ok_or_else(|| {
                McpError::Authorization("authorization URL did not contain state".into())
            })?;
        let pending = PendingAuthorization {
            server_id: server_id.to_string(),
            state,
            expires_at: Instant::now() + Duration::from_secs(profile.spec.oauth_state_ttl_seconds),
        };
        Ok(PreparedAuthorization {
            authorization_url,
            csrf,
            pending,
            inner: Arc::clone(&self.inner),
            _lifecycle: lifecycle,
        })
    }

    #[cfg(not(feature = "mcp-oauth"))]
    async fn prepare_oauth_authorization(
        &self,
        server_id: &str,
        _profile: &McpProfile,
        _redirect_uri: &str,
    ) -> Result<PreparedAuthorization, McpError> {
        Err(oauth_feature_error(server_id))
    }

    /// Look up the pending server without consuming its OAuth callback state.
    /// Callers can prepare a response before completing the irreversible exchange.
    pub async fn pending_authorization_server_id(
        &self,
        callback_url: &str,
    ) -> Result<String, McpError> {
        self.pending_oauth_authorization_server_id(callback_url)
            .await
    }

    #[cfg(feature = "mcp-oauth")]
    async fn pending_oauth_authorization_server_id(
        &self,
        callback_url: &str,
    ) -> Result<String, McpError> {
        let csrf = oauth_callback_state(callback_url)?;
        let mut pending = self.inner.pending.lock().await;
        let now = Instant::now();
        match pending.get(&csrf) {
            Some(authorization) if authorization.expires_at > now => {
                Ok(authorization.server_id.clone())
            }
            Some(_) => {
                pending.remove(&csrf);
                Err(McpError::Authorization("OAuth state expired".into()))
            }
            None => Err(McpError::Authorization(
                "OAuth state is unknown or expired".into(),
            )),
        }
    }

    #[cfg(all(feature = "mcp-oauth", feature = "test-probe"))]
    pub async fn expire_pending_authorization_for_test(
        &self,
        callback_url: &str,
    ) -> Result<(), McpError> {
        let csrf = oauth_callback_state(callback_url)?;
        let mut pending = self.inner.pending.lock().await;
        let authorization = pending
            .get_mut(&csrf)
            .ok_or_else(|| McpError::Authorization("OAuth state is unknown or expired".into()))?;
        authorization.expires_at = Instant::now() - Duration::from_secs(1);
        Ok(())
    }

    #[cfg(not(feature = "mcp-oauth"))]
    async fn pending_oauth_authorization_server_id(
        &self,
        _callback_url: &str,
    ) -> Result<String, McpError> {
        Err(McpError::Configuration(
            "OAuth authorization requires the `mcp-oauth` cargo feature".into(),
        ))
    }

    pub async fn complete_authorization(&self, callback_url: &str) -> Result<String, McpError> {
        self.complete_oauth_authorization(callback_url).await
    }

    #[cfg(feature = "mcp-oauth")]
    async fn complete_oauth_authorization(&self, callback_url: &str) -> Result<String, McpError> {
        let start = tokio::time::Instant::now();
        let csrf = oauth_callback_state(callback_url)?;
        let server_id = self
            .inner
            .pending
            .lock()
            .await
            .get(&csrf)
            .map(|authorization| authorization.server_id.clone())
            .ok_or_else(|| McpError::Authorization("OAuth state is unknown or expired".into()))?;
        let profile = self.resolve(&server_id)?;
        let seconds = profile.spec.timeout_seconds;
        let deadline = deadline_after(start, seconds);
        let lifecycle_gate = self.lifecycle_gate(&server_id)?;
        let (lifecycle, mut pending) = tokio::select! {
            biased;
            _ = wait_for_deadline(deadline) => return Err(McpError::TimedOut { seconds }),
            guards = async {
                let lifecycle = lifecycle_gate.lock_owned().await;
                (lifecycle, self.inner.pending.lock().await)
            } => guards,
        };
        if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
            return Err(McpError::TimedOut { seconds });
        }
        let mut authorization = pending
            .remove(&csrf)
            .ok_or_else(|| McpError::Authorization("OAuth state is unknown or expired".into()))?;
        drop(pending);
        if authorization.expires_at <= Instant::now() {
            return Err(McpError::Authorization("OAuth state expired".into()));
        }
        let runtime = self.clone();
        let profile = profile.clone();
        let callback_url = callback_url.to_owned();
        // Dropping the caller's join handle detaches the task. Keep the gate until
        // the credential write and the corresponding cache insertion are settled.
        let server_id = authorization.server_id.clone();
        let server_id_for_log = server_id.clone();
        let (completion, result) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _lifecycle = lifecycle;
            let mut failure_kind = "incomplete_authorization";
            let callback_result = async {
                authorization
                    .state
                    .handle_callback_url(&callback_url)
                    .await
                    .map_err(|error| {
                        failure_kind = match &error {
                            AuthError::CredentialStoreError(_) => "credential_store",
                            AuthError::AuthorizationRequired => "authorization_required",
                            AuthError::TokenRefreshRejected(_) => "refresh_rejected",
                            _ => "oauth_protocol",
                        };
                        auth_error(error)
                    })?;
                let OAuthState::Authorized(manager) = authorization.state else {
                    return Err(McpError::Authorization(
                        "OAuth callback did not complete authorization".into(),
                    ));
                };
                failure_kind = "http_client_configuration";
                runtime.inner.authorized_clients.lock().await.insert(
                    server_id.clone(),
                    AuthClient::new(mcp_http_client(&profile)?, manager),
                );
                Ok(server_id)
            }
            .await;
            if let Err(Err(_)) = completion.send(callback_result) {
                tracing::warn!(
                    diagnostic_code = "mcp_oauth_callback_failed",
                    operation = "complete_oauth_callback",
                    server_id = %policy::sanitize_diagnostic_value(&server_id_for_log),
                    failure_kind,
                    "MCP OAuth callback failed after the caller stopped waiting"
                );
            }
        });
        let result = tokio::select! {
            biased;
            _ = wait_for_deadline(deadline) => return Err(McpError::TimedOut { seconds }),
            result = result => result.unwrap_or_else(|_| {
                Err(McpError::Authorization(
                    "MCP OAuth callback task stopped unexpectedly".into(),
                ))
            }),
        };
        if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
            return Err(McpError::TimedOut { seconds });
        }
        result
    }

    #[cfg(not(feature = "mcp-oauth"))]
    async fn complete_oauth_authorization(&self, _callback_url: &str) -> Result<String, McpError> {
        Err(McpError::Configuration(
            "OAuth authorization requires the `mcp-oauth` cargo feature".into(),
        ))
    }

    pub async fn clear_authorization(&self, server_id: &str) -> Result<(), McpError> {
        let profile = self.resolve(server_id)?;
        if profile.spec.auth != McpAuth::Oauth {
            return Err(McpError::Configuration(format!(
                "MCP server `{server_id}` does not use OAuth"
            )));
        }
        self.clear_oauth_authorization(server_id, profile).await
    }

    #[cfg(feature = "mcp-oauth")]
    async fn clear_oauth_authorization(
        &self,
        server_id: &str,
        profile: &McpProfile,
    ) -> Result<(), McpError> {
        let seconds = profile.spec.timeout_seconds;
        let deadline = deadline_after(tokio::time::Instant::now(), seconds);
        let lifecycle_gate = self.lifecycle_gate(server_id)?;
        let lifecycle = tokio::select! {
            biased;
            _ = wait_for_deadline(deadline) => return Err(McpError::TimedOut { seconds }),
            guard = lifecycle_gate.lock_owned() => guard,
        };
        if self.active_sessions(server_id)?.load(Ordering::Acquire) != 0 {
            return Err(McpError::Configuration(format!(
                "MCP server `{server_id}` authorization cannot be cleared while sessions are active"
            )));
        }
        let store = self.store(profile)?;
        if deadline
            .as_ref()
            .is_some_and(|deadline| tokio::time::Instant::now() >= *deadline)
        {
            return Err(McpError::TimedOut { seconds });
        }
        let runtime = self.clone();
        let server_id = server_id.to_string();
        let task_deadline = deadline;
        let (completion, result) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            // A keyring delete may outlive this request. Keep the lifecycle gate
            // until it and the corresponding in-memory cleanup have completed.
            let _lifecycle = lifecycle;
            if task_deadline
                .as_ref()
                .is_some_and(|deadline| tokio::time::Instant::now() >= *deadline)
            {
                let _ = completion.send(Err(McpError::TimedOut { seconds }));
                return;
            }
            let clear_result = store.clear().await.map_err(auth_error);
            if clear_result.is_ok() {
                runtime
                    .inner
                    .authorized_clients
                    .lock()
                    .await
                    .remove(&server_id);
                runtime
                    .inner
                    .pending
                    .lock()
                    .await
                    .retain(|_, pending| pending.server_id != server_id);
            }
            if let Err(Err(_)) = completion.send(clear_result) {
                tracing::warn!(
                    diagnostic_code = "mcp_oauth_clear_failed",
                    operation = "clear_oauth_credentials",
                    server_id = %policy::sanitize_diagnostic_value(&server_id),
                    failure_kind = "credential_store_delete",
                    "MCP OAuth credential clear failed after the caller stopped waiting"
                );
            }
        });
        tokio::select! {
            biased;
            _ = wait_for_deadline(deadline) => Err(McpError::TimedOut { seconds }),
            result = result => result.unwrap_or_else(|_| {
                Err(McpError::Authorization(
                    "MCP OAuth credential clear task stopped unexpectedly".into(),
                ))
            }),
        }
    }

    #[cfg(not(feature = "mcp-oauth"))]
    async fn clear_oauth_authorization(
        &self,
        server_id: &str,
        _profile: &McpProfile,
    ) -> Result<(), McpError> {
        Err(oauth_feature_error(server_id))
    }

    pub async fn cancel_pending_authorization(&self, server_id: &str) -> Result<(), McpError> {
        let profile = self.resolve(server_id)?;
        if profile.spec.auth != McpAuth::Oauth {
            return Err(McpError::Configuration(format!(
                "MCP server `{server_id}` does not use OAuth"
            )));
        }
        self.cancel_oauth_authorization(server_id, profile).await
    }

    #[cfg(feature = "mcp-oauth")]
    async fn cancel_oauth_authorization(
        &self,
        server_id: &str,
        profile: &McpProfile,
    ) -> Result<(), McpError> {
        let lifecycle_gate = self.lifecycle_gate(server_id)?;
        let _lifecycle =
            acquire_lifecycle_gate(&lifecycle_gate, None, profile.spec.timeout_seconds).await?;
        self.inner
            .pending
            .lock()
            .await
            .retain(|_, pending| pending.server_id != server_id);
        Ok(())
    }

    #[cfg(not(feature = "mcp-oauth"))]
    async fn cancel_oauth_authorization(
        &self,
        server_id: &str,
        _profile: &McpProfile,
    ) -> Result<(), McpError> {
        Err(oauth_feature_error(server_id))
    }

    #[cfg(feature = "mcp-oauth")]
    fn authorization_request(
        profile: &McpProfile,
        redirect_uri: &str,
    ) -> Result<AuthorizationRequest, McpError> {
        let mut request = AuthorizationRequest::new(redirect_uri)
            .with_client_name(policy::default_service_name())
            .with_scopes(profile.spec.oauth_scopes.clone());
        if let Some(url) = profile.spec.oauth_client_metadata_url.as_deref() {
            request = request.with_client_metadata_url(url);
        }
        if let Some(name) = profile.spec.oauth_client_id_env.as_deref() {
            request = request.with_preregistered_client(required_env(name)?);
            if let Some(secret_name) = profile.spec.oauth_client_secret_env.as_deref() {
                request = request.with_client_secret(required_env(secret_name)?);
            }
        }
        Ok(request)
    }

    #[cfg(feature = "mcp-oauth")]
    async fn authorization_manager(
        &self,
        profile: &McpProfile,
        prepare_for_authorization: bool,
    ) -> Result<OAuthState, McpError> {
        let oauth_client = Arc::new(AllowedOAuthHttpClient::new(profile)?);
        let oauth_url = profile.url.as_ref().ok_or_else(|| {
            McpError::Configuration(format!(
                "OAuth profile `{}` has no validated URL",
                profile.id()
            ))
        })?;
        let mut manager =
            AuthorizationManager::new_with_oauth_http_client(oauth_url.clone(), oauth_client)
                .await
                .map_err(auth_error)?;
        let persistent_store = self.store(profile)?;
        // This read only decides whether discovery is needed. The no-token fast
        // path keeps its empty snapshot so a concurrent save cannot skip discovery.
        let initial_credentials = persistent_store.load().await.map_err(auth_error)?;
        let has_stored_token = initial_credentials
            .as_ref()
            .is_some_and(|credentials| credentials.token_response.is_some());
        let (issuer, credentials) = if prepare_for_authorization || has_stored_token {
            let resolution = manager.resolve_metadata().await.map_err(auth_error)?;
            let issuer = resolution.metadata.issuer.clone();
            manager.set_metadata(resolution.metadata);
            // Metadata lookup can take a network round trip. Re-read afterward
            // so a newer token is validated, not cleared as a stale snapshot.
            let credentials = persistent_store.load().await.map_err(auth_error)?;
            (issuer, credentials)
        } else {
            (None, initial_credentials)
        };
        manager.set_credential_store(
            AuthorizationSessionCredentialStore::with_initial_credentials(
                persistent_store,
                issuer,
                credentials,
            ),
        );
        if manager.initialize_from_store().await.map_err(auth_error)? {
            Ok(OAuthState::Authorized(manager))
        } else {
            Ok(OAuthState::Unauthorized(manager))
        }
    }

    #[cfg(feature = "mcp-oauth")]
    fn store(&self, profile: &McpProfile) -> Result<ProfileCredentialStore, McpError> {
        self.inner.stores.get(profile.id()).cloned().ok_or_else(|| {
            McpError::Configuration(format!(
                "MCP server `{}` has no credential store",
                profile.id()
            ))
        })
    }

    pub async fn connect(
        &self,
        server_id: &str,
        access: &McpAccess,
        cancellation: CancellationToken,
    ) -> Result<McpSession, McpError> {
        self.connect_inner(server_id, access, cancellation, None)
            .await
    }

    /// One best-effort attempt through a fresh HTTP session. The bound covers
    /// connection, the request, and close, independently of the run token
    /// (which is already canceled) and the configured profile deadline.
    /// Every genuine failure is reported once with the sanitized server
    /// identity; the attempt itself stays best effort and never fails.
    pub async fn cancel_paused_task(
        &self,
        server_id: &str,
        access: &McpAccess,
        handle: &McpTaskHandle,
    ) {
        if handle.recipient_scope().is_none() {
            return;
        }
        let token = CancellationToken::new();
        let _cancel_on_drop = token.clone().drop_guard();
        let outcome = tokio::time::timeout(TASK_CANCEL_TIMEOUT, async {
            let session = match self
                .connect_inner(server_id, access, token, Some(handle))
                .await
            {
                Ok(session) => session,
                Err(error) => {
                    tracing::warn!(
                        diagnostic_code = "mcp_cancel_paused_task_connect_failed",
                        operation = "cancel_paused_task",
                        server_id = %policy::sanitize_diagnostic_value(server_id),
                        failure_kind = cancel_failure_kind(&error),
                        cause = %cancel_error_cause(&error),
                        "MCP paused task cancel skipped: reconnect failed"
                    );
                    return;
                }
            };
            if let Err(error) = session.cancel_paused_task(handle).await {
                tracing::warn!(
                    diagnostic_code = "mcp_cancel_paused_task_cancel_failed",
                    operation = "cancel_paused_task",
                    server_id = %policy::sanitize_diagnostic_value(server_id),
                    failure_kind = cancel_failure_kind(&error),
                    cause = %cancel_error_cause(&error),
                    "MCP paused task cancel request failed"
                );
            }
            if let Err(error) = session.close().await {
                tracing::warn!(
                    diagnostic_code = "mcp_cancel_paused_task_close_failed",
                    operation = "cancel_paused_task",
                    server_id = %policy::sanitize_diagnostic_value(server_id),
                    failure_kind = cancel_failure_kind(&error),
                    cause = %cancel_error_cause(&error),
                    "MCP paused task cancel session close failed"
                );
            }
        })
        .await;
        if outcome.is_err() {
            tracing::warn!(
                diagnostic_code = "mcp_cancel_paused_task_timed_out",
                operation = "cancel_paused_task",
                server_id = %policy::sanitize_diagnostic_value(server_id),
                failure_kind = "timeout",
                cause = "cleanup_deadline_elapsed",
                "MCP paused task cancel timed out; the run-token guard still cancels the attempt"
            );
        }
    }

    async fn connect_inner(
        &self,
        server_id: &str,
        access: &McpAccess,
        cancellation: CancellationToken,
        paused_task: Option<&McpTaskHandle>,
    ) -> Result<McpSession, McpError> {
        // One budget starts at entry and covers every async setup phase below.
        let started = tokio::time::Instant::now();
        let profile = self.resolve(server_id)?.clone();
        if paused_task.is_some()
            && (profile.transport() != McpTransport::StreamableHttp
                || profile.spec.auth == McpAuth::Oauth)
        {
            return Err(McpError::TaskUnrecoverable);
        }
        access.validate(&profile)?;
        let seconds = profile.spec.timeout_seconds;
        let deadline = deadline_after(started, seconds);
        let session_cancellation = cancellation.child_token();
        let connection = async {
            let lifecycle_gate = self.lifecycle_gate(server_id)?;
            let _lifecycle =
                acquire_lifecycle_gate(&lifecycle_gate, Some(&cancellation), seconds).await?;
            let active_sessions = self.active_sessions(server_id)?;
            let reservation = ActiveSessionReservation::acquire(active_sessions);
            drop(_lifecycle);
            let mut session = match profile.spec.transport {
                McpTransport::StreamableHttp => {
                    self.connect_http(profile, session_cancellation.clone(), paused_task)
                        .await?
                }
                McpTransport::Stdio => {
                    self.connect_stdio(profile, access, session_cancellation.clone())
                        .await?
                }
            };
            session.active_session = Some(reservation);
            Ok(session)
        };
        let session = run_connection_setup(
            deadline,
            seconds,
            &cancellation,
            &session_cancellation,
            connection,
        )
        .await?;
        #[cfg(feature = "test-probe")]
        let session = {
            let mut session = session;
            if self
                .inner
                .force_session_bound_task_handles_for_test
                .load(Ordering::Acquire)
            {
                session.force_session_bound_task_handles_for_test();
            }
            session
        };
        Ok(session)
    }

    pub(crate) fn active_sessions(&self, server_id: &str) -> Result<Arc<AtomicUsize>, McpError> {
        self.inner
            .active_sessions
            .get(server_id)
            .cloned()
            .ok_or_else(|| {
                McpError::Configuration(format!("MCP server `{server_id}` has no session counter"))
            })
    }

    fn lifecycle_gate(&self, server_id: &str) -> Result<Arc<Mutex<()>>, McpError> {
        self.inner
            .lifecycle_gates
            .get(server_id)
            .cloned()
            .ok_or_else(|| {
                McpError::Configuration(format!("MCP server `{server_id}` has no lifecycle gate"))
            })
    }

    async fn connect_http(
        &self,
        profile: McpProfile,
        cancellation: CancellationToken,
        paused_task: Option<&McpTaskHandle>,
    ) -> Result<McpSession, McpError> {
        let http_url = profile.url.as_ref().ok_or_else(|| {
            McpError::Configuration(format!(
                "HTTP profile `{}` has no validated URL",
                profile.id()
            ))
        })?;
        let mut config = StreamableHttpClientTransportConfig::with_uri(http_url.as_str())
            .max_sse_event_size(profile.spec.max_response_bytes);
        config.allow_stateless = true;
        let mut headers = HashMap::new();
        for (name, value) in &profile.spec.headers {
            headers.insert(
                http::HeaderName::from_bytes(name.as_bytes())
                    .map_err(|error| McpError::Configuration(error.to_string()))?,
                http::HeaderValue::from_str(value)
                    .map_err(|error| McpError::Configuration(error.to_string()))?,
            );
        }
        let credential_guard = match profile.spec.auth {
            McpAuth::None => CredentialGuard::None,
            McpAuth::Bearer => {
                let credential =
                    required_env(profile.spec.credential_env.as_deref().ok_or_else(|| {
                        McpError::Configuration(format!(
                            "MCP profile `{}` declares bearer auth without a credential env",
                            profile.id()
                        ))
                    })?)?;
                config = config.auth_header(credential.clone());
                CredentialGuard::Static(vec![credential])
            }
            McpAuth::Header => {
                let credential =
                    required_env(profile.spec.credential_env.as_deref().ok_or_else(|| {
                        McpError::Configuration(format!(
                            "MCP profile `{}` declares header auth without a credential env",
                            profile.id()
                        ))
                    })?)?;
                headers.insert(
                    http::HeaderName::from_bytes(
                        profile
                            .spec
                            .auth_header
                            .as_deref()
                            .ok_or_else(|| {
                                McpError::Configuration(format!(
                                    "MCP profile `{}` declares header auth without an auth header",
                                    profile.id()
                                ))
                            })?
                            .as_bytes(),
                    )
                    .map_err(|error| McpError::Configuration(error.to_string()))?,
                    http::HeaderValue::from_str(&format!(
                        "{}{credential}",
                        profile.spec.auth_prefix
                    ))
                    .map_err(|error| McpError::Configuration(error.to_string()))?,
                );
                CredentialGuard::Static(vec![credential])
            }
            McpAuth::Oauth => {
                #[cfg(feature = "mcp-oauth")]
                {
                    let auth_client = self.authorized_client(&profile, &cancellation).await?;
                    config = config.custom_headers(headers);
                    let credential_guard = CredentialGuard::OAuth(auth_client.clone());
                    let origin = TaskSessionOrigin::default();
                    let client = super::oauth_transport::OAuthTransportClient {
                        auth: auth_client,
                        origin: origin.clone(),
                    };
                    let transport = StreamableHttpClientTransport::with_client(client, config);
                    return McpSession::serve(
                        profile,
                        transport,
                        cancellation,
                        credential_guard,
                        origin,
                    )
                    .await;
                }
                #[cfg(not(feature = "mcp-oauth"))]
                {
                    return Err(McpError::Configuration(format!(
                        "MCP profile `{}` uses OAuth, which requires the `mcp-oauth` cargo feature",
                        profile.id()
                    )));
                }
            }
        };
        config = config.custom_headers(headers);
        let http = if let Some(task) = paused_task {
            if task.recipient_scope() != profile.task_recipient_scope(&credential_guard) {
                return Err(McpError::TaskUnrecoverable);
            }
            config.reinit_on_expired_session = false;
            crate::bounded_http::BoundedHttpClient::for_paused_cancel(
                profile.spec.timeout_seconds,
                profile.spec.max_response_bytes,
                profile.spec.deny_private_ips,
            )
            .map_err(|_| McpError::TaskUnrecoverable)?
        } else {
            mcp_http_client(&profile)?
        };
        let transport = StreamableHttpClientTransport::with_client(http, config);
        McpSession::serve(
            profile,
            transport,
            cancellation,
            credential_guard,
            TaskSessionOrigin::default(),
        )
        .await
    }

    #[cfg(feature = "mcp-oauth")]
    async fn authorized_client(
        &self,
        profile: &McpProfile,
        cancellation: &CancellationToken,
    ) -> Result<AuthClient<BoundedHttpClient>, McpError> {
        if let Some(client) = self
            .inner
            .authorized_clients
            .lock()
            .await
            .get(profile.id())
            .cloned()
        {
            return Ok(client.clone());
        }
        let lifecycle_gate = self.lifecycle_gate(profile.id())?;
        let _lifecycle = acquire_lifecycle_gate(
            &lifecycle_gate,
            Some(cancellation),
            profile.spec.timeout_seconds,
        )
        .await?;
        if let Some(client) = self
            .inner
            .authorized_clients
            .lock()
            .await
            .get(profile.id())
            .cloned()
        {
            return Ok(client);
        }
        let state = self.authorization_manager(profile, false).await?;
        let OAuthState::Authorized(manager) = state else {
            return Err(McpError::AuthorizationRequired {
                server: profile.id().to_string(),
            });
        };
        let client = AuthClient::new(mcp_http_client(profile)?, manager);
        self.inner
            .authorized_clients
            .lock()
            .await
            .insert(profile.id().to_string(), client.clone());
        Ok(client)
    }

    async fn connect_stdio(
        &self,
        profile: McpProfile,
        access: &McpAccess,
        cancellation: CancellationToken,
    ) -> Result<McpSession, McpError> {
        // Validation already refuses these names for untrusted definitions;
        // re-check at the launch boundary so no future profile can smuggle a
        // process-control override into a spawned child.
        for name in profile.spec.env.keys().chain(profile.spec.env_from.keys()) {
            if forbidden_process_env_name(name, profile.spec.origin) {
                return Err(McpError::Configuration(format!(
                    "MCP server `{}` env must not override process control variable `{name}`",
                    profile.id()
                )));
            }
        }
        let permission = access
            .commands
            .iter()
            .find(|permission| permission.argv == profile.spec.command)
            .ok_or_else(|| {
                McpError::Configuration(format!(
                    "MCP server `{}` stdio command is not permitted",
                    profile.id()
                ))
            })?;
        let (bin, args) = profile.spec.command.split_first().ok_or_else(|| {
            McpError::Configuration(format!(
                "MCP server `{}` stdio command is empty",
                profile.id()
            ))
        })?;
        let command = match permission.isolation {
            McpCommandIsolation::TrustedHost => {
                let mut command = tokio::process::Command::new(bin);
                command.args(args);
                (command, None)
            }
            McpCommandIsolation::Container => {
                let backend = permission
                    .runtime
                    .as_ref()
                    .and_then(mcp_container_backend)
                    .ok_or_else(|| {
                        McpError::Configuration(format!(
                            "MCP server `{}` requires its declared container runtime",
                            profile.id()
                        ))
                    })?;
                let image = permission.image.as_deref().ok_or_else(|| {
                    McpError::Configuration(format!(
                        "MCP server `{}` container command has no image",
                        profile.id()
                    ))
                })?;
                // Static profile env plus resolved secret-backed env. Secret
                // values travel in Minted `--env`/`-v` argv for managed
                // families (documented host-local visibility); Docker-family
                // `-e` passthrough keeps values out of argv instead.
                let mut server_env: Vec<(String, String)> = profile
                    .spec
                    .env
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect();
                for (target, source) in &profile.spec.env_from {
                    server_env.push((target.clone(), required_env(source)?));
                }
                let workload: Vec<String> = std::iter::once(bin.to_string())
                    .chain(args.iter().cloned())
                    .collect();
                let mount = container::Mount {
                    host: &access.workspace,
                    guest: "/work",
                    readonly: false,
                };
                // The intent is journaled and the unique name allocated
                // before any daemon call; both families create under it.
                let session = container::provision(
                    &backend,
                    &container::Provision {
                        timeouts: self.container_timeouts,
                        image,
                        mounts: std::slice::from_ref(&mount),
                        ledger: access.effects.clone(),
                        cancel: &cancellation,
                    },
                )
                .await
                .map_err(|error| McpError::Transport(error.to_string()))?;
                let argv = match &backend {
                    container::Backend::Docker {
                        binary,
                        runtime_flag,
                    } => {
                        let env_names: Vec<String> =
                            server_env.iter().map(|(name, _)| name.clone()).collect();
                        // `-e NAME` passes the client env value through; the
                        // values themselves are set by the shared env block
                        // below, so they never appear in argv.
                        // MCP profiles declare no destination-scoped
                        // container network; keep their isolated default.
                        let network = container::ContainerNetwork::default();
                        // MCP profiles declare no container resource bounds;
                        // keep the hardened 256-pid / 64m-tmpfs defaults.
                        let resources = container::ContainerLimits::default();
                        container::docker_run_argv(&container::DockerRunSpec {
                            binary,
                            runtime_flag: runtime_flag.as_deref(),
                            name: &session.name,
                            labels: &session.labels(),
                            mounts: &[mount],
                            workdir: Some("/work"),
                            env_names: &env_names,
                            image,
                            workload: &workload,
                            stdin_pipe: true,
                            network: &network,
                            resources: &resources,
                        })
                    }
                    container::Backend::Incus { binary } => container::incus_exec_argv(
                        binary,
                        &session.name,
                        None,
                        &server_env,
                        &workload,
                    ),
                };
                let (bin, args) = argv
                    .split_first()
                    .ok_or_else(|| McpError::Configuration("MCP server argv is empty".into()))?;
                let mut command = tokio::process::Command::new(bin);
                command.args(args);
                (command, Some(session))
            }
        };
        let (mut command, container_cleanup) = command;
        // Docker-family `-e NAME` passthrough reads values from the client
        // environment; managed families carry values in spawn argv instead,
        // so profile secrets never touch the client environment there.
        let passthrough_env = container_cleanup
            .as_ref()
            .is_none_or(|session| matches!(session.backend, container::Backend::Docker { .. }));
        command
            .current_dir(&access.workspace)
            .env_clear()
            .kill_on_drop(true);
        if let Ok(path) = std::env::var("PATH") {
            command.env("PATH", path);
        }
        // Daemon clients may need a home directory for their configuration;
        // workload isolation is unaffected because entered processes start
        // from explicit env flags.
        if !passthrough_env && let Ok(home) = std::env::var("HOME") {
            command.env("HOME", home);
        }
        if passthrough_env {
            for (name, value) in &profile.spec.env {
                command.env(name, value);
            }
        }
        let mut sensitive_values = Vec::new();
        for (target, source) in &profile.spec.env_from {
            let value = required_env(source)?;
            if passthrough_env {
                command.env(target, &value);
            }
            sensitive_values.push(value);
        }
        let host_scope = host_stdio_scope(access.host_cgroup.as_ref(), container_cleanup.is_some());
        let mut transport = BoundedChildTransport::spawn_with_scope(
            command,
            profile.spec.max_response_bytes,
            host_scope,
        )
        .map_err(|error| McpError::Transport(error.to_string()))?;
        if let Some(session) = container_cleanup {
            transport = transport.with_container_cleanup(session);
        }
        // The transport is consumed by serve(); keep a clone of its close
        // receipt so the session can tell a confirmed cleanup from one the
        // SDK service loop merely logged and swallowed.
        let close_receipt = transport.close_receipt();
        McpSession::serve(
            profile,
            transport,
            cancellation,
            CredentialGuard::Static(sensitive_values),
            TaskSessionOrigin::default(),
        )
        .await
        .map(|session| session.with_owned_close_receipt(close_receipt))
    }
}

// Wraps the whole connection future in one deadline. Keep cancellation
// ahead of timeout and cancel the child token before dropping in-flight setup.
async fn run_connection_setup<T, F>(
    deadline: Option<tokio::time::Instant>,
    seconds: u64,
    cancellation: &CancellationToken,
    session_cancellation: &CancellationToken,
    connection: F,
) -> Result<T, McpError>
where
    F: std::future::Future<Output = Result<T, McpError>>,
{
    tokio::pin!(connection);
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => {
            session_cancellation.cancel();
            Err(McpError::Canceled)
        }
        _ = wait_for_deadline(deadline) => {
            session_cancellation.cancel();
            Err(McpError::TimedOut { seconds })
        }
        result = &mut connection => result,
    }
}

async fn acquire_lifecycle_gate<'a>(
    gate: &'a Mutex<()>,
    cancellation: Option<&CancellationToken>,
    seconds: u64,
) -> Result<tokio::sync::MutexGuard<'a, ()>, McpError> {
    let canceled = async {
        if let Some(cancellation) = cancellation {
            cancellation.cancelled().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        biased;
        _ = canceled => Err(McpError::Canceled),
        result = tokio::time::timeout(Duration::from_secs(seconds), gate.lock()) => {
            result.map_err(|_| McpError::TimedOut { seconds })
        }
    }
}

fn host_stdio_scope(
    scope: Option<&policy::HostCgroupScope>,
    container_client: bool,
) -> Option<&policy::HostCgroupScope> {
    if container_client { None } else { scope }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    #[test]
    fn reservation_returns_count_on_drop() {
        let counter = Arc::new(AtomicUsize::new(0));
        {
            let _reservation = ActiveSessionReservation::acquire(Arc::clone(&counter));
            assert_eq!(counter.load(Ordering::Acquire), 1);
            // Dropping the future (or failing to connect) must not leak the count.
        }
        assert_eq!(counter.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn connection_deadline_is_shared_across_setup_phases() {
        // Each phase fits within the budget alone; the combined setup does not.
        let cancellation = CancellationToken::new();
        let session_cancellation = cancellation.child_token();
        let deadline = deadline_after(tokio::time::Instant::now(), 1);
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            run_connection_setup(deadline, 1, &cancellation, &session_cancellation, async {
                tokio::time::sleep(Duration::from_millis(600)).await;
                tokio::time::sleep(Duration::from_millis(600)).await;
                Ok(())
            }),
        )
        .await
        .expect("connection setup must finish before the test watchdog");

        assert!(matches!(result, Err(McpError::TimedOut { seconds: 1 })));
        assert!(session_cancellation.is_cancelled());
    }

    #[tokio::test]
    async fn unrepresentable_connection_timeout_does_not_panic_or_expire_early() {
        let seconds = u64::MAX;
        let spec: McpServerSpec = toml::from_str(
            r#"
                id = "huge-timeout"
                url = "https://agent.example.com/mcp"
                allowed_hosts = ["agent.example.com"]
                timeout_seconds = 18446744073709551615
            "#,
        )
        .unwrap();
        let runtime = McpRuntime::from_specs(vec![spec]).unwrap();
        let profile = runtime.resolve("huge-timeout").unwrap();
        mcp_http_client(profile).expect("the configured timeout remains accepted");

        let cancellation = CancellationToken::new();
        let session_cancellation = cancellation.child_token();
        let deadline = deadline_after(tokio::time::Instant::now(), seconds);
        assert!(deadline.is_none());

        let result = run_connection_setup(
            deadline,
            seconds,
            &cancellation,
            &session_cancellation,
            async { Ok(()) },
        )
        .await;

        assert!(result.is_ok());
        assert!(!session_cancellation.is_cancelled());
    }

    #[tokio::test]
    async fn connection_cancellation_precedes_an_expired_deadline() {
        let cancellation = CancellationToken::new();
        let session_cancellation = cancellation.child_token();
        cancellation.cancel();
        let deadline = Some(tokio::time::Instant::now() - Duration::from_millis(1));

        let result = run_connection_setup(
            deadline,
            1,
            &cancellation,
            &session_cancellation,
            std::future::pending::<Result<(), McpError>>(),
        )
        .await;

        assert!(matches!(result, Err(McpError::Canceled)));
        assert!(session_cancellation.is_cancelled());
    }

    #[cfg(feature = "mcp-oauth")]
    #[tokio::test]
    async fn authorization_start_timeout_bounds_pending_oauth_store_without_leaking_state() {
        let spec: McpServerSpec = toml::from_str(
            r#"
                id = "pending-start-store"
                url = "https://agent.example.com/mcp"
                allowed_hosts = ["agent.example.com"]
                auth = "oauth"
                oauth_store = "memory"
                timeout_seconds = 1
            "#,
        )
        .unwrap();
        let mut runtime = McpRuntime::from_specs(vec![spec]).unwrap();
        Arc::get_mut(&mut runtime.inner).unwrap().stores.insert(
            "pending-start-store".into(),
            ProfileCredentialStore::PendingForTest,
        );

        let result = tokio::time::timeout(
            Duration::from_secs(3),
            runtime.prepare_authorization("pending-start-store", "http://127.0.0.1/callback"),
        )
        .await
        .expect("authorization startup must not outlive its profile timeout");
        assert!(matches!(result, Err(McpError::TimedOut { seconds: 1 })));
        assert!(runtime.inner.pending.lock().await.is_empty());
        assert!(
            runtime
                .lifecycle_gate("pending-start-store")
                .unwrap()
                .try_lock()
                .is_ok()
        );
    }

    #[cfg(feature = "mcp-oauth")]
    #[tokio::test]
    async fn authorization_clear_timeout_keeps_lifecycle_gate_until_store_finishes() {
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(tokio::sync::Notify::new());
        let spec: McpServerSpec = toml::from_str(
            r#"
                id = "delayed-clear-store"
                url = "https://agent.example.com/mcp"
                allowed_hosts = ["agent.example.com"]
                auth = "oauth"
                oauth_store = "memory"
                timeout_seconds = 1
            "#,
        )
        .unwrap();
        let mut runtime = McpRuntime::from_specs(vec![spec]).unwrap();
        Arc::get_mut(&mut runtime.inner).unwrap().stores.insert(
            "delayed-clear-store".into(),
            ProfileCredentialStore::DelayedClearForTest {
                started: started.clone(),
                release: release.clone(),
                completed: completed.clone(),
            },
        );

        let clear_runtime = runtime.clone();
        let clear = tokio::spawn(async move {
            clear_runtime
                .clear_authorization("delayed-clear-store")
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), started.notified())
            .await
            .expect("background clear must start");
        let result = tokio::time::timeout(Duration::from_secs(3), clear)
            .await
            .expect("clear caller must respect its profile deadline")
            .expect("clear task must return");
        assert!(matches!(result, Err(McpError::TimedOut { seconds: 1 })));

        let concurrent = runtime
            .cancel_pending_authorization("delayed-clear-store")
            .await;
        assert!(matches!(concurrent, Err(McpError::TimedOut { seconds: 1 })));

        release.notify_one();
        tokio::time::timeout(Duration::from_secs(3), completed.notified())
            .await
            .expect("background clear must finish after release");
        assert!(
            runtime
                .cancel_pending_authorization("delayed-clear-store")
                .await
                .is_ok()
        );
    }

    #[cfg(feature = "mcp-oauth")]
    #[tokio::test]
    async fn authorization_callback_timeout_keeps_lifecycle_gate_until_save_finishes() {
        check_delayed_callback(false).await;
    }

    #[cfg(feature = "mcp-oauth")]
    #[tokio::test]
    async fn authorization_callback_cancellation_keeps_lifecycle_gate_until_save_finishes() {
        check_delayed_callback(true).await;
    }

    #[cfg(feature = "mcp-oauth")]
    async fn check_delayed_callback(cancel_caller: bool) {
        use rmcp::transport::auth::{OAuthHttpClient, OAuthHttpClientFuture, OAuthHttpRequest};
        use tokio::{sync::Notify, time::timeout};

        struct TokenExchangeClient;

        impl OAuthHttpClient for TokenExchangeClient {
            fn execute(&self, request: OAuthHttpRequest) -> OAuthHttpClientFuture<'_> {
                assert_eq!(request.request.uri().path(), "/token");
                Box::pin(async {
                    Ok(oauth2::http::Response::builder()
                        .status(200)
                        .header("content-type", "application/json")
                        .body(br#"{"access_token":"test-token","token_type":"Bearer"}"#.to_vec())
                        .unwrap())
                })
            }
        }

        let server_id = "delayed-save-store";
        let issuer = "https://auth.example.com";
        let redirect = "http://127.0.0.1/callback";
        let watchdog = Duration::from_secs(3);
        let spec: McpServerSpec = toml::from_str(
            r#"
                id = "delayed-save-store"
                url = "https://agent.example.com/mcp"
                allowed_hosts = ["agent.example.com", "auth.example.com"]
                auth = "oauth"
                oauth_store = "memory"
                timeout_seconds = 1
            "#,
        )
        .unwrap();
        let mut runtime = McpRuntime::from_specs(vec![spec]).unwrap();
        let backing = InMemoryCredentialStore::new();
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let store = ProfileCredentialStore::DelayedSaveForTest {
            backing: backing.clone(),
            started: started.clone(),
            release: release.clone(),
        };
        Arc::get_mut(&mut runtime.inner)
            .unwrap()
            .stores
            .insert(server_id.into(), store.clone());

        let mut manager = AuthorizationManager::new_with_oauth_http_client(
            "https://agent.example.com/mcp",
            Arc::new(TokenExchangeClient),
        )
        .await
        .unwrap();
        manager.set_metadata(
            serde_json::from_value(serde_json::json!({
                "issuer": issuer,
                "authorization_endpoint": "https://auth.example.com/authorize",
                "token_endpoint": "https://auth.example.com/token",
            }))
            .unwrap(),
        );
        manager.set_credential_store(AuthorizationSessionCredentialStore::new(
            store,
            Some(issuer.into()),
        ));
        let session = AuthorizationSession::new(
            manager,
            AuthorizationRequest::new(redirect).with_preregistered_client("test-client"),
        )
        .await
        .unwrap_or_else(|(_, error)| panic!("authorization session failed: {error}"));
        let csrf = Url::parse(session.get_authorization_url())
            .unwrap()
            .query_pairs()
            .find_map(|(key, value)| (key == "state").then(|| value.into_owned()))
            .unwrap();
        let mut callback = Url::parse(redirect).unwrap();
        callback.query_pairs_mut().extend_pairs([
            ("code", "test-code"),
            ("state", csrf.as_str()),
            ("iss", issuer),
        ]);
        runtime.inner.pending.lock().await.insert(
            csrf,
            PendingAuthorization {
                server_id: server_id.into(),
                state: OAuthState::Session(session),
                expires_at: Instant::now() + Duration::from_secs(60),
            },
        );

        let gate = runtime.lifecycle_gate(server_id).unwrap();
        if !cancel_caller {
            // Timing out before taking the gate must leave the same callback usable.
            let _lifecycle = gate.lock().await;
            let result = timeout(watchdog, runtime.complete_authorization(callback.as_str()))
                .await
                .expect("callback must not wait past its deadline for the gate");
            assert!(matches!(result, Err(McpError::TimedOut { seconds: 1 })));
        }

        let mut caller = Box::pin(runtime.complete_authorization(callback.as_str()));
        timeout(watchdog, async {
            tokio::select! {
                biased;
                _ = started.notified() => {},
                result = &mut caller => panic!("callback finished before save started: {result:?}"),
            }
        })
        .await
        .expect("callback must reach the issuer-bound store");
        if cancel_caller {
            drop(caller);
        } else {
            let result = timeout(watchdog, caller)
                .await
                .expect("callback must not wait past its deadline for save");
            assert!(matches!(result, Err(McpError::TimedOut { seconds: 1 })));
        }

        assert!(matches!(
            runtime.complete_authorization(callback.as_str()).await,
            Err(McpError::Authorization(message)) if message == "OAuth state is unknown or expired"
        ));
        let (clear, cancel) = timeout(watchdog, async {
            tokio::join!(
                runtime.clear_authorization(server_id),
                runtime.cancel_pending_authorization(server_id),
            )
        })
        .await
        .expect("authorization mutations must respect their deadlines");
        assert!(matches!(clear, Err(McpError::TimedOut { seconds: 1 })));
        assert!(matches!(cancel, Err(McpError::TimedOut { seconds: 1 })));
        assert!(runtime.inner.authorized_clients.lock().await.is_empty());

        release.notify_one();
        let _lifecycle = timeout(watchdog, gate.lock())
            .await
            .expect("callback must release the gate after save");
        assert!(
            runtime
                .inner
                .authorized_clients
                .lock()
                .await
                .contains_key(server_id)
        );
        let saved = backing
            .load()
            .await
            .unwrap()
            .expect("missing saved credentials");
        assert_eq!(saved.issuer.as_deref(), Some(issuer));
        assert!(saved.token_response.is_some());
    }

    #[cfg(feature = "mcp-oauth")]
    #[tokio::test]
    async fn authorization_status_timeout_bounds_pending_oauth_store() {
        let spec: McpServerSpec = toml::from_str(
            r#"
                id = "pending-status-store"
                url = "https://agent.example.com/mcp"
                allowed_hosts = ["agent.example.com"]
                auth = "oauth"
                oauth_store = "memory"
                timeout_seconds = 1
            "#,
        )
        .unwrap();
        let mut runtime = McpRuntime::from_specs(vec![spec]).unwrap();
        Arc::get_mut(&mut runtime.inner).unwrap().stores.insert(
            "pending-status-store".into(),
            ProfileCredentialStore::PendingForTest,
        );

        let result = tokio::time::timeout(
            Duration::from_secs(3),
            runtime.is_authorized("pending-status-store"),
        )
        .await
        .expect("authorization status must not outlive its profile timeout");
        assert!(matches!(result, Err(McpError::TimedOut { seconds: 1 })));
    }

    #[cfg(feature = "mcp-oauth")]
    #[tokio::test]
    async fn connection_deadline_bounds_pending_oauth_store_and_releases_reservation() {
        use std::collections::BTreeSet;
        use std::path::PathBuf;

        let spec: McpServerSpec = toml::from_str(
            r#"
                id = "pending-oauth-store"
                url = "https://agent.example.com/mcp"
                allowed_hosts = ["agent.example.com"]
                auth = "oauth"
                oauth_store = "memory"
                timeout_seconds = 1
            "#,
        )
        .unwrap();
        let mut runtime = McpRuntime::from_specs(vec![spec]).unwrap();
        Arc::get_mut(&mut runtime.inner).unwrap().stores.insert(
            "pending-oauth-store".into(),
            ProfileCredentialStore::PendingForTest,
        );
        let access = McpAccess {
            network_hosts: BTreeSet::from(["agent.example.com".to_string()]),
            commands: Vec::new(),
            workspace: PathBuf::new(),
            host_cgroup: None,
            effects: None,
        };

        let result = tokio::time::timeout(
            Duration::from_secs(3),
            runtime.connect("pending-oauth-store", &access, CancellationToken::new()),
        )
        .await
        .expect("pending credential load must not outlive connection setup timeout");
        assert!(matches!(result, Err(McpError::TimedOut { seconds: 1 })));
        assert_eq!(
            runtime
                .active_sessions("pending-oauth-store")
                .unwrap()
                .load(Ordering::Acquire),
            0
        );
    }

    #[tokio::test]
    async fn connect_timeout_bounds_lifecycle_gate_wait_and_keeps_cancellation_first() {
        use std::collections::BTreeSet;
        use std::path::PathBuf;
        use std::time::Duration;

        let spec: McpServerSpec = toml::from_str(
            r#"
                id = "gate-timeout"
                url = "https://agent.example.com/mcp"
                allowed_hosts = ["agent.example.com"]
                timeout_seconds = 1
            "#,
        )
        .unwrap();
        let runtime = McpRuntime::from_specs(vec![spec]).unwrap();
        let gate = runtime.lifecycle_gate("gate-timeout").unwrap();
        let _held = gate.lock().await;
        let access = McpAccess {
            network_hosts: BTreeSet::from(["agent.example.com".to_string()]),
            commands: Vec::new(),
            workspace: PathBuf::new(),
            host_cgroup: None,
            effects: None,
        };

        let canceled = CancellationToken::new();
        canceled.cancel();
        assert!(matches!(
            runtime.connect("gate-timeout", &access, canceled).await,
            Err(McpError::Canceled)
        ));

        let result = tokio::time::timeout(
            Duration::from_secs(3),
            runtime.connect("gate-timeout", &access, CancellationToken::new()),
        )
        .await
        .expect("connect must enforce its configured timeout before the watchdog");
        assert!(matches!(result, Err(McpError::TimedOut { seconds: 1 })));
    }

    #[cfg(feature = "mcp-oauth")]
    #[tokio::test]
    async fn oauth_client_gate_wait_obeys_profile_timeout() {
        let spec: McpServerSpec = toml::from_str(
            r#"
                id = "oauth-gate-timeout"
                url = "https://agent.example.com/mcp"
                allowed_hosts = ["agent.example.com"]
                auth = "oauth"
                oauth_store = "memory"
                timeout_seconds = 1
            "#,
        )
        .unwrap();
        let runtime = McpRuntime::from_specs(vec![spec]).unwrap();
        let profile = runtime.resolve("oauth-gate-timeout").unwrap().clone();
        let gate = runtime.lifecycle_gate("oauth-gate-timeout").unwrap();
        let _held = gate.lock().await;

        let result = tokio::time::timeout(
            Duration::from_secs(3),
            runtime.authorized_client(&profile, &CancellationToken::new()),
        )
        .await
        .expect("OAuth connection gate wait must finish before the watchdog");
        assert!(matches!(result, Err(McpError::TimedOut { seconds: 1 })));
    }

    #[cfg(feature = "mcp-oauth")]
    #[tokio::test]
    async fn oauth_management_gate_waits_obey_profile_timeout() {
        use std::time::Duration;

        let spec: McpServerSpec = toml::from_str(
            r#"
                id = "oauth-management-gate-timeout"
                url = "https://agent.example.com/mcp"
                allowed_hosts = ["agent.example.com"]
                auth = "oauth"
                oauth_store = "memory"
                timeout_seconds = 1
            "#,
        )
        .unwrap();
        let runtime = McpRuntime::from_specs(vec![spec]).unwrap();
        let profile = runtime
            .resolve("oauth-management-gate-timeout")
            .unwrap()
            .clone();
        let state = match runtime
            .authorization_manager(&profile, false)
            .await
            .unwrap()
        {
            OAuthState::Unauthorized(manager) => OAuthState::Unauthorized(manager),
            _ => panic!("fresh OAuth profile must be unauthorized"),
        };
        runtime.inner.pending.lock().await.insert(
            "test-state".into(),
            PendingAuthorization {
                server_id: "oauth-management-gate-timeout".into(),
                state,
                expires_at: Instant::now() + Duration::from_secs(60),
            },
        );
        let gate = runtime
            .lifecycle_gate("oauth-management-gate-timeout")
            .unwrap();
        let _held = gate.lock().await;

        let results = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(
                runtime.prepare_authorization(
                    "oauth-management-gate-timeout",
                    "http://127.0.0.1/callback",
                ),
                runtime.complete_authorization("http://127.0.0.1/callback?state=test-state",),
                runtime.clear_authorization("oauth-management-gate-timeout"),
                runtime.cancel_pending_authorization("oauth-management-gate-timeout"),
            )
        })
        .await
        .expect("OAuth management waits must finish before the watchdog");
        assert!(matches!(results.0, Err(McpError::TimedOut { seconds: 1 })));
        assert!(matches!(results.1, Err(McpError::TimedOut { seconds: 1 })));
        assert!(matches!(results.2, Err(McpError::TimedOut { seconds: 1 })));
        assert!(matches!(results.3, Err(McpError::TimedOut { seconds: 1 })));
    }

    #[cfg(feature = "mcp-oauth")]
    #[tokio::test]
    async fn authorization_manager_reloads_credentials_after_issuer_discovery() {
        use axum::{Json, Router, routing::get};
        use rmcp::transport::auth::{OAuthTokenResponse, StoredCredentials};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let resource = format!("http://localhost:{}/mcp", address.port());
        let issuer = format!("http://localhost:{}/issuer", address.port());
        let spec: McpServerSpec = toml::from_str(&format!(
            r#"
                id = "oauth-discovery-race"
                url = "{resource}"
                allowed_hosts = ["localhost"]
                auth = "oauth"
                oauth_store = "memory"
                timeout_seconds = 5
            "#
        ))
        .unwrap();
        let runtime = McpRuntime::from_specs(vec![spec]).unwrap();
        let profile = runtime.resolve("oauth-discovery-race").unwrap().clone();
        let store = runtime.store(&profile).unwrap();
        let stored = |issuer: &str, access_token: &str| {
            let token_response: OAuthTokenResponse = serde_json::from_value(serde_json::json!({
                "access_token": access_token,
                "token_type": "Bearer",
                "expires_in": 3600
            }))
            .unwrap();
            StoredCredentials::new(
                "registered-client".into(),
                Some(token_response),
                vec![],
                None,
            )
            .with_issuer(Some(issuer.into()))
        };
        store
            .save(stored("https://old-issuer.example.com", "stale-token"))
            .await
            .unwrap();

        let discovery_store = store.clone();
        let current_credentials = stored(&issuer, "current-token");
        let discovery_resource = resource.clone();
        let discovery_issuer = issuer.clone();
        let metadata_issuer = issuer.clone();
        let app = Router::new()
            .route("/mcp", get(|| async { axum::http::StatusCode::NOT_FOUND }))
            .route(
                "/.well-known/oauth-protected-resource/mcp",
                get(move || {
                    let store = discovery_store.clone();
                    let credentials = current_credentials.clone();
                    let resource = discovery_resource.clone();
                    let issuer = discovery_issuer.clone();
                    async move {
                        store.save(credentials).await.unwrap();
                        Json(serde_json::json!({
                            "resource": resource,
                            "authorization_servers": [issuer]
                        }))
                    }
                }),
            )
            .route(
                "/.well-known/oauth-authorization-server/issuer",
                get(move || {
                    let issuer = metadata_issuer.clone();
                    async move {
                        Json(serde_json::json!({
                            "issuer": issuer,
                            "authorization_endpoint": format!("{issuer}/authorize"),
                            "token_endpoint": format!("{issuer}/token")
                        }))
                    }
                }),
            );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let state = runtime
            .authorization_manager(&profile, false)
            .await
            .unwrap();
        assert!(matches!(state, OAuthState::Authorized(_)));
        let persisted = store.load().await.unwrap().unwrap();
        assert_eq!(persisted.issuer.as_deref(), Some(issuer.as_str()));
        assert!(persisted.token_response.is_some());
        server.abort();
    }

    #[cfg(feature = "mcp-oauth")]
    #[tokio::test]
    async fn oauth_status_is_false_for_portable_client_without_a_token() {
        let spec: McpServerSpec = toml::from_str(
            r#"
                id = "oauth"
                url = "https://agent.example.com/mcp"
                allowed_hosts = ["agent.example.com"]
                auth = "oauth"
                oauth_store = "memory"
            "#,
        )
        .unwrap();
        let runtime = McpRuntime::from_specs(vec![spec]).unwrap();
        let profile = runtime.resolve("oauth").unwrap();
        runtime
            .store(profile)
            .unwrap()
            .save(
                rmcp::transport::auth::StoredCredentials::new(
                    "https://client.example.com/oauth/client.json".into(),
                    None,
                    vec![],
                    None,
                )
                .with_issuer(Some("https://auth.example.com".into())),
            )
            .await
            .unwrap();

        assert!(!runtime.is_authorized("oauth").await.unwrap());
    }

    #[cfg(feature = "mcp-oauth")]
    #[test]
    fn oauth_request_uses_configured_client_metadata_url() {
        let spec: McpServerSpec = toml::from_str(
            r#"
                id = "oauth"
                url = "https://agent.example.com/mcp"
                allowed_hosts = ["agent.example.com"]
                auth = "oauth"
                oauth_store = "memory"
                oauth_client_metadata_url = "https://client.example.com/oauth/client.json?token=cimd-private-canary"
            "#,
        )
        .unwrap();
        spec.validate().unwrap();
        let profile = McpProfile {
            spec: Arc::new(spec),
            url: Some(Url::parse("https://agent.example.com/mcp").unwrap()),
        };

        let request =
            McpRuntime::authorization_request(&profile, "http://127.0.0.1:8765/callback").unwrap();
        assert_eq!(
            request.client_metadata_url.as_deref(),
            Some("https://client.example.com/oauth/client.json?token=cimd-private-canary")
        );
        assert!(request.client_id.is_none());
    }

    #[test]
    fn modern_discover_advertises_form_and_url_elicitation() {
        use rmcp::ClientHandler as _;
        let info = McpClient::new(McpLifecycle::Discover).get_info();
        let elicitation = info
            .capabilities
            .elicitation
            .expect("modern Discover advertises elicitation");
        assert_eq!(
            elicitation
                .form
                .expect("modern Discover advertises form mode")
                .schema_validation,
            Some(true),
            "modern Discover validates form responses against requested schemas"
        );
        assert!(
            elicitation.url.is_some(),
            "modern Discover supports URL mode on the MRTR path"
        );
    }

    #[test]
    fn legacy_initialize_keeps_prior_no_elicitation_advertisement() {
        use rmcp::ClientHandler as _;
        let info = McpClient::new(McpLifecycle::Initialize).get_info();
        assert!(
            info.capabilities.elicitation.is_none(),
            "legacy initialize behavior is unchanged: no URL elicitation"
        );
    }

    #[test]
    fn container_mcp_client_does_not_inherit_host_cgroup() {
        let scope = policy::HostCgroupScope {
            delegated_parent: "/sys/fs/cgroup/qcg.slice".into(),
            run_root: "/sys/fs/cgroup/qcg.slice/qcg-run-test".into(),
            run_id: "test".into(),
            nonce: "nonce".into(),
            boot_id: "boot".into(),
        };
        assert!(host_stdio_scope(Some(&scope), true).is_none());
        assert_eq!(host_stdio_scope(Some(&scope), false), Some(&scope));
        assert!(host_stdio_scope(None, false).is_none());
    }
}

#[cfg(test)]
mod cancel_diagnostic_tests;
#[cfg(all(test, feature = "mcp-oauth"))]
mod session_recovery_tests;
