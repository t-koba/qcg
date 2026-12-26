#[cfg(feature = "mcp-oauth")]
use rmcp::transport::auth::AuthError;
use serde::Serialize;
use std::net::{Ipv4Addr, Ipv6Addr};
use url::Url;

use super::error::McpError;
use super::spec::McpSpecOrigin;
#[cfg(feature = "mcp-oauth")]
use super::transport::McpAuth;

pub(crate) fn required_env(name: &str) -> Result<String, McpError> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => Ok(value),
        Ok(_) | Err(std::env::VarError::NotPresent) => Err(McpError::Configuration(format!(
            "set `{name}` before using the MCP server"
        ))),
        Err(std::env::VarError::NotUnicode(_)) => Err(McpError::Configuration(format!(
            "environment variable `{name}` is not valid UTF-8"
        ))),
    }
}

#[cfg(feature = "mcp-oauth")]
/// Static reconnect guidance for authorization states rmcp reports without a
/// definitive cause. rmcp collapses missing credentials, expired sessions,
/// rejected refresh tokens and server 401 challenges into
/// `AuthError::AuthorizationRequired` and the reactive `AuthRequired`
/// outcome, so this guidance must not claim a confirmed revocation. Session
/// open callers preserve that typed state directly (see
/// `oauth_session_credential_error` and `oauth_session_open_error`) without
/// reparsing `McpError` text; other OAuth helpers keep the generic mapping
/// so transient, store, and protocol errors stay distinct.
pub(crate) const OAUTH_RECONNECT_GUIDANCE: &str =
    "OAuth authorization is required; disconnect and reconnect this MCP server";

#[cfg(feature = "mcp-oauth")]
pub(crate) const OAUTH_REFRESH_REJECTED_GUIDANCE: &str =
    "OAuth refresh token was rejected; disconnect and reconnect this MCP server";

#[cfg(feature = "mcp-oauth")]
pub(crate) fn auth_error(error: AuthError) -> McpError {
    // OAuth protocol errors may contain token response bodies, so keep the
    // public error stable and omit the provider-supplied message. Credential
    // store errors are built by `keyring_store_error` from OS/store
    // diagnostics plus stable operator guidance and never carry tokens, so
    // surface them verbatim to stay fail-closed but actionable on headless
    // hosts without an unlocked OS keyring.
    match error {
        AuthError::CredentialStoreError(message) => McpError::Authorization(message),
        AuthError::AuthorizationRequired => {
            McpError::Authorization(OAUTH_RECONNECT_GUIDANCE.into())
        }
        AuthError::TokenRefreshRejected(_) => {
            McpError::Authorization(OAUTH_REFRESH_REJECTED_GUIDANCE.into())
        }
        _ => McpError::Authorization("authorization protocol operation failed".into()),
    }
}

#[cfg(feature = "mcp-oauth")]
/// Maps rmcp's collapsed authorization-required outcomes to the typed
/// `McpError::AuthorizationRequired` on the OAuth session-open path: a
/// missing or expired local authorization, a refresh rejection collapsed by
/// `try_refresh_or_reauth`, and the reactive HTTP 401 challenge. Returns
/// `None` for anything else, so transient refresh failures stay a distinct
/// generic error and non-OAuth transports keep their existing mapping.
///
/// `server_id` must be the operator-configured server id (`profile.id()`).
/// The typed `Display` keeps safe reconnect guidance
/// ("requires OAuth authorization; connect it from the web UI") without
/// claiming a confirmed revocation, and the public summary drops the id, so
/// never forward user/provider strings, credentials, URLs, or
/// server-controlled details here.
pub(crate) fn oauth_session_open_error(
    server_id: &str,
    auth: McpAuth,
    error: &rmcp::service::ClientInitializeError,
) -> Option<McpError> {
    if auth != McpAuth::Oauth || !error.is_authorization_required() {
        return None;
    }
    Some(McpError::AuthorizationRequired {
        server: server_id.to_string(),
    })
}

#[cfg(feature = "mcp-oauth")]
/// Maps credential-layer `AuthError`s on the OAuth session-open path to the
/// typed `McpError::AuthorizationRequired` without reparsing `McpError`
/// text. rmcp collapses missing/expired local authorization and rejected
/// refreshes (via `try_refresh_or_reauth`) into
/// `AuthError::AuthorizationRequired`; a definitive refresh rejection that
/// escapes the collapse surfaces as `AuthError::TokenRefreshRejected`.
/// Only those two typed variants become `AuthorizationRequired` when `auth`
/// is OAuth. Every other `AuthError` (credential-store, transient refresh,
/// protocol, and internal failures) keeps the generic `auth_error` mapping
/// so classification, credential retention, and issuer behavior are
/// preserved. Cancellation and timeout never enter this function: the
/// bounded session-open select maps them to `McpError::Canceled`/`TimedOut`
/// before any `AuthError` is produced.
///
/// `server_id` must be the operator-configured server id (`profile.id()`),
/// for the same redaction reasons as `oauth_session_open_error`.
pub(crate) fn oauth_session_credential_error(
    server_id: &str,
    auth: McpAuth,
    error: AuthError,
) -> McpError {
    if auth != McpAuth::Oauth {
        return auth_error(error);
    }
    match error {
        AuthError::AuthorizationRequired | AuthError::TokenRefreshRejected(_) => {
            McpError::AuthorizationRequired {
                server: server_id.to_string(),
            }
        }
        error => auth_error(error),
    }
}

pub(crate) fn guarded_initialize_error(
    error: rmcp::service::ClientInitializeError,
    sensitive_values: &[String],
    configured_endpoint: Option<&Url>,
) -> McpError {
    use rmcp::service::ClientInitializeError;

    let diagnostic = match &error {
        ClientInitializeError::TransportError { error, .. } => {
            Some(initialize_transport_error_chain(error))
        }
        _ => None,
    };
    match error {
        ClientInitializeError::JsonRpcError(error) => {
            guarded_remote_error(error, "initialize", sensitive_values)
        }
        ClientInitializeError::NoCompatibleProtocolVersion { .. }
        | ClientInitializeError::NoPreferredProtocolVersion
        | ClientInitializeError::ExpectedInitResponse(Some(_))
        | ClientInitializeError::ExpectedInitResult(Some(_))
        | ClientInitializeError::ConflictInitResponseId(_, _)
        | ClientInitializeError::UncorrelatedErrorResponse { .. } => {
            McpError::ProtocolIncompatible {
                stage: "initialize",
            }
        }
        ClientInitializeError::Cancelled => McpError::Canceled,
        error => match diagnostic {
            Some(diagnostic) => guarded_transport_error_with_diagnostic(
                error.to_string(),
                diagnostic,
                sensitive_values,
                configured_endpoint,
            ),
            None => {
                guarded_transport_error_with_chain(&error, sensitive_values, configured_endpoint)
            }
        },
    }
}

fn initialize_transport_error_chain(error: &rmcp::transport::DynamicTransportError) -> String {
    use rmcp::transport::streamable_http_client::StreamableHttpError;

    let source = error.error.as_ref();
    if let Some(StreamableHttpError::Client(error)) =
        source.downcast_ref::<StreamableHttpError<reqwest::Error>>()
    {
        error_chain(error)
    } else {
        error_chain(source)
    }
}

pub(crate) fn guarded_service_error(
    error: rmcp::service::ServiceError,
    method: &'static str,
    sensitive_values: &[String],
    configured_endpoint: Option<&Url>,
) -> McpError {
    match error {
        rmcp::service::ServiceError::McpError(error) => {
            guarded_remote_error(error, method, sensitive_values)
        }
        error => guarded_transport_error_with_chain(&error, sensitive_values, configured_endpoint),
    }
}

fn guarded_remote_error(
    error: rmcp::model::ErrorData,
    method: &'static str,
    sensitive_values: &[String],
) -> McpError {
    fn reflected(value: &serde_json::Value, secret: &str) -> bool {
        match value {
            serde_json::Value::String(value) => value.contains(secret),
            serde_json::Value::Array(values) => values.iter().any(|value| reflected(value, secret)),
            serde_json::Value::Object(values) => values
                .iter()
                .any(|(key, value)| key.contains(secret) || reflected(value, secret)),
            _ => false,
        }
    }
    let has_reflection = sensitive_values
        .iter()
        .filter(|secret| !secret.is_empty())
        .any(|secret| {
            error.message.contains(secret)
                || error
                    .data
                    .as_ref()
                    .is_some_and(|value| reflected(value, secret))
        });
    if has_reflection {
        McpError::Transport("MCP server reflected credential material in an error".into())
    } else {
        McpError::RemoteError {
            method,
            code: error.code.0,
        }
    }
}

#[cfg(test)]
pub(crate) fn guarded_transport_error(
    error: impl std::fmt::Display,
    sensitive_values: &[String],
    configured_endpoint: Option<&Url>,
) -> McpError {
    guarded_transport_error_parts(
        error.to_string(),
        None,
        sensitive_values,
        configured_endpoint,
    )
}

pub(crate) fn guarded_transport_error_with_chain(
    error: &dyn std::error::Error,
    sensitive_values: &[String],
    configured_endpoint: Option<&Url>,
) -> McpError {
    guarded_transport_error_with_diagnostic(
        error.to_string(),
        error_chain(error),
        sensitive_values,
        configured_endpoint,
    )
}

pub(crate) fn error_chain(error: &dyn std::error::Error) -> String {
    let mut detail = String::new();
    let mut current = Some(error);
    while let Some(cause) = current {
        let message = cause.to_string();
        if !message.is_empty() && !detail.contains(&message) {
            if !detail.is_empty() {
                detail.push_str(": ");
            }
            detail.push_str(&message);
        }
        current = cause.source();
    }
    detail
}

fn guarded_transport_error_with_diagnostic(
    message: String,
    diagnostic: String,
    sensitive_values: &[String],
    configured_endpoint: Option<&Url>,
) -> McpError {
    guarded_transport_error_parts(
        message,
        Some(diagnostic),
        sensitive_values,
        configured_endpoint,
    )
}

fn guarded_transport_error_parts(
    mut message: String,
    mut diagnostic: Option<String>,
    sensitive_values: &[String],
    configured_endpoint: Option<&Url>,
) -> McpError {
    // reqwest error Display includes the request URL, whose path may contain
    // private tenant or routing identifiers.
    if let Some(endpoint) = configured_endpoint {
        message = message.replace(endpoint.as_str(), "<configured endpoint>");
        if let Some(diagnostic) = &mut diagnostic {
            *diagnostic = diagnostic.replace(endpoint.as_str(), "<configured endpoint>");
        }
    }
    if contains_sensitive_value(&message, sensitive_values)
        || diagnostic
            .as_deref()
            .is_some_and(|diagnostic| contains_sensitive_value(diagnostic, sensitive_values))
    {
        McpError::Transport("MCP server reflected credential material in an error".into())
    } else if let Some(diagnostic) = diagnostic {
        McpError::TransportDiagnostic {
            message,
            diagnostic,
        }
    } else {
        McpError::Transport(message)
    }
}

pub(crate) fn reject_credential_reflection<T: Serialize + ?Sized>(
    value: &T,
    sensitive_values: &[String],
) -> Result<(), McpError> {
    if sensitive_values.is_empty() {
        return Ok(());
    }
    let encoded =
        serde_json::to_string(value).map_err(|error| McpError::Transport(error.to_string()))?;
    reject_credential_reflection_in_encoded(&encoded, sensitive_values)
}

pub(crate) fn reject_credential_reflection_in_encoded(
    encoded: &str,
    sensitive_values: &[String],
) -> Result<(), McpError> {
    if contains_sensitive_value(encoded, sensitive_values) {
        Err(McpError::Transport(
            "MCP server reflected credential material in a response".into(),
        ))
    } else {
        Ok(())
    }
}

fn contains_sensitive_value(text: &str, sensitive_values: &[String]) -> bool {
    sensitive_values
        .iter()
        .filter(|value| !value.is_empty())
        .any(|value| text.contains(value))
}

pub(crate) fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
}

pub(crate) fn valid_env_name(value: &str) -> bool {
    let mut bytes = value.bytes();
    bytes
        .next()
        .is_some_and(|byte| byte.is_ascii_uppercase() || byte == b'_')
        && bytes.all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
}

#[cfg(feature = "mcp-oauth")]
pub(crate) fn validate_oauth_operation_url(
    url: &Url,
) -> Result<(), rmcp::transport::auth::OAuthHttpClientError> {
    if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
        return Err("OAuth request URL must not contain credentials or a fragment".into());
    }
    Ok(())
}

pub(crate) fn dangerous_process_env_name(value: &str) -> bool {
    matches!(
        value,
        "PATH"
            | "LD_PRELOAD"
            | "LD_LIBRARY_PATH"
            | "DYLD_INSERT_LIBRARIES"
            | "DYLD_LIBRARY_PATH"
            | "NODE_OPTIONS"
            | "PYTHONPATH"
            | "PYTHONHOME"
            | "RUBYOPT"
            | "PERL5OPT"
    )
}

/// The deny-list above applies to definitions that may come from untrusted
/// content. Only a server row parsed from the operator's providers registry
/// may override one of these names; origins are never set by serialized data.
pub(crate) fn forbidden_process_env_name(value: &str, origin: McpSpecOrigin) -> bool {
    origin == McpSpecOrigin::Untrusted && dangerous_process_env_name(value)
}

pub(crate) fn reserved_transport_header(value: &str) -> bool {
    matches!(
        value.to_ascii_lowercase().as_str(),
        "accept" | "authorization" | "content-type" | "mcp-session-id" | "last-event-id"
    )
}

pub(crate) fn validate_remote_url(id: &str, raw: &str) -> Result<Url, String> {
    validate_remote_url_with_policy(id, raw, false)
}

pub(crate) fn validate_remote_url_with_policy(
    id: &str,
    raw: &str,
    allow_plaintext_private_http: bool,
) -> Result<Url, String> {
    let url =
        Url::parse(raw).map_err(|error| format!("MCP server `{id}` has invalid url: {error}"))?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.host_str().is_none()
    {
        return Err(format!(
            "MCP server `{id}` url must be HTTP(S) without credentials, query, or fragment"
        ));
    }
    let host = url.host_str().expect("validated host");
    if !(url.scheme() == "https"
        || is_loopback_host(host)
        || (allow_plaintext_private_http && is_private_ip_literal(host)))
    {
        return Err(format!("MCP server `{id}` remote url must use HTTPS"));
    }
    Ok(url)
}

fn is_private_ip_literal(host: &str) -> bool {
    host.parse::<Ipv4Addr>().is_ok_and(|ip| ip.is_private())
        || host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .and_then(|host| host.parse::<Ipv6Addr>().ok())
            .is_some_and(|ip| ip.is_unique_local())
}

#[cfg(feature = "mcp-oauth")]
pub(crate) fn is_secure_remote_url(url: &Url) -> bool {
    url.scheme() == "https"
        || (url.scheme() == "http" && url.host_str().is_some_and(is_loopback_host))
}

#[cfg(feature = "mcp-oauth")]
pub(crate) fn validate_redirect_uri(raw: &str) -> Result<Url, McpError> {
    let url = Url::parse(raw).map_err(|error| McpError::Configuration(error.to_string()))?;
    let host = url
        .host_str()
        .ok_or_else(|| McpError::Configuration("OAuth redirect URI must contain a host".into()))?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || (url.scheme() != "https" && !(url.scheme() == "http" && is_loopback_host(host)))
    {
        return Err(McpError::Configuration(
            "OAuth redirect URI must use HTTPS, or HTTP on a loopback host, without credentials or a fragment"
                .into(),
        ));
    }
    Ok(url)
}

/// Validates one `allowed_destinations` entry: the `"*"` wildcard, a
/// canonical host name, or a bracketed IPv6 literal (for example
/// `"[2001:db8::1]"`, same canonical form as [`validate_host`]); ports and
/// URLs are never allowed.
pub fn validate_destination(destination: &str) -> Result<(), String> {
    if destination == "*" {
        return Ok(());
    }
    validate_host(destination)
}

use policy::is_loopback_host;
pub use policy::validate_host;

/// Check one raw MCP wire message before rmcp deserializes it: MRTR
/// elicitation shape, plus the shared JSON number boundary, so a result
/// number cannot round to `f64` inside rmcp's `Value` before it becomes a
/// step output. In rmcp 3.9, its untagged legacy-form fallback can
/// reinterpret an unknown or malformed URL mode as a form, dropping the
/// original mode and URL.
pub(crate) fn validate_mcp_wire(message: &[u8]) -> Result<(), &'static str> {
    use serde::Deserialize;
    use serde_json::value::RawValue;
    use std::{borrow::Cow, collections::BTreeMap};

    const INVALID: &str = "unsupported or invalid MCP input-required elicitation request";
    const NUMBERS: &str =
        "MCP JSON-RPC numbers must be integers in [-2^63, 2^64-1] or finite floats";

    #[derive(Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        result: Option<&'a RawValue>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct ResultHeader<'a> {
        #[serde(borrow)]
        result_type: Option<Cow<'a, str>>,
        #[serde(borrow)]
        input_requests: Option<&'a RawValue>,
    }
    #[derive(Deserialize)]
    enum Method {
        #[serde(rename = "elicitation/create")]
        Elicit,
    }
    #[derive(Default, Deserialize)]
    #[serde(rename_all = "lowercase")]
    enum Mode {
        #[default]
        Form,
        Url,
    }
    #[derive(Deserialize)]
    struct Request<'a> {
        #[serde(rename = "method")]
        _method: Method,
        #[serde(borrow)]
        params: Params<'a>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Params<'a> {
        #[serde(default)]
        mode: Mode,
        #[serde(borrow, rename = "message")]
        _message: Cow<'a, str>,
        #[serde(borrow, default, deserialize_with = "present")]
        requested_schema: Option<&'a RawValue>,
        #[serde(borrow, default, deserialize_with = "present")]
        url: Option<&'a RawValue>,
        #[serde(borrow, default, deserialize_with = "present")]
        elicitation_id: Option<&'a RawValue>,
        #[serde(
            borrow,
            default,
            rename = "elicitation_id",
            deserialize_with = "present"
        )]
        snake_case_id: Option<&'a RawValue>,
    }
    fn present<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<&'de RawValue>, D::Error> {
        <&RawValue>::deserialize(d).map(Some)
    }

    let message = message.strip_prefix(b"\xef\xbb\xbf").unwrap_or(message);
    if message.iter().all(u8::is_ascii_whitespace) {
        return Ok(());
    }
    let envelope: Envelope<'_> =
        serde_json::from_slice(message).map_err(|_| "invalid MCP JSON-RPC response")?;
    // The envelope parse proved the message is valid JSON text; check its
    // raw number tokens before rmcp converts them to `Value`.
    let text = std::str::from_utf8(message).map_err(|_| INVALID)?;
    model::validate_json_number_tokens(text).map_err(|_| NUMBERS)?;
    let Some(result) = envelope.result else {
        return Ok(());
    };
    let result: ResultHeader<'_> =
        serde_json::from_str(result.get()).map_err(|_| "invalid MCP JSON-RPC result")?;
    if result.result_type.as_deref() != Some("input_required") {
        return Ok(());
    }
    let Some(requests) = result.input_requests else {
        return Ok(());
    };
    let requests: BTreeMap<String, Request<'_>> =
        serde_json::from_str(requests.get()).map_err(|_| INVALID)?;
    for Request { params, .. } in requests.into_values() {
        let valid = params.snake_case_id.is_none()
            && match params.mode {
                Mode::Form => {
                    params.url.is_none()
                        && params.elicitation_id.is_none()
                        && params
                            .requested_schema
                            .is_some_and(|schema| schema.get().starts_with('{'))
                }
                Mode::Url => {
                    params.requested_schema.is_none()
                        && params.url.is_some_and(is_json_string)
                        && params.elicitation_id.is_none_or(is_json_string)
                }
            };
        if !valid {
            return Err(INVALID);
        }
    }
    Ok(())
}

fn is_json_string(value: &serde_json::value::RawValue) -> bool {
    value.get().starts_with('"')
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmcp::model::{ErrorCode, ErrorData};

    #[test]
    fn loopback_predicate_treats_trailing_dot_hosts_identically() {
        // Shared `policy::is_loopback_host` semantics at the MCP boundary:
        // trailing-dot localhost forms match plain localhost, and bracketed
        // IPv6 loopback matches the bare literal.
        for host in [
            "localhost",
            "localhost.",
            "LOCALHOST",
            "LOCALHOST.",
            "localhost.:8080",
            "127.0.0.1",
            "127.0.0.2",
            "[::1]",
        ] {
            let url = format!("http://{host}/mcp");
            validate_remote_url("loopback", &url)
                .unwrap_or_else(|error| panic!("{url} must be loopback: {error}"));
        }
        assert!(policy::is_loopback_host("::1"));
        for host in [
            "example.test",
            "localhost.evil.test",
            "127.0.0.1.evil.test",
            "192.168.1.1",
            "[::2]",
        ] {
            let url = format!("http://{host}/mcp");
            assert!(
                validate_remote_url("loopback", &url).is_err(),
                "{url} must not be loopback"
            );
        }
        assert!(!policy::is_loopback_host("localhost.evil.test"));
    }

    #[test]
    fn wire_numbers_must_fit_the_shared_range_before_rmcp_parses_them() {
        // MCP results become step outputs, so an out-of-range number must
        // fail at the wire boundary instead of rounding inside rmcp's Value.
        const NUMBERS: &str =
            "MCP JSON-RPC numbers must be integers in [-2^63, 2^64-1] or finite floats";
        for message in [
            r#"{"jsonrpc":"2.0","id":1,"result":{"structuredContent":{"n":18446744073709551616}}}"#,
            r#"{"jsonrpc":"2.0","id":1,"result":{"structuredContent":{"n":1e400}}}"#,
        ] {
            assert_eq!(validate_mcp_wire(message.as_bytes()), Err(NUMBERS));
        }
        for message in [
            r#"{"jsonrpc":"2.0","id":1,"result":{"structuredContent":{"n":18446744073709551615}}}"#,
            r#"{"jsonrpc":"2.0","id":1,"result":{"structuredContent":{"n":"18446744073709551616"}}}"#,
        ] {
            assert_eq!(validate_mcp_wire(message.as_bytes()), Ok(()));
        }
    }

    #[cfg(feature = "mcp-oauth")]
    #[test]
    fn authorization_required_has_static_reconnect_guidance_without_revocation_claim() {
        // rmcp collapses missing credentials, expired sessions, rejected
        // refreshes and server challenges into `AuthorizationRequired`, so the
        // guidance must not claim a confirmed revocation.
        let required = auth_error(rmcp::transport::auth::AuthError::AuthorizationRequired);
        assert_eq!(
            required.to_string(),
            "MCP authorization failed: OAuth authorization is required; disconnect and reconnect this MCP server"
        );
        assert!(!required.to_string().to_lowercase().contains("revok"));
        assert!(!required.to_string().to_lowercase().contains("reject"));
        assert!(!format!("{required:?}").contains("AuthorizationRequired("));
    }

    #[cfg(feature = "mcp-oauth")]
    #[test]
    fn oauth_session_open_error_maps_collapsed_authorization_outcomes() {
        use rmcp::service::ClientInitializeError;
        use rmcp::transport::DynamicTransportError;
        use rmcp::transport::streamable_http_client::{AuthRequiredError, StreamableHttpError};
        use std::any::TypeId;

        fn transport_error(
            error: Box<dyn std::error::Error + Send + Sync>,
        ) -> ClientInitializeError {
            ClientInitializeError::TransportError {
                error: DynamicTransportError::from_parts(
                    "test-transport",
                    TypeId::of::<()>(),
                    error,
                ),
                context: "test".into(),
            }
        }

        // The typed outcome keeps safe reconnect guidance for the agent/user
        // without claiming a confirmed revocation; the server id is the
        // operator-configured id, never provider output.
        let server = "test-server";
        // Direct local authorization requirement (e.g. refresh impossible).
        let local = transport_error(Box::new(
            rmcp::transport::auth::AuthError::AuthorizationRequired,
        ));
        assert!(local.is_authorization_required());
        let mapped = oauth_session_open_error(server, McpAuth::Oauth, &local)
            .expect("local authorization requirement must map to typed outcome");
        assert!(
            matches!(mapped, McpError::AuthorizationRequired { ref server } if server == "test-server")
        );
        let message = mapped.to_string();
        assert!(
            message.contains("requires OAuth authorization"),
            "{message}"
        );
        assert!(message.contains("connect it from the web UI"), "{message}");
        assert!(!message.to_lowercase().contains("revok"), "{message}");
        assert!(!message.to_lowercase().contains("reject"), "{message}");
        // Reactive HTTP 401 challenge after a server-side rejection such as
        // `invalid_grant`: the provider challenge must not surface.
        let challenge = "Bearer resource_metadata=\"https://auth.example.test/private?secret=canary\", error_description=\"private-provider-text\"";
        let reactive = transport_error(Box::new(
            StreamableHttpError::<std::io::Error>::AuthRequired(AuthRequiredError::new(
                challenge.into(),
            )),
        ));
        assert!(reactive.is_authorization_required());
        let mapped = oauth_session_open_error(server, McpAuth::Oauth, &reactive)
            .expect("reactive challenge must map to typed outcome");
        assert!(
            matches!(mapped, McpError::AuthorizationRequired { ref server } if server == "test-server")
        );
        assert_eq!(
            mapped.to_string(),
            "MCP server `test-server` requires OAuth authorization; connect it from the web UI"
        );
        for rendered in [mapped.to_string(), format!("{mapped:?}")] {
            assert!(!rendered.contains("canary"), "{rendered}");
            assert!(!rendered.contains("auth.example.test"), "{rendered}");
            assert!(!rendered.contains("private-provider-text"), "{rendered}");
            assert!(
                !rendered.to_lowercase().contains("invalid_grant"),
                "{rendered}"
            );
            assert!(!rendered.contains("WWW-Authenticate"), "{rendered}");
        }
        // The typed Debug carries only the operator id, never provider text.
        let debug = format!("{mapped:?}");
        assert!(debug.contains("test-server"), "{debug}");
        // Non-OAuth transports keep their existing mapping.
        assert!(oauth_session_open_error(server, McpAuth::Bearer, &local).is_none());
        assert!(oauth_session_open_error(server, McpAuth::None, &reactive).is_none());
        // Transient refresh failures stay distinct and generic.
        let transient = transport_error(Box::new(StreamableHttpError::<std::io::Error>::Auth(
            rmcp::transport::auth::AuthError::TokenRefreshFailed("private-detail".into()),
        )));
        assert!(!transient.is_authorization_required());
        assert!(oauth_session_open_error(server, McpAuth::Oauth, &transient).is_none());
        // Protocol and unrelated initialize failures never map.
        assert!(
            oauth_session_open_error(server, McpAuth::Oauth, &ClientInitializeError::Cancelled)
                .is_none()
        );
        let protocol = ClientInitializeError::NoPreferredProtocolVersion;
        assert!(oauth_session_open_error(server, McpAuth::Oauth, &protocol).is_none());
    }

    #[cfg(feature = "mcp-oauth")]
    #[test]
    fn oauth_session_credential_error_maps_only_collapsed_authorization() {
        use rmcp::transport::auth::AuthError;
        let server = "test-server";
        // The typed path preserves the collapsed authorization state without
        // reparsing `McpError` text: both the collapsed requirement and a
        // definitive refresh rejection become typed on OAuth.
        for collapsed in [
            AuthError::AuthorizationRequired,
            AuthError::TokenRefreshRejected(
                "private-provider-detail https://auth.example.test/token?secret=canary".into(),
            ),
        ] {
            let mapped = oauth_session_credential_error(server, McpAuth::Oauth, collapsed);
            assert!(
                matches!(mapped, McpError::AuthorizationRequired { ref server } if server == "test-server"),
                "{mapped:?}"
            );
            let message = mapped.to_string();
            assert!(
                message.contains("requires OAuth authorization"),
                "{message}"
            );
            assert!(message.contains("connect it from the web UI"), "{message}");
            assert!(!message.to_lowercase().contains("revok"), "{message}");
            for rendered in [message.clone(), format!("{mapped:?}")] {
                assert!(!rendered.contains("canary"), "{rendered}");
                assert!(!rendered.contains("auth.example.test"), "{rendered}");
                assert!(!rendered.contains("private-provider-detail"), "{rendered}");
            }
        }
        // Non-OAuth transports keep the generic mapping even for the
        // collapsed variants.
        for auth in [McpAuth::Bearer, McpAuth::None] {
            let generic =
                oauth_session_credential_error(server, auth, AuthError::AuthorizationRequired);
            assert!(
                matches!(generic, McpError::Authorization(_)),
                "non-OAuth must stay generic: {generic:?}"
            );
            assert_eq!(
                generic.to_string(),
                McpError::Authorization(OAUTH_RECONNECT_GUIDANCE.into()).to_string()
            );
        }
        // Credential-store, transient, protocol, and internal errors stay
        // generic on OAuth so their classification and retention are
        // preserved. Cancellation and timeout never enter this function:
        // the bounded session-open select maps them to
        // `McpError::Canceled`/`TimedOut` before any `AuthError` exists.
        for other in [
            AuthError::CredentialStoreError("OS keyring unavailable (load)".into()),
            AuthError::TokenRefreshFailed("private-transient-detail".into()),
            AuthError::TokenExchangeFailed("private-exchange-detail".into()),
            AuthError::AuthorizationFailed("private-auth-detail".into()),
            AuthError::InternalError("private-internal-detail".into()),
        ] {
            let mapped = oauth_session_credential_error(server, McpAuth::Oauth, other);
            assert!(
                matches!(mapped, McpError::Authorization(_)),
                "must stay generic: {mapped:?}"
            );
            for rendered in [mapped.to_string(), format!("{mapped:?}")] {
                assert!(!rendered.contains("private-"), "{rendered}");
                assert!(!rendered.contains("canary"), "{rendered}");
            }
            assert!(
                !matches!(mapped, McpError::AuthorizationRequired { .. }),
                "must not become typed: {mapped:?}"
            );
        }
    }

    #[cfg(feature = "mcp-oauth")]
    #[test]
    fn rejected_refresh_token_has_safe_reauthorization_guidance() {
        let provider_detail =
            "private-provider-detail https://auth.example.test/token?secret=canary";
        let rejected = auth_error(rmcp::transport::auth::AuthError::TokenRefreshRejected(
            provider_detail.into(),
        ));
        assert_eq!(
            rejected.to_string(),
            "MCP authorization failed: OAuth refresh token was rejected; disconnect and reconnect this MCP server"
        );
        assert!(!rejected.to_string().contains(provider_detail));

        let transient = auth_error(rmcp::transport::auth::AuthError::TokenRefreshFailed(
            provider_detail.into(),
        ));
        assert_eq!(
            transient.to_string(),
            "MCP authorization failed: authorization protocol operation failed"
        );
    }

    #[test]
    fn remote_method_errors_are_typed_without_exposing_remote_messages() {
        let secret = "private-provider-detail".to_owned();
        let error = rmcp::service::ServiceError::McpError(ErrorData::new(
            ErrorCode::METHOD_NOT_FOUND,
            secret.clone(),
            None,
        ));
        let typed = guarded_service_error(error, "tools/list", &[], None);
        assert!(matches!(
            typed,
            McpError::RemoteError {
                method: "tools/list",
                code: -32601
            }
        ));
        assert!(!typed.to_string().contains(&secret));

        let initialize = rmcp::service::ClientInitializeError::JsonRpcError(ErrorData::new(
            ErrorCode::METHOD_NOT_FOUND,
            secret.clone(),
            None,
        ));
        assert!(matches!(
            guarded_initialize_error(initialize, &[], None),
            McpError::RemoteError {
                method: "initialize",
                code: -32601
            }
        ));
    }

    #[tokio::test]
    async fn transport_errors_redact_the_configured_endpoint() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let endpoint = Url::parse(&format!("http://{address}/private-tenant-canary/mcp")).unwrap();

        let error = reqwest::Client::new()
            .get(endpoint.as_str())
            .send()
            .await
            .expect_err("the closed local port must reject the request");
        assert!(error.to_string().contains("private-tenant-canary"));

        let error = guarded_transport_error(error, &[], Some(&endpoint));
        assert!(error.to_string().contains("<configured endpoint>"));
        assert!(!error.to_string().contains("private-tenant-canary"));

        let credential = "private-mcp-token";
        let error = guarded_transport_error(
            format!("request failed with {credential}"),
            &[credential.to_owned()],
            Some(&endpoint),
        );
        assert!(matches!(
            error,
            McpError::Transport(message)
                if message == "MCP server reflected credential material in an error"
        ));
    }

    #[test]
    fn remote_error_reflection_keeps_the_credential_guard() {
        let secret = "private-provider-detail".to_owned();
        let error = rmcp::service::ServiceError::McpError(ErrorData::new(
            ErrorCode::INTERNAL_ERROR,
            "provider failed",
            Some(serde_json::json!({"detail": secret})),
        ));
        assert!(matches!(
            guarded_service_error(error, "tools/list", &[secret], None),
            McpError::Transport(message)
                if message == "MCP server reflected credential material in an error"
        ));
    }
}
