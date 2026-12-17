//! Deployable OIDC inputs for standalone subscription authentication.
//!
//! Issuer, resource, scopes and client identifiers are deployment policy read
//! from the provider registry. Validation that preserves issuer anchoring and
//! safe wire values is mechanism and stays here.

use serde::Deserialize;
use url::Url;

const MAX_VALUE_BYTES: usize = 256;
const MAX_SCOPES: usize = 32;

/// Optional values from a deployment's `[subscription_auth]` table.
/// Missing fields inherit from the complete shipped table in `providers.toml`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SubscriptionAuthOverrides {
    pub issuer: Option<String>,
    pub resource: Option<String>,
    pub scopes: Option<Vec<String>>,
    pub registration_client_id: Option<String>,
    pub client_id_hint: Option<String>,
}

impl SubscriptionAuthOverrides {
    /// Validate supplied values before they can influence an OIDC request.
    pub fn validate(&self) -> Result<(), String> {
        validate_optional_url("issuer", self.issuer.as_deref())?;
        validate_optional_url("resource", self.resource.as_deref())?;
        validate_value(
            "registration_client_id",
            self.registration_client_id.as_deref(),
        )?;
        validate_value("client_id_hint", self.client_id_hint.as_deref())?;
        if let Some(scopes) = &self.scopes {
            validate_scopes(scopes)?;
        }
        Ok(())
    }
}

/// Fully resolved OIDC policy passed to the authentication flow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionAuthConfig {
    issuer: String,
    resource: String,
    scopes: Vec<String>,
    registration_client_id: String,
    client_id_hint: String,
}

impl SubscriptionAuthConfig {
    /// Build the shipped configuration from a complete `[subscription_auth]`
    /// table in the embedded provider registry. No policy values are supplied
    /// by this code; a missing key is a malformed shipped registry.
    pub fn from_complete(overrides: &SubscriptionAuthOverrides) -> Result<Self, String> {
        let config = Self {
            issuer: required("issuer", overrides.issuer.as_deref())?,
            resource: required("resource", overrides.resource.as_deref())?,
            scopes: overrides
                .scopes
                .clone()
                .ok_or_else(|| "shipped subscription_auth must specify scopes".to_owned())?,
            registration_client_id: required(
                "registration_client_id",
                overrides.registration_client_id.as_deref(),
            )?,
            client_id_hint: required("client_id_hint", overrides.client_id_hint.as_deref())?,
        };
        config.validate()?;
        Ok(config)
    }

    /// Apply only explicitly configured values over the shipped policy and
    /// reject any invalid result before it reaches the OIDC adapter.
    pub fn with_overrides(
        defaults: &Self,
        overrides: &SubscriptionAuthOverrides,
    ) -> Result<Self, String> {
        overrides.validate()?;
        let config = Self {
            issuer: overrides
                .issuer
                .clone()
                .unwrap_or_else(|| defaults.issuer.clone()),
            resource: overrides
                .resource
                .clone()
                .unwrap_or_else(|| defaults.resource.clone()),
            scopes: overrides
                .scopes
                .clone()
                .unwrap_or_else(|| defaults.scopes.clone()),
            registration_client_id: overrides
                .registration_client_id
                .clone()
                .unwrap_or_else(|| defaults.registration_client_id.clone()),
            client_id_hint: overrides
                .client_id_hint
                .clone()
                .unwrap_or_else(|| defaults.client_id_hint.clone()),
        };
        config.validate()?;
        Ok(config)
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    pub fn resource(&self) -> &str {
        &self.resource
    }

    pub fn scopes(&self) -> Vec<String> {
        self.scopes.clone()
    }

    pub fn registration_client_id(&self) -> &str {
        &self.registration_client_id
    }

    pub fn client_id_hint(&self) -> &str {
        &self.client_id_hint
    }

    /// Refuse values that could turn an issuer-anchored OIDC flow into a
    /// resource-rooted or credential-leaking one. Endpoints remain discovered
    /// under the configured issuer's HTTPS origin.
    fn validate(&self) -> Result<(), String> {
        validate_required_url("issuer", &self.issuer)?;
        validate_required_url("resource", &self.resource)?;
        validate_required_value("registration_client_id", &self.registration_client_id)?;
        validate_required_value("client_id_hint", &self.client_id_hint)?;
        validate_scopes(&self.scopes)
    }
}

fn required(field: &str, value: Option<&str>) -> Result<String, String> {
    value
        .map(str::to_owned)
        .ok_or_else(|| format!("shipped subscription_auth must specify {field}"))
}

fn validate_optional_url(field: &str, value: Option<&str>) -> Result<(), String> {
    let Some(value) = value else { return Ok(()) };
    validate_required_url(field, value)
}

fn validate_required_url(field: &str, value: &str) -> Result<(), String> {
    validate_required_value(field, value)?;
    let Ok(url) = Url::parse(value) else {
        return Err(format!("subscription_auth {field} must be a valid URL"));
    };
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(format!(
            "subscription_auth {field} must be an HTTPS URL without credentials, query or fragment"
        ));
    }
    Ok(())
}

fn validate_required_value(field: &str, value: &str) -> Result<(), String> {
    if value.is_empty() || value.len() > MAX_VALUE_BYTES || value.chars().any(char::is_control) {
        return Err(format!(
            "subscription_auth {field} must contain 1..={MAX_VALUE_BYTES} bytes without control characters"
        ));
    }
    Ok(())
}

fn validate_value(field: &str, value: Option<&str>) -> Result<(), String> {
    let Some(value) = value else { return Ok(()) };
    validate_required_value(field, value)
}

fn validate_scopes(scopes: &[String]) -> Result<(), String> {
    if scopes.is_empty() || scopes.len() > MAX_SCOPES {
        return Err(format!(
            "subscription_auth scopes must contain 1..={MAX_SCOPES} entries"
        ));
    }
    for scope in scopes {
        validate_required_value("scope", scope)?;
        if scope.chars().any(char::is_whitespace) {
            return Err("subscription_auth scope must not contain whitespace".into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validation_keeps_https_issuer_anchor_and_bounded_values() {
        for text in [
            r#"{"issuer":"http://issuer.example"}"#,
            r#"{"issuer":"https://user@issuer.example"}"#,
            r#"{"issuer":"https://issuer.example/path?x=1"}"#,
            r#"{"resource":"http://api.example"}"#,
            r#"{"registration_client_id":""}"#,
            r#"{"client_id_hint":"bad\nname"}"#,
            r#"{"scopes":[]}"#,
            r#"{"scopes":["bad scope"]}"#,
        ] {
            let overrides: SubscriptionAuthOverrides = serde_json::from_str(text).unwrap();
            assert!(overrides.validate().is_err(), "accepted {text}");
        }
    }
}
