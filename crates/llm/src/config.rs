use policy::MAX_CREDENTIAL_FILE_BYTES;
use policy::credential_like_name;
use policy::is_loopback_host;
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs::File;
#[cfg(unix)]
use std::fs::OpenOptions;
use std::io::Read;
use std::path::Path;
use url::Url;

pub(crate) fn is_env_name(name: &str) -> bool {
    !name.is_empty()
        && name.chars().enumerate().all(|(index, character)| {
            character.is_ascii_uppercase()
                || character == '_'
                || (index > 0 && character.is_ascii_digit())
        })
}

pub(crate) fn is_provider_id(id: &str) -> bool {
    !id.is_empty()
        && id.chars().all(|character| {
            character.is_ascii_lowercase()
                || character.is_ascii_digit()
                || matches!(character, '.' | '_' | '-')
        })
}

/// Recursively scans JSON strings and keys, allowing exact-only short matches.
pub(crate) fn json_contains_credential(
    value: &Value,
    credential: &str,
    substring_threshold: usize,
) -> bool {
    match value {
        Value::String(text) if credential.len() < substring_threshold => text == credential,
        Value::String(text) => text.contains(credential),
        Value::Array(values) => values
            .iter()
            .any(|value| json_contains_credential(value, credential, substring_threshold)),
        Value::Object(values) => values.iter().any(|(key, value)| {
            (credential.len() >= substring_threshold && key.contains(credential))
                || json_contains_credential(value, credential, substring_threshold)
        }),
        _ => false,
    }
}

pub(crate) fn interpolate_env(value: &str) -> Result<String, String> {
    let mut result = String::new();
    let mut rest = value;
    while let Some(start) = rest.find('{') {
        let Some(close_offset) = rest[start..].find('}') else {
            return Err("unclosed `{` environment placeholder".into());
        };
        let end = start + close_offset;
        let name = &rest[start + 1..end];
        if !is_env_name(name) {
            return Err(format!("invalid environment placeholder `{{{name}}}`"));
        }
        let value = std::env::var(name)
            .map_err(|_| format!("set `{name}` before running the generator"))?;
        result.push_str(&rest[..start]);
        result.push_str(&value);
        rest = &rest[end + 1..];
    }
    result.push_str(rest);
    Ok(result)
}

pub(crate) fn normalize_url_placeholders(value: &str) -> String {
    let mut normalized = String::with_capacity(value.len());
    let mut rest = value;
    while let Some(start) = rest.find('{') {
        normalized.push_str(&rest[..start]);
        let Some(close_offset) = rest[start..].find('}') else {
            normalized.push_str(&rest[start..]);
            return normalized;
        };
        normalized.push_str("placeholder");
        rest = &rest[start + close_offset + 1..];
    }
    normalized.push_str(rest);
    normalized
}

pub(crate) fn credential_placeholder(value: &str, credential_env: Option<&str>) -> Option<String> {
    let mut rest = value;
    while let Some(start) = rest.find('{') {
        let close_offset = rest[start..].find('}')?;
        let name = &rest[start + 1..start + close_offset];
        if credential_env.is_some_and(|credential_env| name == credential_env)
            || credential_like_name(name)
        {
            return Some(name.to_owned());
        }
        rest = &rest[start + close_offset + 1..];
    }
    None
}

pub(crate) fn validate_query_parameters(
    query: &BTreeMap<String, String>,
    credential_env: Option<&str>,
) -> Result<(), String> {
    for (key, value) in query {
        if credential_env.is_some_and(|credential_env| key == credential_env)
            || credential_like_name(key)
        {
            return Err(format!(
                "query parameter `{key}` must not carry credentials"
            ));
        }
        if let Some(name) = credential_placeholder(value, credential_env) {
            return Err(format!(
                "query parameter `{key}` must not interpolate credential environment variable `{name}`"
            ));
        }
    }
    Ok(())
}

pub(crate) fn validate_base_url(raw: &str, requires_credential: bool) -> Result<Url, String> {
    let url = Url::parse(raw).map_err(|_| "base_url is not a valid URL".to_owned())?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("base_url must use the http or https scheme".into());
    }
    if url.host_str().is_none() {
        return Err("base_url must include a host".into());
    }
    if has_url_userinfo(&url) {
        return Err("base_url must not include userinfo".into());
    }
    if url.query().is_some() {
        return Err("base_url must not include a query".into());
    }
    if url.fragment().is_some() {
        return Err("base_url must not include a fragment".into());
    }
    if requires_credential
        && url.scheme() == "http"
        && !url.host_str().is_some_and(is_loopback_host)
    {
        return Err("credentialed http base_url is only permitted for loopback hosts".into());
    }
    Ok(url)
}

pub(crate) fn read_credential_file(path: &Path) -> Result<String, String> {
    if !path.is_absolute() {
        return Err("path must be absolute".into());
    }
    let metadata = std::fs::symlink_metadata(path)
        .map_err(|error| format!("cannot inspect `{}`: {error}", path.display()))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err("path must be a regular non-symlink file".into());
    }
    if metadata.len() > MAX_CREDENTIAL_FILE_BYTES {
        return Err(format!("file exceeds {MAX_CREDENTIAL_FILE_BYTES} bytes"));
    }
    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err("file permissions must not grant group or other access".into());
        }
        let mut options = OpenOptions::new();
        options
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC);
        options
            .open(path)
            .map_err(|error| format!("cannot open safely: {error}"))?
    };
    #[cfg(not(unix))]
    let file = File::open(path).map_err(|error| format!("cannot open: {error}"))?;

    read_open_credential_file(file)
}

fn read_open_credential_file(file: File) -> Result<String, String> {
    let metadata = file
        .metadata()
        .map_err(|error| format!("cannot inspect after opening: {error}"))?;
    if !metadata.is_file() || metadata.len() > MAX_CREDENTIAL_FILE_BYTES {
        return Err(format!(
            "file must be regular and no larger than {MAX_CREDENTIAL_FILE_BYTES} bytes"
        ));
    }
    let mut bytes = Vec::new();
    file.take(MAX_CREDENTIAL_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("cannot read: {error}"))?;
    if bytes.len() as u64 > MAX_CREDENTIAL_FILE_BYTES {
        return Err(format!("file exceeds {MAX_CREDENTIAL_FILE_BYTES} bytes"));
    }
    let value = String::from_utf8(bytes).map_err(|_| "file is not valid UTF-8".to_owned())?;
    let value = value
        .strip_suffix("\r\n")
        .or_else(|| value.strip_suffix('\n'))
        .unwrap_or(&value)
        .to_owned();
    if value.is_empty() {
        return Err("file is empty".into());
    }
    Ok(value)
}

fn has_url_userinfo(url: &Url) -> bool {
    if !url.username().is_empty() || url.password().is_some() {
        return true;
    }

    // `Url::username` cannot distinguish a missing username from an empty
    // userinfo component (`https://@example.test`). Inspect only the
    // authority portion so an `@` in the path does not count as userinfo.
    url.as_str()
        .split_once("://")
        .and_then(|(_, rest)| rest.split(['/', '?', '#']).next())
        .is_some_and(|authority| authority.contains('@'))
}

// Collect a complete body or reject it; never expose an accepted JSON prefix
// of an oversized response. Callers retain their own error classification.
pub(crate) enum BodyReadError {
    Http(reqwest::Error),
    Overflow,
    Limit,
}

pub(crate) async fn read_body_bounded(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, BodyReadError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(BodyReadError::Http)? {
        let len = body
            .len()
            .checked_add(chunk.len())
            .ok_or(BodyReadError::Overflow)?;
        if len > limit {
            return Err(BodyReadError::Limit);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentialed_http_allows_unified_loopback_spellings() {
        // Shared `policy::is_loopback_host` semantics at the LLM boundary:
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
            let url = format!("http://{host}/models");
            validate_base_url(&url, true)
                .unwrap_or_else(|error| panic!("{url} must be loopback: {error}"));
        }
        assert!(is_loopback_host("::1"));
        for host in [
            "example.test",
            "localhost.evil.test",
            "127.0.0.1.evil.test",
            "192.168.1.1",
            "[::2]",
        ] {
            let url = format!("http://{host}/models");
            assert!(
                validate_base_url(&url, true).is_err(),
                "{url} must not be loopback"
            );
        }
        assert!(!is_loopback_host("localhost.evil.test"));
    }
}
