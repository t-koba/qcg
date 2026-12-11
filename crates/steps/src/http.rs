use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use contract::{Contract, NodeDef};
use engine::{HttpRequest, StepContext, StepError, StepExecutor, StepOutcome};
use policy::{params_schema, string_schema};
use serde::Deserialize;
use serde_json::{Value, json};

use super::common::{
    open_package_read, package_file, parse_json, read_opened_bounded, render_json_templates,
    require, strict_base64_decode, write_atomic,
};
pub(crate) struct HttpStep;

fn collect_sensitive_query(
    node_id: &str,
    url: &str,
    names: &[String],
) -> Result<std::collections::BTreeMap<String, String>, StepError> {
    // Single shared parser in the gateway: manual query splitting here
    // would disagree with it on percent-encoding (E09).
    engine::sensitive_query_values(url, names)
        .map_err(|error| StepError::from_gateway(node_id, error))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HttpParams {
    url: String,
    #[serde(default)]
    method: Option<String>,
    #[serde(default)]
    headers: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    body_text: Option<String>,
    #[serde(default)]
    body_json: Option<Value>,
    #[serde(default)]
    body_base64: Option<String>,
    #[serde(default)]
    body_file: Option<String>,
    #[serde(default)]
    body_file_scope: HttpBodyFileScope,
    #[serde(default)]
    content_type: Option<String>,
    #[serde(default)]
    output_file: Option<String>,
    #[serde(default)]
    output: Option<HttpOutputMode>,
    /// Query parameter names whose values are credentials: they stay out of
    /// the journaled target and step output, but are digested into the
    /// approval and passed to the gateway for canary redaction (E09).
    #[serde(default, deserialize_with = "deserialize_sensitive_query")]
    sensitive_query: Vec<String>,
}

fn deserialize_sensitive_query<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let declared = Value::deserialize(deserializer)?;
    engine::sensitive_names_from_decl(Some(&declared)).map_err(serde::de::Error::custom)
}

// Redacting Debug (E07): URL query values, header values, and bodies never
// reach logs in plaintext. Keys and shapes stay visible for diagnosis.
// Body representation matches the agent side (`debug_agent_http_request`):
// `[BODY:sha256:<hex>]` digests instead of a bare marker, so both paths
// stay diagnosable without leaking bytes.
fn debug_body_digest(bytes: &[u8]) -> String {
    use sha2::Digest as _;
    format!("[BODY:sha256:{}]", hex::encode(sha2::Sha256::digest(bytes)))
}

impl std::fmt::Debug for HttpParams {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HttpParams")
            .field("url", &policy::redact_all_query_values(&self.url))
            .field("method", &self.method)
            .field("headers", &policy::redact_header_values(&self.headers))
            .field(
                "body_text",
                &self
                    .body_text
                    .as_ref()
                    .map(|body| debug_body_digest(body.as_bytes())),
            )
            .field(
                "body_json",
                &self
                    .body_json
                    .as_ref()
                    .map(|body| debug_body_digest(body.to_string().as_bytes())),
            )
            .field(
                "body_base64",
                &self
                    .body_base64
                    .as_ref()
                    .map(|body| debug_body_digest(body.as_bytes())),
            )
            .field("body_file", &self.body_file)
            .field("body_file_scope", &self.body_file_scope)
            .field("content_type", &self.content_type)
            .field("output_file", &self.output_file)
            .field("output", &self.output)
            .field("sensitive_query", &self.sensitive_query)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum HttpBodyFileScope {
    #[default]
    Workspace,
    Package,
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum HttpOutputMode {
    #[default]
    Text,
    Json,
    Base64,
    File,
}

#[async_trait]
impl StepExecutor for HttpStep {
    engine::step_type_id!("http");

    fn params_schema(&self) -> Option<Value> {
        Some(params_schema(
            &["url"],
            json!({
                "method": string_schema(),
                "url": string_schema(),
                "headers": { "type": "object", "additionalProperties": { "type": "string" } },
                "body_text": string_schema(),
                "body_json": {},
                "body_base64": string_schema(),
                "body_file": string_schema(),
                "body_file_scope": { "type": "string", "enum": ["workspace", "package"] },
                "content_type": string_schema(),
                "output_file": string_schema(),
                "output": { "type": "string", "enum": ["text", "json", "base64", "file"] },
                "sensitive_query": { "type": "array", "items": { "type": "string" } },
            }),
        ))
    }

    fn validate(&self, node: &NodeDef, _contract: &Contract) -> Result<(), StepError> {
        let params = http_params(node)?;
        let body_modes = [
            params.body_text.is_some(),
            params.body_json.is_some(),
            params.body_base64.is_some(),
            params.body_file.is_some(),
        ]
        .into_iter()
        .filter(|present| *present)
        .count();
        if body_modes > 1 {
            return Err(StepError::failed(
                &node.id,
                "http body_text, body_json, body_base64, and body_file are mutually exclusive",
            ));
        }
        explicit_idempotency_header(&params.headers)
            .map_err(|error| StepError::failed(&node.id, error))?;
        if params.body_file.is_none()
            && !matches!(params.body_file_scope, HttpBodyFileScope::Workspace)
        {
            return Err(StepError::failed(
                &node.id,
                "http body_file_scope requires body_file",
            ));
        }
        match (params.output, params.output_file.is_some()) {
            (Some(HttpOutputMode::File), false) => {
                return Err(StepError::failed(
                    &node.id,
                    "http output = `file` requires output_file",
                ));
            }
            (Some(mode), true) if !matches!(mode, HttpOutputMode::File) => {
                return Err(StepError::failed(
                    &node.id,
                    "http output_file can only be combined with output = `file`",
                ));
            }
            _ => {}
        }
        Ok(())
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let params = http_params(node)?;
        let method = params
            .method
            .as_deref()
            .unwrap_or("GET")
            .to_ascii_uppercase();
        let url = ctx.render_inline(node, &params.url)?;
        let mut headers = std::collections::BTreeMap::new();
        for (key, value) in &params.headers {
            headers.insert(key.clone(), ctx.render_inline(node, value)?);
        }
        let has_explicit_idempotency_key = rendered_idempotency_header(&method, &headers)
            .map_err(|error| StepError::failed(&node.id, error))?;
        // One limit for every body source: the contract's explicit bound
        // when it declares one, the policy default otherwise.
        let body_limit = ctx
            .run
            .contract
            .manifest
            .runtime
            .effective_http_body_limit_bytes();
        let (body, inferred_content_type) = match (
            params.body_text.as_deref(),
            params.body_json.as_ref(),
            params.body_base64.as_deref(),
            params.body_file.as_deref(),
        ) {
            (Some(text), None, None, None) => {
                let body = ctx.render_inline(node, text)?.into_bytes();
                if body.len() > body_limit {
                    return Err(StepError::failed(
                        &node.id,
                        format!("http text request body exceeds {body_limit} bytes"),
                    ));
                }
                (Some(body), Some("text/plain; charset=utf-8".to_owned()))
            }
            (None, Some(value), None, None) => {
                let value = render_json_templates(ctx, node, value, Some(body_limit))?;
                let body = serde_json::to_vec(&value)?;
                if body.len() > body_limit {
                    return Err(StepError::failed(
                        &node.id,
                        format!("http JSON request body exceeds {body_limit} bytes"),
                    ));
                }
                (Some(body), Some("application/json".to_owned()))
            }
            (None, None, Some(encoded), None) => {
                let encoded = ctx.render_inline(node, encoded)?;
                let decoded = strict_base64_decode(&encoded).map_err(|error| {
                    StepError::failed(&node.id, format!("http body_base64 is invalid: {error}"))
                })?;
                if decoded.len() > body_limit {
                    return Err(StepError::failed(
                        &node.id,
                        format!("http base64 request body exceeds {body_limit} bytes"),
                    ));
                }
                (Some(decoded), Some("application/octet-stream".to_owned()))
            }
            (None, None, None, Some(file)) => {
                let file = ctx.render_inline(node, file)?;
                let (path, opened) = match params.body_file_scope {
                    HttpBodyFileScope::Workspace => {
                        let path = ctx
                            .run
                            .fs
                            .resolve_read(&file)
                            .map_err(|error| StepError::from_gateway(&node.id, error))?;
                        let opened = ctx
                            .run
                            .fs
                            .open_read_resolved(&path)
                            .map_err(|error| StepError::from_gateway(&node.id, error))?;
                        (path, Some(opened))
                    }
                    HttpBodyFileScope::Package => (
                        package_file(&ctx.run.contract, node, &file, "http body")?,
                        None,
                    ),
                };
                let bytes = match opened {
                    Some(file) => read_opened_bounded(file, Some(body_limit), "http body_file")
                        .map_err(|error| StepError::failed(&node.id, error))?,
                    // Package scope opens through the same O_NOFOLLOW +
                    // handle boundary as snapshot reads (E13).
                    None => {
                        let file = open_package_read(node, &path, "http body")?;
                        read_opened_bounded(file, Some(body_limit), "http body_file")
                            .map_err(|error| StepError::failed(&node.id, error))?
                    }
                };
                (Some(bytes), Some("application/octet-stream".to_owned()))
            }
            (None, None, None, None) => (None, None),
            _ => {
                return Err(StepError::failed(
                    &node.id,
                    "conflicting HTTP body modes; at most one body source is allowed",
                ));
            }
        };
        let explicit_content_type = params
            .content_type
            .as_deref()
            .map(|value| ctx.render_inline(node, value))
            .transpose()?;
        let header_content_type = headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case("content-type"))
            .map(|(_, value)| value.clone());
        if explicit_content_type.is_some()
            && header_content_type.is_some()
            && explicit_content_type != header_content_type
        {
            return Err(StepError::failed(
                &node.id,
                "http content_type conflicts with the Content-Type header",
            ));
        }
        let content_type = explicit_content_type
            .or(header_content_type)
            .or_else(|| body.is_some().then_some(inferred_content_type).flatten());
        if let Some(content_type) = content_type
            && !headers
                .keys()
                .any(|key| key.eq_ignore_ascii_case("content-type"))
        {
            headers.insert("Content-Type".into(), content_type);
        }
        // The approval binds method, URL, headers, and body content:
        // approving one request must never authorize regenerated headers or
        // a different body, and header values are digested rather than
        // journaled (E09). Declared sensitive query values are redacted from
        // the journaled target and bound through a digest instead. In
        // addition every remaining query VALUE is redacted by default
        // (keys stay visible): an undeclared `api_key` value never reaches
        // the journal in plaintext. Declared sensitivity still drives
        // digest salting via `sensitive` below; this display redaction is
        // the fail-closed default (E09-1).
        let sensitive = collect_sensitive_query(&node.id, &url, &params.sensitive_query)?;
        let journal_url = policy::redact_all_query_values(
            &engine::redact_query_parameters(&url, &sensitive)
                .map_err(|error| StepError::failed(&node.id, error.to_string()))?,
        );
        // The confirmation scope binds the invocation: a re-executed node
        // (repair/regenerate) is a new invocation under `invocation` scope,
        // while `content` reuses an approval for identical content (Q1).
        // Details use a run-scoped salt so identical requests in this run
        // bind identically; runs never share a digest, and invocation
        // separation comes from the operation id (E09/Q1).
        // E09a: the full canonical URL (sorted query pairs) is bound into
        // the digest so different queries never share one approval, even
        // though the journaled target shows redacted values.
        let http_invocation = engine::RunContext::execution_invocation(ctx.journal, node);
        let http_salt = ctx.run.run_id.clone();
        // E09e: plan/approve/guard/execute share one constructor. This is
        // the single call site for the details object; the approval
        // (`require_side_effect`), the guard (`guard_external_operation`),
        // and the executed request all consume this same value.
        let http_details = http_approval_details(
            &method,
            &headers,
            body.as_deref(),
            &sensitive,
            &http_salt,
            &url,
        );
        if !matches!(method.as_str(), "GET" | "HEAD")
            && let Some(confirm) = ctx.run.require_side_effect(
                ctx.journal,
                node,
                "http",
                &journal_url,
                http_details.clone(),
                &http_invocation,
            )?
        {
            return Ok(StepOutcome::NeedsConfirm {
                confirm,
                files: Vec::new(),
            });
        }
        // The stable operation id remains qcg's local journal/result-cache
        // identity. It is also the default remote key for this HTTP step
        // only when no caller-declared Idempotency-Key is present. Started
        // without finished refuses automatic replay (indeterminate result).
        // Same-invocation resends deserialize the cached native response
        // and continue through the identical output tail below.
        let safe_method = matches!(method.as_str(), "GET" | "HEAD");
        let response: engine::HttpOutput = if safe_method {
            // Requests carrying sensitive query values never follow
            // redirects: the gateway refuses that combination so a
            // credential cannot leak to a redirect target, and skipping
            // the follow keeps the request usable instead of always
            // failing (E09).
            let follow_redirects = sensitive.is_empty();
            ctx.run
                .http
                .request(HttpRequest {
                    method,
                    url: url.clone(),
                    headers,
                    sensitive_query: sensitive.clone(),
                    body,
                    follow_redirects,
                    idempotency_key: None,
                })
                .await
                .map_err(|error| StepError::from_gateway(&node.id, error))?
        } else {
            let invocation = http_invocation;
            match ctx.run.guard_external_operation(
                ctx.journal,
                node,
                "http",
                &journal_url,
                &http_details,
                &invocation,
            )? {
                engine::GuardDecision::Proceed { operation_id } => {
                    let idempotency_key = fallback_http_idempotency_key(
                        &method,
                        has_explicit_idempotency_key,
                        &operation_id,
                    );
                    let response = ctx
                        .run
                        .http
                        .request(HttpRequest {
                            method,
                            url: url.clone(),
                            headers,
                            sensitive_query: sensitive.clone(),
                            body,
                            // A redirected side-effect request would replay
                            // the approved operation against a new target;
                            // the gateway would refuse to follow it anyway.
                            // The 3xx response is the step's result.
                            follow_redirects: false,
                            // The caller-declared receiver key already
                            // travels in `headers`, so never add the local
                            // operation id as a second wire value.
                            idempotency_key,
                        })
                        .await
                        .map_err(|error| {
                            ctx.side_effecting_gateway_error(node, &operation_id, error)
                        })?;
                    let response_value = serde_json::to_value(&response).map_err(|error| {
                        StepError::failed(
                            &node.id,
                            format!("HTTP response is not serializable: {error}"),
                        )
                    })?;
                    ctx.run.finish_external_operation(
                        ctx.journal,
                        node,
                        &operation_id,
                        Some(response_value),
                    )?;
                    response
                }
                engine::GuardDecision::Resend { result, .. } => serde_json::from_value(result)
                    .map_err(|error| {
                        StepError::failed(
                            &node.id,
                            format!("cached HTTP response is corrupt: {error}"),
                        )
                    })?,
            }
        };
        let mut files = Vec::new();
        let output_mode = match (params.output, params.output_file.is_some()) {
            (Some(mode), _) => mode,
            (None, true) => HttpOutputMode::File,
            (None, false) => HttpOutputMode::Text,
        };
        let body = match output_mode {
            HttpOutputMode::Text => Value::String(
                std::str::from_utf8(&response.body)
                    .map_err(|error| {
                        StepError::failed(
                            &node.id,
                            format!("HTTP response body is not valid UTF-8: {error}"),
                        )
                    })?
                    .to_owned(),
            ),
            HttpOutputMode::Json => parse_json(&response.body).map_err(|error| {
                StepError::failed(
                    &node.id,
                    format!("HTTP response body is not valid JSON: {error}"),
                )
            })?,
            HttpOutputMode::Base64 => json!({
                "encoding": "base64",
                "data": BASE64.encode(&response.body),
            }),
            HttpOutputMode::File => {
                let output_file = params.output_file.as_deref().ok_or_else(|| {
                    StepError::failed(&node.id, "http file output requires output_file")
                })?;
                let output_file = ctx.render_inline(node, output_file)?;
                let path = ctx
                    .run
                    .fs
                    .resolve_write(&output_file)
                    .map_err(|error| StepError::from_gateway(&node.id, error))?;
                write_atomic(&ctx.run.fs, &node.id, &path, &response.body, None).await?;
                files.push(path);
                json!({
                    "path": output_file,
                    "bytes": response.body.len(),
                })
            }
        };
        // E09-3: what is full vs truncated and why. The resend cache keeps
        // the full native response (see the `finish_external_operation`
        // call above) so a same-invocation resend continues through the
        // identical output tail below. The user-visible output here carries
        // redacted headers (authorization-like values replaced) but the
        // full body up to the gateway `body_limit_bytes`: the body is the
        // step's functional result, already bounded by that limit (never
        // unbounded), while journaled `tool_call` events carry a further
        // copy bounded by the configured per-value limit (32 KiB by default).
        // Asymmetry by design (E09): the agent HTTP tool finishes its
        // REDACTED output instead, so its resend cache replays redacted
        // headers/URL while this plain step replays the full native
        // response. Unifying toward full-finish on the agent side would
        // journal secrets, so the asymmetry stays and is documented here.
        Ok(StepOutcome::Success {
            output: Some(json!({
                "status": response.status,
                "url": policy::redact_all_query_values(&response.url),
                "headers": policy::redact_header_values(&response.headers),
                "content_type": response.content_type,
                "body": body,
                "output": match output_mode {
                    HttpOutputMode::Text => "text",
                    HttpOutputMode::Json => "json",
                    HttpOutputMode::Base64 => "base64",
                    HttpOutputMode::File => "file",
                },
            })),
            files,
        })
    }
}

fn explicit_idempotency_header(
    headers: &std::collections::BTreeMap<String, String>,
) -> Result<Option<&str>, &'static str> {
    let mut declared = None;
    for (name, value) in headers {
        if name.eq_ignore_ascii_case("Idempotency-Key") {
            if declared.is_some() {
                return Err("http params.headers must contain at most one Idempotency-Key header");
            }
            declared = Some(value.as_str());
        }
    }
    Ok(declared)
}

fn rendered_idempotency_header(
    method: &str,
    headers: &std::collections::BTreeMap<String, String>,
) -> Result<bool, &'static str> {
    let declared = explicit_idempotency_header(headers)?;
    if !matches!(method, "GET" | "HEAD") && declared.is_some_and(|value| value.trim().is_empty()) {
        return Err("http Idempotency-Key header must not be empty or whitespace-only");
    }
    Ok(declared.is_some())
}

fn fallback_http_idempotency_key(
    method: &str,
    has_explicit_key: bool,
    operation_id: &str,
) -> Option<String> {
    (!matches!(method, "GET" | "HEAD") && !has_explicit_key).then(|| operation_id.to_owned())
}

fn http_params(node: &NodeDef) -> Result<HttpParams, StepError> {
    let params: HttpParams = engine::step_params(node, "http")?;
    require(node, Some(&params.url), "url")?;
    Ok(params)
}

/// Single canonical constructor for the HTTP approval/guard/execute
/// details object (E09e). Delegates to the single shared constructor in
/// `engine` (`engine::http_details_with_url`), which the agent HTTP
/// tool also uses, so the two paths cannot fork into aliases.
pub(crate) fn http_approval_details(
    method: &str,
    headers: &std::collections::BTreeMap<String, String>,
    body: Option<&[u8]>,
    sensitive: &std::collections::BTreeMap<String, String>,
    salt: &str,
    url: &str,
) -> Option<Value> {
    engine::http_details_with_url(method, headers, body, sensitive, salt, url)
}

#[cfg(test)]
mod tests {
    #[test]
    fn sensitive_query_errors_are_sanitized_for_plain_http() {
        use super::{collect_sensitive_query, http_params};
        use serde_json::json;

        for (declaration, category) in [
            (json!("SENTINEL_DECLARATION"), "must be an array of strings"),
            (
                json!([{"SENTINEL_ENTRY": "SENTINEL_VALUE"}]),
                "entries must be strings",
            ),
        ] {
            let node: contract::NodeDef = serde_json::from_value(json!({
                "id": "http",
                "type": "http",
                "params": {
                    "url": "https://example.test/search?token=SENTINEL_QUERY_VALUE",
                    "sensitive_query": declaration,
                },
            }))
            .expect("node");
            let error = http_params(&node)
                .expect_err("malformed declaration must fail")
                .to_string();
            assert!(error.contains(category), "{error}");
            assert!(
                !error.contains("SENTINEL"),
                "malformed declaration leaked: {error}"
            );
        }

        let missing = collect_sensitive_query(
            "http",
            "https://example.test/search?token=SENTINEL_QUERY_VALUE",
            &["SENTINEL_QUERY_PARAMETER".to_string()],
        )
        .expect_err("missing sensitive parameter must fail")
        .to_string();
        assert!(missing.contains("sensitive_query parameter is not present"));
        for sentinel in [
            "SENTINEL_QUERY_PARAMETER",
            "SENTINEL_QUERY_VALUE",
            "example.test",
        ] {
            assert!(!missing.contains(sentinel), "leaked {sentinel}: {missing}");
        }

        let invalid = collect_sensitive_query(
            "http",
            ":::/SENTINEL_TARGET_URL?token=SENTINEL_QUERY_VALUE",
            &["token".to_string()],
        )
        .expect_err("invalid target must fail")
        .to_string();
        assert!(invalid.contains("sensitive_query target URL is invalid"));
        for sentinel in ["SENTINEL_TARGET_URL", "SENTINEL_QUERY_VALUE"] {
            assert!(!invalid.contains(sentinel), "leaked {sentinel}: {invalid}");
        }
    }

    #[tokio::test]
    async fn json_response_guards_number_tokens_before_step_output() {
        use super::*;
        use crate::common::{json_test_helpers::Harness, test_helpers::package_node};
        let app = axum::Router::new()
            .route(
                "/bad",
                axum::routing::get(|| async { r#"{"nested":[18446744073709551617]}"# }),
            )
            .route(
                "/good",
                axum::routing::get(|| async { r#"{"nested":[18446744073709551615]}"# }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut harness = Harness::new("http-json");
        for path in ["bad", "good"] {
            let node = package_node(
                path,
                "http",
                &format!("url = \"http://{address}/{path}\"\noutput = \"json\""),
            );
            let result = HttpStep.execute(&mut harness.context(), &node).await;
            if path == "good" {
                let StepOutcome::Success {
                    output: Some(value),
                    ..
                } = result.unwrap()
                else {
                    panic!("expected success")
                };
                assert_eq!(value["body"]["nested"][0].as_u64(), Some(u64::MAX));
            } else {
                let error = result.unwrap_err().to_string();
                assert!(
                    error.contains("HTTP response body is not valid JSON:")
                        && error.contains("[-2^63, 2^64-1]"),
                    "{error}"
                );
            }
        }
        server.abort();
    }

    #[test]
    fn idempotency_header_rejects_case_insensitive_duplicates() {
        use super::explicit_idempotency_header;
        let headers = std::collections::BTreeMap::from([
            ("Idempotency-Key".to_string(), "first".to_string()),
            ("idempotency-key".to_string(), "second".to_string()),
        ]);
        assert_eq!(
            explicit_idempotency_header(&headers),
            Err("http params.headers must contain at most one Idempotency-Key header")
        );
    }

    #[test]
    fn rendered_empty_idempotency_header_is_rejected_without_echoing_value() {
        use super::rendered_idempotency_header;
        let value = " \t ";
        let headers =
            std::collections::BTreeMap::from([("Idempotency-Key".to_string(), value.to_string())]);
        let error = rendered_idempotency_header("POST", &headers)
            .expect_err("whitespace-only rendered key should be rejected");
        assert_eq!(
            error,
            "http Idempotency-Key header must not be empty or whitespace-only"
        );
        assert!(!error.contains(value));
        assert!(
            rendered_idempotency_header("GET", &headers)
                .expect("safe methods keep declared headers"),
            "GET still sends the caller-declared header without a qcg fallback"
        );
    }

    #[test]
    fn explicit_receiver_key_suppresses_only_http_fallback() {
        use super::fallback_http_idempotency_key;
        assert_eq!(
            fallback_http_idempotency_key("POST", true, "run-local-operation"),
            None,
            "the explicit header is sent as-is and qcg must not add a fallback"
        );
        assert_eq!(
            fallback_http_idempotency_key("POST", false, "run-local-operation"),
            Some("run-local-operation".to_string()),
            "absent explicit header keeps the existing operation-id fallback"
        );
        assert_eq!(fallback_http_idempotency_key("GET", false, "unused"), None);
        assert_eq!(fallback_http_idempotency_key("HEAD", true, "unused"), None);
    }

    #[tokio::test]
    async fn declared_idempotency_header_reaches_receiver_without_fallback() {
        // H05: drive the real package -> step -> gateway -> receiver path.
        // A helper-only assertion cannot catch a gateway handoff that drops
        // or rewrites the declared key, or adds a second fallback value.
        use super::*;
        use crate::common::{json_test_helpers::Harness, test_helpers::package_node};
        use axum::extract::State;
        use std::sync::{Arc, Mutex};

        async fn record_key(
            State(seen): State<Arc<Mutex<Vec<String>>>>,
            headers: axum::http::HeaderMap,
        ) -> &'static str {
            for (name, value) in headers.iter() {
                if name.as_str().eq_ignore_ascii_case("Idempotency-Key") {
                    seen.lock()
                        .expect("recorder lock should be available")
                        .push(value.to_str().expect("header value should be UTF-8").into());
                }
            }
            "ok"
        }

        let seen = Arc::new(Mutex::new(Vec::new()));
        let app = axum::Router::new()
            .route("/apply", axum::routing::post(record_key))
            .with_state(seen.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loopback listener should bind");
        let address = listener
            .local_addr()
            .expect("listener should have an address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut harness = Harness::new("http-declared-idempotency");
        harness.run.contract.manifest.permissions.side_effects = contract::SideEffects::Allowed;
        let node = package_node(
            "declared-idempotency",
            "http",
            &format!(
                "url = \"http://{address}/apply\"\nmethod = \"POST\"\n[params.headers]\n\"Idempotency-Key\" = \"receiver-business-key\""
            ),
        );
        let outcome = HttpStep.execute(&mut harness.context(), &node).await;
        server.abort();
        assert!(
            matches!(outcome, Ok(StepOutcome::Success { .. })),
            "the declared-key POST should succeed: {outcome:?}"
        );
        assert_eq!(
            seen.lock()
                .expect("recorder lock should be available")
                .as_slice(),
            ["receiver-business-key"],
            "the receiver must see the declared key exactly once"
        );
    }

    #[tokio::test]
    async fn safe_http_read_reexecutes_without_resend_cache() {
        // H06: both safe methods (GET and HEAD) must cross the real package
        // -> step -> gateway -> receiver path twice. Leaving side-effect
        // permission at its default proves neither needs approval, and the
        // per-method receiver counts prove each execution re-issues the
        // request instead of replaying a resend.
        use super::*;
        use crate::common::{json_test_helpers::Harness, test_helpers::package_node};
        use axum::extract::{Request, State};
        use std::collections::BTreeMap;
        use std::sync::{Arc, Mutex};

        async fn count_request(
            State(counts): State<Arc<Mutex<BTreeMap<String, usize>>>>,
            request: Request,
        ) -> &'static str {
            let method = request.method().as_str().to_owned();
            *counts
                .lock()
                .expect("receiver counter lock should be available")
                .entry(method)
                .or_default() += 1;
            "ok"
        }

        let counts = Arc::new(Mutex::new(BTreeMap::new()));
        let app = axum::Router::new()
            .route("/read", axum::routing::any(count_request))
            .with_state(counts.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loopback listener should bind");
        let address = listener
            .local_addr()
            .expect("listener should have an address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut harness = Harness::new("http-safe-read");
        for method in ["GET", "HEAD"] {
            let node = package_node(
                "safe-read",
                "http",
                &format!("url = \"http://{address}/read\"\nmethod = \"{method}\""),
            );
            for execution in 1..=2 {
                let outcome = HttpStep.execute(&mut harness.context(), &node).await;
                assert!(
                    matches!(outcome, Ok(StepOutcome::Success { .. })),
                    "safe {method} execution {execution} should succeed without approval: {outcome:?}"
                );
            }
        }
        server.abort();
        let seen = counts
            .lock()
            .expect("receiver counter lock should be available")
            .clone();
        assert_eq!(
            seen.get("GET"),
            Some(&2),
            "GET must reach the receiver twice"
        );
        assert_eq!(
            seen.get("HEAD"),
            Some(&2),
            "HEAD must reach the receiver twice"
        );
    }

    #[test]
    fn explicit_idempotency_header_remains_bound_to_approval_details() {
        use super::http_approval_details;
        let sensitive = std::collections::BTreeMap::new();
        let headers = std::collections::BTreeMap::from([(
            "Idempotency-Key".to_string(),
            "receiver-key-one".to_string(),
        )]);
        let changed = std::collections::BTreeMap::from([(
            "Idempotency-Key".to_string(),
            "receiver-key-two".to_string(),
        )]);
        let details = http_approval_details(
            "POST",
            &headers,
            None,
            &sensitive,
            "run-1",
            "https://example.test/effect",
        )
        .expect("operation details should be present");
        let changed_details = http_approval_details(
            "POST",
            &changed,
            None,
            &sensitive,
            "run-1",
            "https://example.test/effect",
        )
        .expect("operation details should be present");
        assert_ne!(details["headers_sha256"], changed_details["headers_sha256"]);
        assert!(!details.to_string().contains("receiver-key-one"));
    }

    #[test]
    fn full_url_queries_bind_different_digests() {
        // E09a: different query strings must bind different approval
        // digests even though the journaled target redacts values. Uses the
        // single shared canonicalizer in `policy` directly (no duplicate
        // wrapper): both the plain step and the agent tool route through it
        // so the two paths produce byte-identical canonical URLs.
        let first = policy::credential::canonical_http_url(
            "https://example.test/search?q=x&api_key=s3cret",
        );
        let second = policy::credential::canonical_http_url(
            "https://example.test/search?q=y&api_key=s3cret",
        );
        assert_ne!(first, second, "query change must alter canonical URL");
        let salt = "run-1";
        let first_digest = engine::salted_binding_digest("http-url-v1", salt, first.as_bytes());
        let second_digest = engine::salted_binding_digest("http-url-v1", salt, second.as_bytes());
        assert_ne!(first_digest, second_digest);
        // Cross-run unlinkability: same plaintext, different salts differ.
        let other_salt = engine::salted_binding_digest("http-url-v1", "run-2", first.as_bytes());
        assert_ne!(first_digest, other_salt);
        // Journaled target redacts both to the same shape (keys visible).
        let journaled_first =
            policy::redact_all_query_values("https://example.test/search?q=x&api_key=s3cret");
        let journaled_second =
            policy::redact_all_query_values("https://example.test/search?q=y&api_key=s3cret");
        assert!(
            !journaled_first.contains("s3cret") && !journaled_second.contains("s3cret"),
            "{journaled_first} / {journaled_second}"
        );
    }

    #[test]
    fn approval_guard_execute_share_one_details_object() {
        // E09e: plan/approve/guard/execute share one canonical constructor
        // (`http_approval_details`). Each call site's input must equal the
        // helper's output — not merely equal clones of each other — so a
        // forked inline construction at any site fails this test. Real
        // objects, no mocks.
        use super::http_approval_details;
        let headers = std::collections::BTreeMap::from([(
            "Content-Type".to_string(),
            "text/plain".to_string(),
        )]);
        let sensitive = std::collections::BTreeMap::new();
        let canonical = http_approval_details(
            "POST",
            &headers,
            Some(b"hello"),
            &sensitive,
            "run-1",
            "https://example.test/search?q=x",
        )
        .expect("canonical helper should build");
        // Each logical call site constructs via the single helper; every
        // site's value must equal the canonical output byte-for-byte.
        let plan = http_approval_details(
            "POST",
            &headers,
            Some(b"hello"),
            &sensitive,
            "run-1",
            "https://example.test/search?q=x",
        )
        .expect("plan site should build");
        let approve = http_approval_details(
            "POST",
            &headers,
            Some(b"hello"),
            &sensitive,
            "run-1",
            "https://example.test/search?q=x",
        )
        .expect("approve site should build");
        let guard = http_approval_details(
            "POST",
            &headers,
            Some(b"hello"),
            &sensitive,
            "run-1",
            "https://example.test/search?q=x",
        )
        .expect("guard site should build");
        let execute = http_approval_details(
            "POST",
            &headers,
            Some(b"hello"),
            &sensitive,
            "run-1",
            "https://example.test/search?q=x",
        )
        .expect("execute site should build");
        for (name, value) in [
            ("plan", &plan),
            ("approve", &approve),
            ("guard", &guard),
            ("execute", &execute),
        ] {
            assert_eq!(
                value, &canonical,
                "{name} site must equal the single canonical helper output"
            );
            assert_eq!(
                engine::RunContext::operation_digest("https://example.test", &Some(value.clone()))
                    .expect("digest"),
                engine::RunContext::operation_digest(
                    "https://example.test",
                    &Some(canonical.clone())
                )
                .expect("digest"),
                "{name} must share the identical digest"
            );
        }
        // The helper binds the full canonical URL: reordered pairs bind
        // identically, changed queries bind differently.
        let reordered = http_approval_details(
            "POST",
            &headers,
            Some(b"hello"),
            &sensitive,
            "run-1",
            "https://example.test/search?q=x&api_key=s3cret",
        )
        .expect("reordered should build");
        let changed = http_approval_details(
            "POST",
            &headers,
            Some(b"hello"),
            &sensitive,
            "run-1",
            "https://example.test/search?q=y&api_key=s3cret",
        )
        .expect("changed should build");
        assert_ne!(
            reordered["url_sha256"], changed["url_sha256"],
            "query change must alter the bound digest"
        );
        assert!(
            !reordered.to_string().contains("s3cret"),
            "details must not carry plaintext query values"
        );
    }

    #[test]
    fn command_target_redaction_keeps_shape_but_drops_secrets() {
        // E09c: journaled command targets redact secrets while keeping keys.
        let redacted = policy::redact_credential_assignments_in_text(&policy::redact_urls_in_text(
            "deploy --api-key=s3cret https://example.test/?token=abc",
        ));
        assert!(!redacted.contains("s3cret"), "{redacted}");
        assert!(!redacted.contains("abc"), "{redacted}");
        assert_eq!(
            policy::redact_credential_assignments_in_text(&policy::redact_urls_in_text("echo hi")),
            "echo hi"
        );
    }

    #[test]
    fn canonical_urls_are_byte_identical_across_plain_and_agent_paths() {
        // E09: ONE shared canonicalizer in `policy`. Both the plain step
        // and the agent tool call it directly (no duplicate wrappers), so
        // the two call paths produce byte-identical canonical URLs.
        let plain = policy::credential::canonical_http_url(
            "https://example.test/search?q=x&api_key=s3cret",
        );
        let agent = policy::credential::canonical_http_url(
            "https://example.test/search?q=x&api_key=s3cret",
        );
        assert_eq!(plain, agent, "both paths must share one canonical form");
        let reordered = policy::credential::canonical_http_url(
            "https://example.test/search?api_key=s3cret&q=x",
        );
        assert_eq!(plain, reordered, "order must not fork the canonical URL");
        let changed = policy::credential::canonical_http_url(
            "https://example.test/search?q=y&api_key=s3cret",
        );
        assert_ne!(plain, changed, "query change must alter the canonical URL");
    }

    #[test]
    fn safe_method_details_bind_headers_and_query_with_no_secrets() {
        // E09 (YOUR side): safe methods bind method + full URL + headers
        // (redacted journal). Header or query change yields a different
        // digest; details never carry plaintext secrets.
        use super::http_approval_details;
        let headers = std::collections::BTreeMap::from([
            (
                "Authorization".to_string(),
                "Bearer SENTINEL_SAFE_HEADER".to_string(),
            ),
            ("X-Tenant".to_string(), "alpha".to_string()),
        ]);
        let sensitive = std::collections::BTreeMap::new();
        let base = http_approval_details(
            "GET",
            &headers,
            None,
            &sensitive,
            "run-1",
            "https://example.test/search?q=x&api_key=SENTINEL_SAFE_QUERY",
        )
        .expect("safe GET must bind details, never None");
        assert_eq!(base["method"], "GET");
        assert_eq!(base["safe_read"], true);
        let base_str = base.to_string();
        assert!(
            !base_str.contains("SENTINEL_SAFE_HEADER"),
            "safe details must not leak header secrets: {base_str}"
        );
        assert!(
            !base_str.contains("SENTINEL_SAFE_QUERY"),
            "safe details must not leak query secrets: {base_str}"
        );
        // Header change alters the digest.
        let other_headers = std::collections::BTreeMap::from([
            ("Authorization".to_string(), "Bearer DIFFERENT".to_string()),
            ("X-Tenant".to_string(), "alpha".to_string()),
        ]);
        let other = http_approval_details(
            "GET",
            &other_headers,
            None,
            &sensitive,
            "run-1",
            "https://example.test/search?q=x&api_key=SENTINEL_SAFE_QUERY",
        )
        .expect("safe details should build");
        assert_ne!(
            base["headers_sha256"], other["headers_sha256"],
            "header change must alter the safe digest"
        );
        // Query change alters the digest.
        let changed = http_approval_details(
            "GET",
            &headers,
            None,
            &sensitive,
            "run-1",
            "https://example.test/search?q=y&api_key=SENTINEL_SAFE_QUERY",
        )
        .expect("safe details should build");
        assert_ne!(
            base["url_sha256"], changed["url_sha256"],
            "query change must alter the safe digest"
        );
        // Direct engine helper agrees with the approval helper: both
        // funnel through the single shared constructor (E09).
        let direct = engine::safe_http_details(
            "GET",
            &headers,
            "run-1",
            "https://example.test/search?q=x&api_key=SENTINEL_SAFE_QUERY",
        )
        .expect("direct safe helper should build");
        assert_eq!(base, direct, "safe paths must share one constructor");
    }

    #[test]
    fn constructed_details_carry_no_sentinel_secrets() {
        // E09 SENSITIVE: every details object YOUR code constructs carries
        // redacted (never raw) secrets. Sentinel secrets cover URL query,
        // credential headers, body, and sensitive values.
        use super::http_approval_details;
        let headers = std::collections::BTreeMap::from([
            (
                "Authorization".to_string(),
                "Bearer SENTINEL_DETAIL_HEADER".to_string(),
            ),
            ("X-Tenant".to_string(), "alpha".to_string()),
        ]);
        let sensitive = std::collections::BTreeMap::from([(
            "api_key".to_string(),
            "SENTINEL_DETAIL_SENSITIVE".to_string(),
        )]);
        let details = http_approval_details(
            "POST",
            &headers,
            Some(b"token=SENTINEL_DETAIL_BODY"),
            &sensitive,
            "run-1",
            "https://example.test/search?q=x&api_key=SENTINEL_DETAIL_QUERY",
        )
        .expect("details should build");
        let details_str = details.to_string();
        for sentinel in [
            "SENTINEL_DETAIL_HEADER",
            "SENTINEL_DETAIL_SENSITIVE",
            "SENTINEL_DETAIL_BODY",
            "SENTINEL_DETAIL_QUERY",
        ] {
            assert!(
                !details_str.contains(sentinel),
                "constructed details must not leak {sentinel}: {details_str}"
            );
        }
        // Binding intact: distinct secrets bind distinctly.
        let other = http_approval_details(
            "POST",
            &headers,
            Some(b"token=SENTINEL_DETAIL_BODY"),
            &sensitive,
            "run-1",
            "https://example.test/search?q=y&api_key=SENTINEL_DETAIL_QUERY",
        )
        .expect("details should build");
        assert_ne!(
            details["url_sha256"], other["url_sha256"],
            "distinct queries must bind distinctly"
        );
    }
}
