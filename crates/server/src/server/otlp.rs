//! Resident OTLP/HTTP JSON exporter for run records.
//!
//! Delivery is best-effort by design: an unreachable collector is logged and
//! retried on the next tick with the cursor unchanged, and it never affects
//! run execution or settlement. Event spans are exported incrementally per
//! run so a long-running process streams traces without buffering a whole
//! journal. The endpoint and cadence are deployment policy resolved once at
//! boot (ADR 0001); requests never re-read the environment.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
pub(crate) static EXPORT_FAILURES: AtomicU64 = AtomicU64::new(0);
pub(crate) static REJECTED_SPANS: AtomicU64 = AtomicU64::new(0);
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use super::config::AppState;
use super::otlp_metrics::OtlpMetricsConfig;

/// Boot-frozen OTLP configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtlpConfig {
    pub endpoint: String,
    pub interval: Duration,
}

impl OtlpConfig {
    pub fn redacted_endpoint(&self) -> String {
        // Normalize URL syntax before redacting (for example, an uppercase scheme).
        url::Url::parse(&self.endpoint).map_or_else(
            |_| "[invalid URL]".into(),
            |url| policy::redact_all_query_values(url.as_str()),
        )
    }
}

const DEFAULT_METRICS_SERIES_LIMIT: usize = 4096;

type OtlpConfigs = (Option<OtlpConfig>, Option<OtlpMetricsConfig>);

/// Resolve the independent endpoints and their shared cadence once at boot.
pub(crate) fn resolve_otlp_config() -> Result<OtlpConfigs, String> {
    resolve_otlp_config_values(
        policy::read_env_value("OTLP_ENDPOINT")?,
        policy::read_env_value("OTLP_METRICS_ENDPOINT")?,
        policy::read_env_value("OTLP_INTERVAL_MS")?,
        policy::read_env_value("OTLP_METRICS_SERIES_LIMIT")?,
    )
}

fn resolve_otlp_config_values(
    traces: Option<String>,
    metrics: Option<String>,
    interval: Option<String>,
    series_limit: Option<String>,
) -> Result<OtlpConfigs, String> {
    if traces.is_none() && metrics.is_none() && interval.is_some() {
        return Err("OTLP_INTERVAL_MS requires OTLP_ENDPOINT or OTLP_METRICS_ENDPOINT".into());
    }
    if metrics.is_none() && series_limit.is_some() {
        return Err("OTLP_METRICS_SERIES_LIMIT requires OTLP_METRICS_ENDPOINT".into());
    }
    let interval = match interval {
        None => Duration::from_secs(5),
        Some(value) => match value.parse::<u64>() {
            Ok(millis) if millis >= 100 => Duration::from_millis(millis),
            _ => {
                return Err(format!(
                    "invalid OTLP_INTERVAL_MS `{value}`: must be an integer of at least 100"
                ));
            }
        },
    };
    let resolve_endpoint = |name, endpoint: Option<String>| {
        endpoint
            .map(|endpoint| {
                let parsed = url::Url::parse(&endpoint)
                    .map_err(|error| format!("invalid {name}: {error}"))?;
                if !matches!(parsed.scheme(), "http" | "https") {
                    return Err(format!("invalid {name}: scheme must be http or https"));
                }
                if parsed.host_str().is_none() {
                    return Err(format!("invalid {name}: a host is required"));
                }
                Ok(OtlpConfig { endpoint, interval })
            })
            .transpose()
    };
    let traces = resolve_endpoint("OTLP_ENDPOINT", traces)?;
    let metrics = resolve_endpoint("OTLP_METRICS_ENDPOINT", metrics)?;
    let series_limit = match series_limit {
        None => DEFAULT_METRICS_SERIES_LIMIT,
        Some(value) => value
            .parse::<usize>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or("OTLP_METRICS_SERIES_LIMIT must be a positive integer")?,
    };
    Ok((
        traces,
        metrics.map(|export| OtlpMetricsConfig {
            export,
            series_limit,
        }),
    ))
}

/// Builds one OTLP resourceSpans payload for a batch of flat records. Pure so
/// the mapping is unit-testable without a collector. Records without a
/// parseable identity fail the batch instead of exporting fabricated spans.
/// Durable outcomes map to span status via [`span_status_for_event`]: failed
/// and check_failed outcomes are ERROR, success stays OK, and
/// cancel/interrupt/undecided are ERROR with cause attributes (F11) so a
/// failure is never displayed as OK. `operation_finished` also carries a
/// durable per-event outcome in its payload; it maps only that event's span,
/// while enclosing run/step spans still rely on terminal markers.
pub(crate) fn trace_payload(run_id: &str, events: &[Value]) -> Result<Value, String> {
    let mut spans = Vec::with_capacity(events.len());
    for event in events {
        let kind = event
            .get("t")
            .and_then(Value::as_str)
            .ok_or_else(|| "record kind is required".to_string())?;
        let trace_id = event
            .get("trace_id")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("record `{kind}` carries no trace_id"))?;
        let span_id = event
            .get("span_id")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("record `{kind}` carries no span_id"))?;
        let seq = event
            .get("seq")
            .and_then(Value::as_u64)
            .ok_or_else(|| format!("record `{kind}` carries no seq"))?;
        let timestamp = event
            .get("ts")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("record `{kind}` carries no timestamp"))?;
        let unix_nano = unix_nano(timestamp)?;
        let mut attributes = vec![
            string_attribute("run.id", run_id),
            string_attribute("event.kind", kind),
            json!({ "key": "event.seq", "value": { "intValue": seq.to_string() } }),
        ];
        if let Some(node) = event.get("node").and_then(Value::as_str) {
            attributes.push(string_attribute("node.id", node));
        }
        let route_event = api::is_llm_route_event(kind);
        let (status_code, status_message) = if route_event {
            (
                if api::is_failure_event_kind(kind) {
                    2
                } else {
                    1
                },
                None,
            )
        } else {
            span_status_for_event(kind, event)
        };
        if status_code == 2 {
            let error_type = if route_event {
                kind.to_owned()
            } else {
                api::error_type_for(kind, event)
            };
            attributes.push(string_attribute("error.type", &error_type));
        }
        if !route_event {
            for (key, value) in status_detail_attributes(event) {
                attributes.push(string_attribute(&key, &value));
            }
        }
        let mut status = json!({ "code": status_code });
        if let Some(message) = status_message {
            status["message"] = Value::String(message);
        }
        let mut span = json!({
            "traceId": trace_id,
            "spanId": span_id,
            "parentSpanId": event.get("parent_span_id").and_then(Value::as_str).unwrap_or(""),
            "name": format!("event {kind}"),
            "kind": 1,
            "startTimeUnixNano": unix_nano.to_string(),
            "endTimeUnixNano": unix_nano.saturating_add(1).to_string(),
            "attributes": attributes,
            "status": status
        });
        if let Some(inference) = api::LlmRouteSpan::from_flat(kind, event) {
            inference.apply(&mut span);
        }
        spans.push(span);
    }
    Ok(json!({
        "resourceSpans": [{
            "resource": {
                "attributes": [string_attribute("service.name", &policy::default_service_name())]
            },
            "scopeSpans": [{
                "scope": { "name": "harness", "version": env!("CARGO_PKG_VERSION") },
                "spans": spans
            }]
        }]
    }))
}

pub(super) fn string_attribute(key: &str, value: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": value } })
}

/// Maps a durable journal outcome to an OTLP span status (F11). The event
/// kind alone is not enough: `run_finished(status="failed")` and
/// `step_finished(status="failed"/"check_failed")` must not export as OK.
/// Returns the numeric OTLP code (1 = OK, 2 = ERROR) plus an optional
/// short message derived from the stored reason. OK is explicit rather than
/// Unset: for a generic event it means the event indicates no failure, not
/// confirmed run/step completion; only terminal markers carry a durable
/// run/step outcome. `operation_finished` carries a durable per-event outcome
/// in its payload, mapped only for its own span; the enclosing run/step spans
/// are unaffected. Terminal success is a validated result, which the Stable
/// Trace API permits as Ok.
fn span_status_for_event(kind: &str, event: &Value) -> (u8, Option<String>) {
    let status = event.get("status").and_then(Value::as_str).unwrap_or("");
    // Legacy terminal markers and internal failure markers always signal an
    // error outcome, matching the CLI trace exporter's status mapping.
    if api::is_failure_event_kind(kind) {
        return (2, reason_message(event).or_else(|| Some(kind.to_string())));
    }
    if api::failed_operation_attempt(kind, event) {
        return (
            2,
            reason_message(event).or_else(|| Some(status.to_string())),
        );
    }
    match kind {
        "run_finished" => match status {
            "success" => (1, None),
            // Every failure or non-success terminal state (including cancel,
            // interrupt and legacy markers) is ERROR with the stored cause so
            // monitoring reflects reality (F11-02). Missing/unknown statuses
            // keep their distinct diagnostics below.
            "failed" | "check_failed" | "error" | "canceled" | "cancelled" | "interrupted" => (
                2,
                reason_message(event).or_else(|| Some(status.to_string())),
            ),
            "" => (2, Some("run_finished without status".to_string())),
            other => (2, Some(format!("run_finished status={other}"))),
        },
        "step_finished" => match status {
            "success" | "repaired" | "routed" | "regenerated" | "answered_on_fail" => (1, None),
            // All failure, cancel and legacy terminal markers are ERROR with
            // the stored cause; missing/unknown statuses keep their distinct
            // diagnostics below.
            "failed"
            | "check_failed"
            | "repair_exhausted"
            | "regenerate_exhausted"
            | "recheck_failed"
            | "error"
            | "canceled"
            | "cancelled"
            | "interrupted"
            | "skipped" => (
                2,
                reason_message(event).or_else(|| Some(status.to_string())),
            ),
            "" => (2, Some("step_finished without status".to_string())),
            other => (2, Some(format!("step_finished status={other}"))),
        },
        _ => (1, None),
    }
}

fn reason_message(event: &Value) -> Option<String> {
    if let Some(reason) = event.get("reason") {
        if let Some(text) = reason.as_str() {
            return Some(text.to_string());
        }
        if let Some(code) = reason.get("code").and_then(Value::as_str) {
            if let Some(message) = reason.get("message").and_then(Value::as_str) {
                return Some(format!("{code}: {message}"));
            }
            return Some(code.to_string());
        }
        if let Some(message) = reason.get("message").and_then(Value::as_str) {
            return Some(message.to_string());
        }
    }
    event
        .get("error")
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// Preserves the original durable outcome on the span (F11) so an ERROR
/// mapping stays debuggable and an OK mapping stays verifiable.
fn status_detail_attributes(event: &Value) -> Vec<(String, String)> {
    let mut out = Vec::new();
    if let Some(status) = event.get("status").and_then(Value::as_str) {
        out.push(("status".to_string(), status.to_string()));
    }
    if let Some(reason) = event.get("reason") {
        if let Some(text) = reason.as_str() {
            out.push(("reason".to_string(), text.to_string()));
        } else {
            if let Some(code) = reason.get("code").and_then(Value::as_str) {
                out.push(("reason.code".to_string(), code.to_string()));
            }
            if let Some(message) = reason.get("message").and_then(Value::as_str) {
                out.push(("reason.message".to_string(), message.to_string()));
            }
        }
    }
    out
}

fn unix_nano(timestamp: &str) -> Result<u64, String> {
    api::otlp_unix_nano(timestamp).ok_or_else(|| format!("invalid OTLP timestamp `{timestamp}`"))
}

/// OTLP trace and metrics data is sent only to the configured collector, never
/// a redirect target. Tests use this same policy while disabling environment
/// proxies for loopback collectors.
pub(super) fn otlp_client_builder(timeout: Duration) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
}

/// Resident export loop. Each tick exports only records after the per-run
/// cursor. Transient failures keep the cursor unchanged; non-retryable
/// responses discard only that batch and advance the cursor.
pub(crate) async fn run_exporter(state: Arc<AppState>, config: OtlpConfig) {
    let client = match otlp_client_builder(Duration::from_secs(30)).build() {
        Ok(client) => client,
        Err(error) => {
            tracing::error!(
                diagnostic_code = "otlp_trace_client_build_error",
                operation = "build_client", endpoint = %collector(&config.endpoint),
                cause = %http_cause(&error),
                "OTLP exporter client could not be built; export disabled"
            );
            return;
        }
    };
    let mut cursors: BTreeMap<String, service::EventCursor> = BTreeMap::new();
    let mut interval = tokio::time::interval(config.interval);
    tracing::info!(
        endpoint = %config.redacted_endpoint(),
        interval_ms = config.interval.as_millis(),
        "resident OTLP exporter started"
    );
    loop {
        tokio::select! {
            _ = state.shutdown.cancelled() => return,
            _ = interval.tick() => {}
        }
        export_cycle(
            &state.service,
            &client,
            &config,
            &mut cursors,
            &state.shutdown,
        )
        .await;
    }
}

pub(super) fn collector(endpoint: &str) -> String {
    url::Url::parse(endpoint).map_or_else(
        |_| "[invalid URL]".into(),
        |url| url.origin().ascii_serialization(),
    )
}

pub(super) fn http_cause(error: &reqwest::Error) -> String {
    use std::error::Error;
    let kind = if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connect"
    } else if error.is_builder() {
        "builder"
    } else if error.is_body() {
        "body"
    } else {
        "transport"
    };
    let mut source = error.source();
    while let Some(err) = source {
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            return format!("{kind}: {}", super::error::io_cause(io));
        }
        source = err.source();
    }
    kind.into()
}

/// Local read failures never reach HTTP-status classification: only collector
/// and payload-mapping failures carry an export error string.
enum CycleError {
    Read(&'static str),
    Export(String),
}

// One independently testable observation cycle. Execution never depends on it.
pub(super) async fn export_cycle(
    service: &service::LocalService,
    client: &reqwest::Client,
    config: &OtlpConfig,
    cursors: &mut BTreeMap<String, service::EventCursor>,
    shutdown: &tokio_util::sync::CancellationToken,
) {
    let runs = match service.observable_run_ids().await {
        Ok(runs) => runs,
        Err(error) => {
            tracing::warn!(
                diagnostic_code = "otlp_trace_run_list_error",
                operation = "list_runs",
                object = "run_store",
                cause = error.diagnostic_cause(),
                "OTLP exporter could not list runs"
            );
            return;
        }
    };
    let present: BTreeSet<_> = runs.iter().cloned().collect();
    cursors.retain(|id, _| present.contains(id));
    use futures_util::StreamExt;
    let jobs = runs
        .into_iter()
        .map(|run| {
            let cursor = cursors.get(&run).cloned().unwrap_or_default();
            (run, cursor)
        })
        .collect::<Vec<_>>();
    let mut exports = futures_util::stream::iter(jobs)
        .map(|(run, cursor)| {
            let service = service.clone();
            let endpoint = &config.endpoint;
            async move {
                let result = async {
                    let batch = service
                        .read_event_batch(&run, cursor)
                        .await
                        .map_err(|error| CycleError::Read(error.diagnostic_cause()))?;
                    if !batch.events.is_empty() {
                        export_batch(client, endpoint, &run, &batch.events)
                            .await
                            .map_err(CycleError::Export)?;
                    }
                    Ok::<_, CycleError>(batch.cursor)
                }
                .await;
                (run, result)
            }
        })
        .buffer_unordered(8);
    loop {
        let next = tokio::select! {_=shutdown.cancelled()=>return, next=exports.next()=>next};
        let Some((run, result)) = next else {
            break;
        };
        match result {
            Ok(cursor) => {
                cursors.insert(run, cursor);
            }
            Err(CycleError::Read(cause)) => {
                EXPORT_FAILURES.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    run_id = %policy::sanitize_diagnostic_value(&run),
                    diagnostic_code = "otlp_trace_read_error",
                    operation = "read_event_batch", cause,
                    "OTLP exporter could not read a run journal; batch will retry"
                );
            }
            Err(CycleError::Export(error)) => {
                EXPORT_FAILURES.fetch_add(1, Ordering::Relaxed);
                if let Some(http_status) = retryable_http_status(&error) {
                    tracing::warn!(
                        run_id = %policy::sanitize_diagnostic_value(&run),
                        diagnostic_code = "otlp_trace_retryable_http_status",
                        operation = "export_trace", endpoint = %collector(&config.endpoint),
                        cause = "http_status", http_status,
                        "OTLP export failed; batch will retry"
                    );
                } else {
                    tracing::warn!(
                        run_id = %policy::sanitize_diagnostic_value(&run),
                        diagnostic_code = "otlp_trace_export_error",
                        operation = "export_trace", endpoint = %collector(&config.endpoint),
                        cause = %error,
                        "OTLP export failed; batch will retry"
                    );
                }
            }
        }
    }
}

/// Outcome reported by a 2xx response (F11-03). `partial_success` is
/// final for the whole batch, but its rejections are not deliveries.
#[derive(Debug)]
pub struct ExportOutcome {
    pub rejected_spans: i64,
    pub error_message: String,
}

/// An `Ok` result finalizes the batch (including discards), allowing the
/// caller to advance its cursor. An error leaves the batch eligible to retry.
async fn export_batch(
    client: &reqwest::Client,
    endpoint: &str,
    run_id: &str,
    events: &[Value],
) -> Result<(), String> {
    let payload = trace_payload(run_id, events).map_err(|_| "invalid_trace_payload")?;
    let encoded = serde_json::to_vec(&payload).map_err(|_| "encode_trace_payload")?;
    match post_json(client, endpoint, encoded).await {
        Ok(body) => {
            let outcome = parse_partial_success(&body).map_err(|_| "invalid_collector_response")?;
            REJECTED_SPANS.fetch_add(outcome.rejected_spans as u64, Ordering::Relaxed);
            if outcome.rejected_spans > 0 || !outcome.error_message.is_empty() {
                tracing::warn!(
                    diagnostic_code = "otlp_trace_partial_success",
                    operation = "export_trace", endpoint = %collector(endpoint),
                    run_id = %policy::sanitize_diagnostic_value(run_id),
                    cause = "partial_success", rejected_spans = outcome.rejected_spans,
                    message_present = !outcome.error_message.is_empty(),
                    "OTLP trace collector reported partial success; batch will not be retried"
                );
            }
        }
        Err(PostError::Retry(error)) => return Err(error),
        Err(PostError::Discard(reason)) => {
            EXPORT_FAILURES.fetch_add(1, Ordering::Relaxed);
            REJECTED_SPANS.fetch_add(events.len() as u64, Ordering::Relaxed);
            tracing::warn!(
                diagnostic_code = "otlp_trace_discard",
                operation = "export_trace", endpoint = %collector(endpoint),
                run_id = %policy::sanitize_diagnostic_value(run_id), cause = %reason,
                rejected_spans = events.len(),
                "OTLP trace batch discarded; response is not retryable"
            );
        }
    }
    Ok(())
}

pub(super) fn retryable_http_status(error: &str) -> Option<u16> {
    let status = error
        .strip_prefix("collector returned HTTP ")?
        .parse::<u16>()
        .ok()?;
    matches!(status, 429 | 502 | 503 | 504).then_some(status)
}

#[derive(Debug)]
pub(super) enum PostError {
    Retry(String),
    Discard(String),
}

const MAX_RESPONSE_BYTES: usize = 64 * 1024;

pub(super) async fn post_json(
    client: &reqwest::Client,
    endpoint: &str,
    encoded: impl Into<reqwest::Body>,
) -> Result<Vec<u8>, PostError> {
    let response = client
        .post(endpoint)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(encoded)
        .send()
        .await
        .map_err(|error| {
            PostError::Retry(format!("error sending request: {}", http_cause(&error)))
        })?;
    let status = response.status();
    if status.is_success() {
        return read_response_body(response, MAX_RESPONSE_BYTES)
            .await
            .map_err(|error| match error {
                BodyError::Read(error) => PostError::Retry(http_cause(&error)),
                overflow @ BodyError::TooLarge(_) => PostError::Discard(overflow.into_message()),
            });
    }
    // Of HTTP 4xx/5xx responses, OTLP/HTTP permits retrying only these
    // statuses. Never read or log rejection bodies, which may echo payload
    // data or credentials.
    let status = status.as_u16();
    let message = format!("collector returned HTTP {status}");
    match status {
        429 | 502 | 503 | 504 => Err(PostError::Retry(message)),
        _ => Err(PostError::Discard(message)),
    }
}

enum BodyError {
    TooLarge(usize),
    Read(reqwest::Error),
}

impl BodyError {
    fn into_message(self) -> String {
        match self {
            Self::TooLarge(limit) => format!("collector response exceeded {limit} bytes"),
            Self::Read(error) => error.without_url().to_string(),
        }
    }
}

/// Reads a collector response body with an explicit bound (F11) so a
/// misbehaving collector cannot grow memory via an unbounded read.
pub async fn read_bounded_body(
    response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, String> {
    read_response_body(response, limit)
        .await
        .map_err(BodyError::into_message)
}

async fn read_response_body(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, BodyError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(BodyError::Read)? {
        if body.len().saturating_add(chunk.len()) > limit {
            return Err(BodyError::TooLarge(limit));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Parses OTLP/HTTP `partial_success` from a 2xx body. Empty bodies mean
/// full success. Malformed nonempty bodies fail as protocol errors; rejection counts
/// must be nonnegative integers.
pub fn parse_partial_success(body: &[u8]) -> Result<ExportOutcome, String> {
    let (rejected_spans, error_message) =
        parse_rejections(body, ["rejectedSpans", "rejected_spans"])?;
    Ok(ExportOutcome {
        rejected_spans,
        error_message,
    })
}

pub(super) fn parse_rejections(
    body: &[u8],
    [camel, snake]: [&str; 2],
) -> Result<(i64, String), String> {
    let value: Value = if body.iter().all(u8::is_ascii_whitespace) {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|e| format!("invalid OTLP response: {e}"))?
    };
    // OTLP/JSON receivers must ignore unknown message fields for forward
    // compatibility, while keeping the known response envelope object-shaped.
    if !value.is_object() {
        return Err("OTLP response must be an object".into());
    }
    let (mut rejected, mut message_text) = (0, String::new());
    if let Some(partial) = value
        .get("partialSuccess")
        .or_else(|| value.get("partial_success"))
    {
        if !partial.is_object() {
            return Err("OTLP partialSuccess must be an object".into());
        }
        if let Some(count) = partial.get(camel).or_else(|| partial.get(snake)) {
            rejected = count
                .as_i64()
                .or_else(|| count.as_str().and_then(|s| s.parse().ok()))
                .filter(|count| *count >= 0)
                .ok_or_else(|| format!("invalid OTLP {camel}"))?;
        }
        if let Some(message) = partial
            .get("errorMessage")
            .or_else(|| partial.get("error_message"))
        {
            message_text = message
                .as_str()
                .ok_or("invalid OTLP errorMessage")?
                .to_owned();
        }
    }
    Ok((rejected, message_text))
}

#[cfg(test)]
pub(super) mod tests {
    // Synthetic observation journals omit the admission event that normally
    // publishes the identity before any durable append.
    pub(crate) fn observation_identity(meta: &camino::Utf8Path) {
        std::fs::write(
            meta.join("journal-identity.json"),
            serde_json::json!({"generator_path": service::DIRECT_FIXTURE.root, "contract_sha256": service::DIRECT_FIXTURE.sha256, "read_bounds": engine::RunReadBounds::from_manifest_with_operational_limits(&service::DIRECT_FIXTURE.manifest, &service::DIRECT_FIXTURE.operational_limits).unwrap()}).to_string(),
        )
        .unwrap();
    }

    use super::*;
    use tracing::instrument::WithSubscriber;

    fn error_type(span: &Value) -> Option<&str> {
        span["attributes"]
            .as_array()
            .expect("attributes")
            .iter()
            .find(|attribute| attribute["key"] == "error.type")
            .and_then(|attribute| attribute["value"]["stringValue"].as_str())
    }

    #[test]
    fn retryable_http_status_diagnostic_extracts_only_controlled_codes() {
        for (status, expected) in [
            (400, None),
            (429, Some(429)),
            (500, None),
            (502, Some(502)),
            (503, Some(503)),
            (504, Some(504)),
        ] {
            assert_eq!(
                retryable_http_status(&format!("collector returned HTTP {status}")),
                expected,
                "HTTP {status} retry classification"
            );
        }
    }

    #[test]
    fn endpoint_and_interval_are_resolved_strictly() {
        let resolve = |endpoint: Option<&str>, interval: Option<&str>| {
            resolve_otlp_config_values(
                endpoint.map(str::to_owned),
                None,
                interval.map(str::to_owned),
                None,
            )
            .map(|(trace, _)| trace)
        };
        assert_eq!(resolve(None, None), Ok(None));
        assert_eq!(
            resolve(None, Some("1000")),
            Err("OTLP_INTERVAL_MS requires OTLP_ENDPOINT or OTLP_METRICS_ENDPOINT".into())
        );
        assert_eq!(
            resolve(Some("ftp://collector"), None),
            Err("invalid OTLP_ENDPOINT: scheme must be http or https".into())
        );
        assert_eq!(
            resolve(Some("https://collector.example/v1/traces"), None)
                .unwrap()
                .unwrap()
                .interval,
            Duration::from_secs(5)
        );
        assert_eq!(
            resolve(Some("https://collector.example/v1/traces"), Some("99")),
            Err("invalid OTLP_INTERVAL_MS `99`: must be an integer of at least 100".into())
        );
    }

    #[test]
    fn endpoint_diagnostics_redact_credentials_after_url_normalization() {
        let (trace, _) = resolve_otlp_config_values(
            Some("HTTPS://example-user:example-password@collector.example/v1/traces?token=example-token".into()),
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            trace.unwrap().redacted_endpoint(),
            "https://collector.example/v1/traces?token=[REDACTED]"
        );
    }

    #[test]
    fn metrics_endpoint_is_independent_and_series_limit_is_strict() {
        let trace_url = "https://collector.example/v1/traces";
        let metrics_url = "http://collector.example/v1/metrics";
        let resolve = |traces: Option<&str>,
                       metrics: Option<&str>,
                       interval: Option<&str>,
                       limit: Option<&str>| {
            resolve_otlp_config_values(
                traces.map(str::to_owned),
                metrics.map(str::to_owned),
                interval.map(str::to_owned),
                limit.map(str::to_owned),
            )
        };
        let (traces, metrics) = resolve(None, Some(metrics_url), None, None).unwrap();
        assert!(traces.is_none());
        let metrics = metrics.unwrap();
        assert_eq!(metrics.export.endpoint, metrics_url);
        assert_eq!(metrics.export.interval, Duration::from_secs(5));
        assert_eq!(metrics.series_limit, 4096);

        let (traces, metrics) =
            resolve(Some(trace_url), Some(metrics_url), Some("100"), Some("7")).unwrap();
        let traces = traces.unwrap();
        let metrics = metrics.unwrap();
        assert_eq!(traces.endpoint, trace_url);
        assert_eq!(metrics.export.endpoint, metrics_url);
        assert_eq!(metrics.export.interval, Duration::from_millis(100));
        assert_eq!(traces.interval, metrics.export.interval);
        assert_eq!(metrics.series_limit, 7);
        assert!(
            resolve(Some(trace_url), None, None, None)
                .unwrap()
                .1
                .is_none()
        );

        for endpoint in ["", "missing-scheme", "https://", "ftp://collector/metrics"] {
            let error = resolve(None, Some(endpoint), None, None).unwrap_err();
            assert!(
                error.contains("OTLP_METRICS_ENDPOINT"),
                "endpoint {endpoint:?}: {error}"
            );
        }
        for limit in ["", "0", "-1", "many"] {
            assert_eq!(
                resolve(None, Some(metrics_url), None, Some(limit)),
                Err("OTLP_METRICS_SERIES_LIMIT must be a positive integer".into()),
                "limit {limit:?}"
            );
        }
        assert_eq!(
            resolve(Some(trace_url), None, None, Some("3")),
            Err("OTLP_METRICS_SERIES_LIMIT requires OTLP_METRICS_ENDPOINT".into())
        );
    }

    pub(in crate::server) mod genai_trace {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/integration/support/genai_trace.rs"
        ));
    }

    #[test]
    fn trace_payload_exports_only_observed_genai_routes() {
        let mut records = genai_trace::records();
        // The resident reader is untyped. Raw diagnostics may not escape even
        // on an untimed route failure that takes the generic event path.
        for index in [0, 4] {
            records[index]["reason"] = json!({"code": "private-code", "message": "private-body"});
            records[index]["status"] = json!("private-status");
        }
        let payload = trace_payload(genai_trace::RUN, &records).unwrap();
        genai_trace::assert_trace(&payload, &records);
    }

    #[test]
    fn trace_payload_maps_records_to_event_spans() {
        let events = vec![
            json!({
                "t": "run_started",
                "seq": 1,
                "ts": "2026-01-01T00:00:00Z",
                "run_id": "run-1",
                "trace_id": "ab".repeat(16),
                "span_id": "cd".repeat(8),
            }),
            json!({
                "t": "step_finished",
                "seq": 2,
                "ts": "2026-01-01T00:00:01Z",
                "run_id": "run-1",
                "trace_id": "ab".repeat(16),
                "span_id": "ef".repeat(8),
                "parent_span_id": "cd".repeat(8),
                "node": "build",
            }),
            json!({
                "t": "run_waiting",
                "seq": 3,
                "ts": "2026-01-01T00:00:02Z",
                "run_id": "run-1",
                "trace_id": "ab".repeat(16),
                "span_id": "12".repeat(8),
                "node": "ask",
                "question": {"mcp_urls":[{"url":"https://example.test/interaction?token=private"}]},
            }),
        ];
        let payload = trace_payload("run-1", &events).expect("records should map");
        let spans = &payload["resourceSpans"][0]["scopeSpans"][0]["spans"];
        assert_eq!(spans.as_array().map(Vec::len), Some(3));
        assert!(!payload.to_string().contains("example.test"));
        assert_eq!(spans[0]["name"], "event run_started");
        assert_eq!(spans[1]["parentSpanId"], "cd".repeat(8));
        assert_eq!(spans[1]["startTimeUnixNano"], "1767225601000000000");
        let attributes = spans[1]["attributes"].as_array().expect("attributes");
        assert!(attributes.iter().any(|attribute| {
            attribute["key"] == "node.id" && attribute["value"]["stringValue"] == "build"
        }));
    }

    #[test]
    fn trace_payload_rejects_records_without_identity() {
        let error = trace_payload("run-1", &[json!({ "t": "run_started" })])
            .expect_err("identity is required");
        assert_eq!(error, "record `run_started` carries no trace_id");
    }

    #[test]
    fn failed_outcomes_export_as_error_not_ok() {
        // F11-01: run_finished failed and step_finished failed/check_failed
        // must not display as OK; success stays OK.
        let events = vec![
            json!({
                "t": "run_finished", "seq": 1, "ts": "2026-01-01T00:00:00Z",
                "run_id": "run-1", "trace_id": "ab".repeat(16),
                "span_id": "cd".repeat(8), "status": "failed",
                "reason": {"code": "execution_failed", "message": "boom"},
            }),
            json!({
                "t": "step_finished", "seq": 2, "ts": "2026-01-01T00:00:01Z",
                "run_id": "run-1", "trace_id": "ab".repeat(16),
                "span_id": "ef".repeat(8), "node": "build", "status": "failed",
                "reason": {"code": "execution_failed", "message": "boom"},
            }),
            json!({
                "t": "step_finished", "seq": 3, "ts": "2026-01-01T00:00:02Z",
                "run_id": "run-1", "trace_id": "ab".repeat(16),
                "span_id": "ab".repeat(8), "node": "check", "status": "check_failed",
            }),
            json!({
                "t": "run_finished", "seq": 4, "ts": "2026-01-01T00:00:03Z",
                "run_id": "run-1", "trace_id": "ab".repeat(16),
                "span_id": "aa".repeat(8), "status": "success",
            }),
        ];
        let payload = trace_payload("run-1", &events).expect("records should map");
        let spans = payload["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array()
            .expect("spans");
        assert_eq!(spans[0]["status"]["code"], 2, "failed run must be ERROR");
        assert_eq!(spans[1]["status"]["code"], 2, "failed step must be ERROR");
        assert_eq!(spans[2]["status"]["code"], 2, "check_failed must be ERROR");
        assert_eq!(spans[3]["status"]["code"], 1, "success stays OK");
        let attrs = spans[0]["attributes"].as_array().expect("attributes");
        assert!(
            attrs
                .iter()
                .any(|a| a["key"] == "status" && a["value"]["stringValue"] == "failed"),
            "original status must be preserved"
        );
        assert!(
            attrs
                .iter()
                .any(|a| a["key"] == "reason.code"
                    && a["value"]["stringValue"] == "execution_failed"),
            "original reason must be preserved"
        );
    }

    #[test]
    fn cancel_and_interrupt_export_as_error_with_cause() {
        // F11-02: cancel/interrupted/undetermined events follow an explicit
        // convention instead of OK, and carry the durable cause so monitoring
        // can tell why the run ended.
        for status in ["canceled", "interrupted"] {
            let cases = [
                ("without reason", None, status),
                (
                    "with reason",
                    Some(json!({"code": "user_cancel", "message": "operator stopped it"})),
                    "user_cancel: operator stopped it",
                ),
            ];
            for (case, reason, expected_cause) in cases {
                let mut event = json!({
                    "t": "run_finished", "seq": 1, "ts": "2026-01-01T00:00:00Z",
                    "run_id": "run-1", "trace_id": "ab".repeat(16),
                    "span_id": "cd".repeat(8), "status": status,
                });
                if let Some(reason) = reason {
                    event["reason"] = reason;
                }
                let payload = trace_payload("run-1", &[event]).expect("records should map");
                let span = &payload["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
                assert_eq!(span["status"]["code"], 2, "{status} {case} must not be OK");
                assert_eq!(
                    span["status"]["message"], expected_cause,
                    "{status} {case} must carry its durable cause"
                );
            }
        }
    }

    #[test]
    fn internal_failure_markers_export_as_error() {
        for kind in api::FAILURE_EVENT_KINDS {
            let events = vec![json!({
                "t": kind, "seq": 1, "ts": "2026-01-01T00:00:00Z",
                "run_id": "run-1", "trace_id": "ab".repeat(16),
                "span_id": "cd".repeat(8),
                "reason": {"code": "boom", "message": "stopped"},
            })];
            let payload = trace_payload("run-1", &events).expect("records should map");
            let span = &payload["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
            assert_eq!(span["status"]["code"], 2, "{kind} must be ERROR");
            if !api::is_llm_route_event(kind) {
                assert_eq!(span["status"]["message"], "boom: stopped", "{kind} reason");
            }
        }
    }

    #[test]
    fn operation_finished_maps_only_failed_attempts_to_error() {
        let cases = [
            ("success", 1_u64, None),
            ("clean", 2, Some("operation_finished")),
            ("indeterminate", 2, Some("operation_finished")),
            ("failed_no_replay", 2, Some("operation_finished")),
        ];
        let events = cases
            .iter()
            .enumerate()
            .map(|(index, &(status, _, _))| {
                let mut event = json!({
                    "t": "operation_finished", "seq": index + 1,
                    "ts": format!("2026-01-01T00:00:0{index}Z"),
                    "run_id": "run-1", "trace_id": "ab".repeat(16),
                    "span_id": format!("{:016x}", index + 1),
                    "node": "build", "operation_id": format!("op-{index}"),
                    "status": status,
                });
                // The writer stores a failure reason as a plain string for
                // failed attempts that carry one; it has no structured code,
                // so error.type must fall back to the kind.
                if matches!(status, "indeterminate" | "failed_no_replay") {
                    event["reason"] = Value::String("effect failed".to_string());
                }
                event
            })
            .collect::<Vec<_>>();
        let payload = trace_payload("run-1", &events).expect("records should map");
        let spans = payload["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array()
            .expect("spans");
        assert_eq!(spans.len(), cases.len(), "each record maps to one span");
        for (span, (status, expected_code, expected_error_type)) in spans.iter().zip(cases) {
            assert_eq!(span["name"], "event operation_finished", "{status}");
            assert_eq!(
                span["status"]["code"], expected_code,
                "{status} status code"
            );
            assert_eq!(error_type(span), expected_error_type, "{status} error.type");
        }
    }

    #[test]
    fn durable_elapsed_breach_exports_as_error_with_kind_error_type() {
        // The durable marker written when grace delivers a pending interaction:
        // exhaustion facts, no terminal status and no structured reason code.
        let events = vec![json!({
            "t": "elapsed_exceeded", "seq": 1, "ts": "2026-01-01T00:00:00Z",
            "run_id": "run-1", "trace_id": "ab".repeat(16),
            "span_id": "cd".repeat(8),
            "node": "build",
            "limit_secs": 1,
            "exhaustion": {"resource": "elapsed_seconds", "used": 1, "allowed": 1},
            "during": "interaction",
        })];
        let payload = trace_payload("run-1", &events).expect("record should map");
        let span = &payload["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
        assert_eq!(span["status"]["code"], 2, "budget breach must be ERROR");
        assert_eq!(
            error_type(span),
            Some("elapsed_exceeded"),
            "error.type falls back to the kind without a reason code"
        );
    }

    #[test]
    fn error_type_attribute_uses_reason_code_or_kind_on_error_spans() {
        let events = [
            json!({
                "t": "step_finished", "seq": 1, "ts": "2026-01-01T00:00:00Z",
                "run_id": "run-1", "trace_id": "ab".repeat(16),
                "span_id": "cd".repeat(8), "node": "build", "status": "failed",
                "reason": {"code": "execution_failed", "message": "boom"},
            }),
            json!({
                "t": "hook_failed", "seq": 2, "ts": "2026-01-01T00:00:01Z",
                "run_id": "run-1", "trace_id": "ab".repeat(16),
                "span_id": "ef".repeat(8), "error": "boom",
            }),
            json!({
                "t": "run_started", "seq": 3, "ts": "2026-01-01T00:00:02Z",
                "run_id": "run-1", "trace_id": "ab".repeat(16),
                "span_id": "ab".repeat(8),
            }),
        ];
        let payload = trace_payload("run-1", &events).expect("records should map");
        let spans = payload["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array()
            .expect("spans");
        assert_eq!(spans.len(), 3, "one span per record");
        assert_eq!(spans[0]["status"]["code"], 2, "reason code span");
        assert_eq!(
            error_type(&spans[0]),
            Some("execution_failed"),
            "reason code error.type"
        );
        assert_eq!(spans[1]["status"]["code"], 2, "kind fallback span");
        assert_eq!(
            error_type(&spans[1]),
            Some("hook_failed"),
            "kind fallback error.type"
        );
        assert_eq!(spans[2]["status"]["code"], 1, "OK span");
        assert_eq!(error_type(&spans[2]), None, "OK span carries no error.type");
    }

    #[test]
    fn partial_success_is_observed_not_full_success() {
        // F11-03: a 200 with partialSuccess rejections is reported, not
        // treated as full success.
        let outcome = parse_partial_success(
            br#"{"partialSuccess":{"rejectedSpans":"3","errorMessage":"quota"}}"#,
        )
        .unwrap();
        assert_eq!(outcome.rejected_spans, 3);
        assert_eq!(outcome.error_message, "quota");
        let extended = parse_partial_success(
            br#"{"futureEnvelope":{"version":2},"partialSuccess":{"rejectedSpans":"4","errorMessage":"quota","futureReason":true}}"#,
        )
        .unwrap();
        assert_eq!(extended.rejected_spans, 4);
        assert_eq!(extended.error_message, "quota");
        let full = parse_partial_success(b"").unwrap();
        assert_eq!(full.rejected_spans, 0);
        assert!(full.error_message.is_empty());
        let snake = parse_partial_success(br#"{"partial_success":{"rejected_spans":2}}"#).unwrap();
        assert_eq!(snake.rejected_spans, 2);
        assert!(snake.error_message.is_empty());
        let malformed = parse_partial_success(b"not json").unwrap_err();
        assert!(
            malformed.starts_with("invalid OTLP response: "),
            "malformed JSON refusal: {malformed}"
        );
        for (body, expected) in [
            (b"[]".as_slice(), "OTLP response must be an object"),
            (
                br#"{"partialSuccess":true}"#.as_slice(),
                "OTLP partialSuccess must be an object",
            ),
            (
                br#"{"partialSuccess":{"rejectedSpans":-1}}"#.as_slice(),
                "invalid OTLP rejectedSpans",
            ),
        ] {
            assert_eq!(
                parse_partial_success(body).unwrap_err(),
                expected,
                "{body:?}"
            );
        }
    }

    pub(in crate::server) fn serve_collector_once(
        status: u16,
        body: &'static [u8],
    ) -> (String, std::thread::JoinHandle<[Vec<u8>; 1]>) {
        serve_collector(move |_, _| (status, body))
    }

    /// Loopback collector with a bounded number of requests and scripted replies.
    pub(in crate::server) fn serve_collector<const N: usize>(
        mut reply: impl FnMut(usize, &[u8]) -> (u16, &'static [u8]) + Send + 'static,
    ) -> (String, std::thread::JoinHandle<[Vec<u8>; N]>) {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("loopback should bind");
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!(
            "http://{}/v1/traces",
            listener.local_addr().expect("address")
        );
        let receive = move |index| {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(
                            std::time::Instant::now() < deadline,
                            "collector received no request before deadline"
                        );
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("collector accept: {error}"),
                }
            };
            stream.set_nonblocking(false).unwrap();
            let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(10)));
            let mut head = Vec::new();
            let mut byte = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") && head.len() < 65536 {
                match stream.read(&mut byte) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => head.push(byte[0]),
                }
            }
            let length = String::from_utf8_lossy(&head)
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    (name.trim().eq_ignore_ascii_case("content-length"))
                        .then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            let mut request = vec![0u8; length];
            stream.read_exact(&mut request).unwrap();
            let (status, body) = reply(index, &request);
            if status == 0 {
                return request; // Transport error: close without a response.
            }
            let reason = if status == 200 { "OK" } else { "Error" };
            // The 302 retry-status case is a real redirect: a client that
            // follows this unusable target fails as a transport retry rather
            // than being classified as a non-retryable HTTP response.
            let location = if status == 302 {
                "location: http://127.0.0.1:0/v1/traces\r\n"
            } else {
                ""
            };
            let _ = stream.write_all(
                format!(
                    "HTTP/1.1 {status} {reason}\r\n{location}content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            );
            let _ = stream.write_all(body);
            request
        };
        let handle = std::thread::spawn(move || std::array::from_fn(receive));
        (endpoint, handle)
    }

    #[tokio::test]
    async fn observation_cycle_cursors_follow_final_outcomes_and_run_presence() {
        tokio::time::timeout(Duration::from_secs(15), async {
            let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
                .unwrap()
                .join(format!("qcg-otlp-cycle-{}", uuid::Uuid::now_v7()));
            let service =
                crate::tests::single_run_service(root.join("generators"), root.join("runs"));
            let client = otlp_client_builder(Duration::from_secs(2))
                .no_proxy()
                .build()
                .unwrap();
            let shutdown = tokio_util::sync::CancellationToken::new();
            let mut cursors = BTreeMap::new();
            let bad = root.join("runs/bad/meta");
            std::fs::create_dir_all(&bad).unwrap();
            std::fs::write(bad.join("journal.jsonl"), "{bad json\n").unwrap();
            // Exercise malformed-journal isolation rather than a missing lock.
            std::fs::write(bad.join(".journal.lock"), b"").unwrap();
            let id = "good-run".to_string();
            let meta = root.join("runs").join(&id).join("meta");
            std::fs::create_dir_all(&meta).unwrap();
            // An internal envelope without a public payload schema: the
            // observation path must not fold execution state.
            let event = json!({
                "t": "budget_charged", "seq": 1, "ts": "2026-01-01T00:00:00Z",
                "run_id": id, "trace_id": "ab".repeat(16), "span_id": "cd".repeat(8),
                "node": "build", "status": "success", "amount": 0,
            });
            observation_identity(&meta);
            std::fs::write(meta.join("journal.jsonl"), format!("{event}\n")).unwrap();
            // EventCursor readers require the writer-shared run lock file.
            std::fs::write(meta.join(".journal.lock"), b"").unwrap();
            let (endpoint, collector) = serve_collector_once(
                200,
                br#"{"futureEnvelope":{"version":2},"partialSuccess":{"rejectedSpans":1,"futureReason":true}}"#,
            );
            let config = OtlpConfig {
                endpoint,
                interval: Duration::from_millis(100),
            };
            export_cycle(&service, &client, &config, &mut cursors, &shutdown).await;
            collector.join().unwrap();
            assert_eq!(
                cursors.len(),
                1,
                "bad run must not block or retain a cursor"
            );
            assert!(cursors.contains_key(&id), "good run must keep its cursor");
            // The collector is now closed. A blind resend would fail, while the
            // advanced cursor reads no events and stays put.
            export_cycle(&service, &client, &config, &mut cursors, &shutdown).await;
            let empty = service
                .read_event_batch(&id, cursors[&id].clone())
                .await
                .unwrap();
            assert!(
                empty.events.is_empty(),
                "cursor must advance past the exported event"
            );
            std::fs::remove_dir_all(meta.parent().unwrap()).unwrap();
            export_cycle(&service, &client, &config, &mut cursors, &shutdown).await;
            assert!(cursors.is_empty(), "GC must prune cursors on every cycle");
            drop(service);
            std::fs::remove_dir_all(root).unwrap();
        })
        .await
        .expect("OTLP observation cycle exceeded the whole-test deadline");
    }

    #[tokio::test]
    async fn collector_http_errors_follow_otlp_retry_statuses() {
        let client = otlp_client_builder(Duration::from_secs(2))
            .no_proxy()
            .build()
            .unwrap();
        for (status, retryable) in [
            (302, false),
            (400, false),
            (429, true),
            (500, false),
            (502, true),
            (503, true),
            (504, true),
        ] {
            let (endpoint, collector) = serve_collector_once(status, b"not a success response");
            let error = post_json(&client, &endpoint, "{}").await.unwrap_err();
            match error {
                PostError::Retry(error) => {
                    assert!(retryable, "HTTP {status} must be discarded, not retried");
                    assert_eq!(
                        error,
                        format!("collector returned HTTP {status}"),
                        "HTTP {status} retry diagnostic"
                    );
                }
                PostError::Discard(reason) => {
                    assert!(!retryable, "HTTP {status} must be retried, not discarded");
                    assert_eq!(
                        reason,
                        format!("collector returned HTTP {status}"),
                        "HTTP {status} discard diagnostic"
                    );
                }
            }
            collector.join().unwrap();
        }
    }

    #[tokio::test]
    async fn trace_cursor_retries_transient_batch_and_skips_permanent_rejection() {
        let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("qcg-otlp-rejected-{}", uuid::Uuid::now_v7()));
        let service = crate::tests::single_run_service(root.join("generators"), root.join("runs"));
        let run = "run-1";
        let journal = engine::JournalWriter::create(
            &root.join("runs/run-1/meta/journal.jsonl"),
            run,
            false,
            None,
        )
        .unwrap();
        observation_identity(&root.join("runs/run-1/meta"));
        journal
            .event("budget_charged", json!({"amount": 1}))
            .unwrap();
        let client = otlp_client_builder(Duration::from_secs(2))
            .no_proxy()
            .build()
            .unwrap();
        let shutdown = tokio_util::sync::CancellationToken::new();
        let mut cursors = BTreeMap::new();
        // An oversized 2xx is final too, even though its body cannot be parsed.
        let oversized = &[b'x'; MAX_RESPONSE_BYTES + 1];
        let (endpoint, collector) = serve_collector::<4>(|index, _| match index {
            0 => (503, b""),
            1 => (400, b""),
            2 => (200, oversized),
            _ => (200, b""),
        });
        let config = OtlpConfig {
            endpoint,
            interval: Duration::from_millis(100),
        };

        export_cycle(&service, &client, &config, &mut cursors, &shutdown).await;
        assert!(
            !cursors.contains_key(run),
            "transient failure must keep the cursor unchanged"
        );
        export_cycle(&service, &client, &config, &mut cursors, &shutdown).await;
        assert!(
            cursors.contains_key(run),
            "permanent rejection must advance the cursor"
        );
        journal
            .event("budget_charged", json!({"amount": 2}))
            .unwrap();
        export_cycle(&service, &client, &config, &mut cursors, &shutdown).await;
        journal
            .event("budget_charged", json!({"amount": 3}))
            .unwrap();
        export_cycle(&service, &client, &config, &mut cursors, &shutdown).await;

        let [first, retried, oversized_response, later] = collector.join().unwrap();
        assert_eq!(
            first, retried,
            "transient failure must retry the same batch"
        );
        for (label, request, seq) in [
            ("initial batch retried then rejected", first, 1),
            ("oversized response", oversized_response, 2),
            ("later export", later, 3),
        ] {
            let payload: Value = serde_json::from_slice(&request).unwrap();
            let spans = payload["resourceSpans"][0]["scopeSpans"][0]["spans"]
                .as_array()
                .unwrap();
            assert_eq!(spans.len(), 1, "{label} carries one span");
            assert_eq!(
                spans[0]["spanId"],
                api::span_id_for_seq(seq),
                "{label} span identity"
            );
        }
        drop(journal);
        drop(service);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[derive(Clone)]
    struct CapturedWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    // Holding the log-capture lock across awaits is the serialization
    // mechanism itself; see error::log_capture_lock. with_subscriber
    // registers its Dispatch process-wide, so registration must not race
    // another test's capture.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn read_failures_stay_out_of_export_diagnostics() {
        if crate::tests::isolate_environment_test(
            "server::otlp::tests::read_failures_stay_out_of_export_diagnostics",
        ) {
            return;
        }
        let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("qcg-otlp-read-{}", uuid::Uuid::now_v7()));
        let service = crate::tests::single_run_service(root.join("generators"), root.join("runs"));
        let client = otlp_client_builder(Duration::from_secs(2))
            .no_proxy()
            .build()
            .unwrap();
        let shutdown = tokio_util::sync::CancellationToken::new();
        let mut cursors = BTreeMap::new();
        let sentinel = "SENTINEL_OTLP_JOURNAL_PRIVATE_TEXT_9f3a";
        let bad = "bad-read";
        let meta = root.join("runs").join(bad).join("meta");
        std::fs::create_dir_all(&meta).unwrap();
        observation_identity(&meta);
        std::fs::write(meta.join("journal.jsonl"), format!("{sentinel} not json\n")).unwrap();
        std::fs::write(meta.join(".journal.lock"), b"").unwrap();
        let unreachable = OtlpConfig {
            endpoint: "http://127.0.0.1:1/v1/traces".into(),
            interval: Duration::from_millis(100),
        };
        let _capture_guard = crate::server::error::log_capture_lock();
        let output = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let writer = std::sync::Arc::clone(&output);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || CapturedWriter(std::sync::Arc::clone(&writer)))
            .finish();
        export_cycle(&service, &client, &unreachable, &mut cursors, &shutdown)
            .with_subscriber(subscriber)
            .await;
        let output = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert!(
            output.contains("otlp_trace_read_error"),
            "read failure must log the read diagnostic"
        );
        assert!(
            output.contains("read_event_batch") && output.contains("cause="),
            "read diagnostic must include its operation and cause"
        );
        assert!(
            output.contains(bad),
            "read diagnostic must identify the failing run"
        );
        assert!(
            !output.contains("otlp_trace_export_error"),
            "read failure must not log an export diagnostic"
        );
        assert!(
            !output.contains("otlp_trace_retryable_http_status"),
            "read failure must not log an HTTP-status diagnostic"
        );
        assert!(
            !output.contains(sentinel),
            "read diagnostic must not leak journal content"
        );
        assert!(
            !output.contains("journal.jsonl"),
            "read diagnostic must not leak the journal path"
        );
        assert!(
            !output.contains(root.as_str()),
            "read diagnostic must not leak the run store root"
        );

        std::fs::remove_dir_all(root.join("runs").join(bad)).unwrap();
        let good = "good-export";
        let journal = engine::JournalWriter::create(
            &root.join("runs/good-export/meta/journal.jsonl"),
            good,
            false,
            None,
        )
        .unwrap();
        observation_identity(&root.join("runs/good-export/meta"));
        journal
            .event("budget_charged", json!({"amount": 1}))
            .unwrap();
        let output = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let writer = std::sync::Arc::clone(&output);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || CapturedWriter(std::sync::Arc::clone(&writer)))
            .finish();
        export_cycle(&service, &client, &unreachable, &mut cursors, &shutdown)
            .with_subscriber(subscriber)
            .await;
        let output = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert!(
            output.contains("otlp_trace_export_error"),
            "export failure must log the export diagnostic"
        );
        assert!(
            output.contains(good),
            "export diagnostic must identify the failing run"
        );
        assert!(
            !output.contains("otlp_trace_read_error"),
            "export failure must not log a read diagnostic"
        );
        assert!(
            !output.contains("otlp_trace_retryable_http_status"),
            "transport failure must not log an HTTP-status diagnostic"
        );
        drop(journal);
        drop(service);
        std::fs::remove_dir_all(root).unwrap();
    }
}
