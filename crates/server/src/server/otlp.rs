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
        policy::redact_urls_in_text(&self.endpoint)
    }
}

const DEFAULT_METRICS_SERIES_LIMIT: usize = 4096;

type OtlpConfigs = (Option<OtlpConfig>, Option<OtlpMetricsConfig>);

/// Resolve the independent endpoints and their shared cadence once at boot.
pub(crate) fn resolve_otlp_config() -> Result<OtlpConfigs, String> {
    fn optional_env(name: &str) -> Result<Option<String>, String> {
        match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => Err(format!("{name} must be Unicode")),
        }
    }
    resolve_otlp_config_values(
        optional_env("OTLP_ENDPOINT")?,
        optional_env("OTLP_METRICS_ENDPOINT")?,
        optional_env("OTLP_INTERVAL_MS")?,
        optional_env("OTLP_METRICS_SERIES_LIMIT")?,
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

/// Resident export loop. Each tick exports only records after the per-run
/// cursor; a rejected POST leaves the cursor unchanged so the batch retries.
pub(crate) async fn run_exporter(state: Arc<AppState>, config: OtlpConfig) {
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
    {
        Ok(client) => client,
        Err(error) => {
            tracing::error!(%error, "OTLP exporter client could not be built; export disabled");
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
            tracing::warn!(%error, "OTLP exporter could not list runs");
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
                        .map_err(|error| error.to_string())?;
                    let outcome = if batch.events.is_empty() {
                        None
                    } else {
                        Some(export_batch(client, endpoint, &run, &batch.events).await?)
                    };
                    Ok::<_, String>((batch.cursor, outcome))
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
            Ok((cursor, outcome)) => {
                if let Some(outcome) = outcome {
                    REJECTED_SPANS.fetch_add(outcome.rejected_spans as u64, Ordering::Relaxed);
                    if outcome.rejected_spans > 0 || !outcome.error_message.is_empty() {
                        tracing::warn!(run_id=%run,rejected_spans=outcome.rejected_spans,error_message=%outcome.error_message,"OTLP partial success advances accepted spans without full resend");
                    }
                }
                cursors.insert(run, cursor);
            }
            Err(error) => {
                EXPORT_FAILURES.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(run_id=%run,%error,"OTLP export failed; batch will retry");
            }
        }
    }
}

/// Outcome of one collector POST (F11-03). A 2xx with `partial_success`
/// rejections still advances the cursor for accepted spans (no blind full
/// resend per the OTLP spec) but reports the rejection so monitoring does
/// not mistake it for full success.
#[derive(Debug)]
pub struct ExportOutcome {
    pub rejected_spans: i64,
    pub error_message: String,
}

/// Posts one batch. Non-2xx responses and transport errors are reported so
/// the caller can retry without advancing the cursor. A 2xx body is read
/// bounded and inspected for OTLP `partial_success`: rejections are
/// reported via [`ExportOutcome`] instead of being treated as full success.
async fn export_batch(
    client: &reqwest::Client,
    endpoint: &str,
    run_id: &str,
    events: &[Value],
) -> Result<ExportOutcome, String> {
    let payload = trace_payload(run_id, events)?;
    let encoded = serde_json::to_vec(&payload).map_err(|error| error.to_string())?;
    parse_partial_success(&post_json(client, endpoint, encoded).await?)
}

pub(super) async fn post_json(
    client: &reqwest::Client,
    endpoint: &str,
    encoded: impl Into<reqwest::Body>,
) -> Result<Vec<u8>, String> {
    let response = client
        .post(endpoint)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(encoded)
        .send()
        .await
        .map_err(|error| error.without_url().to_string())?;
    if !response.status().is_success() {
        return Err(format!(
            "collector rejected the payload: {}",
            response.status()
        ));
    }
    read_bounded_body(response, 64 * 1024).await
}

/// Reads a collector response body with an explicit bound (F11) so a
/// misbehaving collector cannot grow memory via an unbounded read.
pub async fn read_bounded_body(
    response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, String> {
    let mut body = Vec::new();
    let mut response = response;
    while let Some(chunk) = response.chunk().await.map_err(|error| error.to_string())? {
        if body.len().saturating_add(chunk.len()) > limit {
            return Err(format!("collector response exceeded {limit} bytes"));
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
    let fields = value.as_object().ok_or("OTLP response must be an object")?;
    if fields
        .keys()
        .any(|key| !matches!(key.as_str(), "partialSuccess" | "partial_success"))
    {
        return Err("unrecognized OTLP response field".into());
    }
    let (mut rejected, mut message_text) = (0, String::new());
    if let Some(partial) = value
        .get("partialSuccess")
        .or_else(|| value.get("partial_success"))
    {
        let fields = partial
            .as_object()
            .ok_or("OTLP partialSuccess must be an object")?;
        if fields.keys().any(|key| {
            key != camel
                && key != snake
                && !matches!(key.as_str(), "errorMessage" | "error_message")
        }) {
            return Err("unrecognized OTLP partialSuccess field".into());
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
    use super::*;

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
        assert_eq!(resolve(None, None).unwrap(), None);
        assert!(
            resolve(None, Some("1000"))
                .unwrap_err()
                .contains("OTLP_INTERVAL_MS")
        );
        assert!(
            resolve(Some("ftp://collector"), None)
                .unwrap_err()
                .contains("scheme")
        );
        assert_eq!(
            resolve(Some("https://collector.example/v1/traces"), None)
                .unwrap()
                .unwrap()
                .interval,
            Duration::from_secs(5)
        );
        assert!(resolve(Some("https://collector.example/v1/traces"), Some("99")).is_err());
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
            assert!(
                resolve(None, Some(endpoint), None, None)
                    .unwrap_err()
                    .contains("OTLP_METRICS_ENDPOINT")
            );
        }
        for limit in ["", "0", "-1", "many"] {
            assert!(
                resolve(None, Some(metrics_url), None, Some(limit))
                    .unwrap_err()
                    .contains("OTLP_METRICS_SERIES_LIMIT")
            );
        }
        assert!(resolve(None, Some(metrics_url), Some("99"), None).is_err());
        assert!(resolve(Some(trace_url), None, None, Some("3")).is_err());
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
        assert!(error.contains("trace_id"), "{error}");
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
                (None, status),
                (
                    Some(json!({"code": "user_cancel", "message": "operator stopped it"})),
                    "user_cancel: operator stopped it",
                ),
            ];
            for (reason, expected_cause) in cases {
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
                assert_eq!(span["status"]["code"], 2, "{status} must not be OK");
                assert_eq!(
                    span["status"]["message"], expected_cause,
                    "{status} must carry its durable cause"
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
        let events = ["success", "clean", "indeterminate"]
            .into_iter()
            .enumerate()
            .map(|(index, status)| {
                let mut event = json!({
                    "t": "operation_finished", "seq": index + 1,
                    "ts": format!("2026-01-01T00:00:0{index}Z"),
                    "run_id": "run-1", "trace_id": "ab".repeat(16),
                    "span_id": format!("{:016x}", index + 1),
                    "node": "build", "operation_id": format!("op-{index}"),
                    "status": status,
                });
                // The writer stores a failure reason as a plain string; it has
                // no structured code, so error.type must fall back to the kind.
                if status != "success" {
                    event["reason"] = Value::String("effect failed".to_string());
                }
                event
            })
            .collect::<Vec<_>>();
        let payload = trace_payload("run-1", &events).expect("records should map");
        let spans = payload["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array()
            .expect("spans");
        let error_type = |span: &Value| {
            span["attributes"]
                .as_array()
                .expect("attributes")
                .iter()
                .find(|attribute| attribute["key"] == "error.type")
                .and_then(|attribute| attribute["value"]["stringValue"].as_str())
                .map(str::to_owned)
        };
        for (span, (expected_code, expected_error_type)) in spans.iter().zip([
            (1_u64, None),
            (2_u64, Some("operation_finished")),
            (2_u64, Some("operation_finished")),
        ]) {
            assert_eq!(span["name"], "event operation_finished");
            assert_eq!(span["status"]["code"], expected_code);
            assert_eq!(error_type(span).as_deref(), expected_error_type);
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
            "exhaustion": {"resource": "elapsed_seconds", "used": 1, "allowed": 1},
            "during": "interaction",
        })];
        let payload = trace_payload("run-1", &events).expect("record should map");
        let span = &payload["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
        assert_eq!(span["status"]["code"], 2, "budget breach must be ERROR");
        let attributes = span["attributes"].as_array().expect("attributes");
        assert!(
            attributes.iter().any(|attribute| {
                attribute["key"] == "error.type"
                    && attribute["value"]["stringValue"] == "elapsed_exceeded"
            }),
            "error.type falls back to the kind without a reason code"
        );
    }

    #[test]
    fn error_type_attribute_uses_reason_code_or_kind_on_error_spans() {
        let events = vec![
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
        fn error_type(span: &Value) -> Option<&str> {
            span["attributes"]
                .as_array()
                .expect("attributes")
                .iter()
                .find(|attribute| attribute["key"] == "error.type")
                .map(|attribute| attribute["value"]["stringValue"].as_str().unwrap())
        }
        assert_eq!(spans[0]["status"]["code"], 2);
        assert_eq!(error_type(&spans[0]), Some("execution_failed"));
        assert_eq!(spans[1]["status"]["code"], 2);
        assert_eq!(error_type(&spans[1]), Some("hook_failed"));
        assert_eq!(spans[2]["status"]["code"], 1);
        assert_eq!(error_type(&spans[2]), None, "OK spans carry no error.type");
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
        let full = parse_partial_success(b"").unwrap();
        assert_eq!(full.rejected_spans, 0);
        let snake = parse_partial_success(br#"{"partial_success":{"rejected_spans":2}}"#).unwrap();
        assert_eq!(snake.rejected_spans, 2);
        for body in [
            b"not json".as_slice(),
            b"[]",
            br#"{"partialSuccess":true}"#,
            br#"{"partialSuccess":{"rejectedSpans":-1}}"#,
        ] {
            assert!(parse_partial_success(body).is_err());
        }
    }

    /// Minimal collector double: serves one scripted response per test.
    pub(in crate::server) fn serve_collector_once(
        status: u16,
        body: &'static [u8],
    ) -> (String, std::thread::JoinHandle<Vec<u8>>) {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("loopback should bind");
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!(
            "http://{}/v1/traces",
            listener.local_addr().expect("address")
        );
        let handle = std::thread::spawn(move || {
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
            let mut drained = vec![0u8; length];
            stream.read_exact(&mut drained).unwrap();
            if status == 0 {
                return drained; // Transport error: close without a response.
            }
            let reason = if status == 200 { "OK" } else { "Error" };
            let _ = stream.write_all(
                format!(
                    "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            );
            let _ = stream.write_all(body);
            drained
        });
        (endpoint, handle)
    }

    fn sample_events() -> Vec<Value> {
        vec![json!({
            "t": "step_finished",
            "seq": 1,
            "ts": "2026-01-01T00:00:00Z",
            "run_id": "run-1",
            "trace_id": "ab".repeat(16),
            "span_id": "cd".repeat(8),
            "node": "build",
            "status": "success",
        })]
    }

    #[tokio::test]
    async fn observation_cycles_isolate_corruption_advance_partial_success_and_prune_gc() {
        tokio::time::timeout(Duration::from_secs(15), async {
            let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
                .unwrap()
                .join(format!("qcg-otlp-cycle-{}", uuid::Uuid::now_v7()));
            let service =
                crate::tests::single_run_service(root.join("generators"), root.join("runs"));
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(2))
                .build()
                .unwrap();
            let shutdown = tokio_util::sync::CancellationToken::new();
            let mut cursors = BTreeMap::new();
            let bad = root.join("runs/bad/meta");
            std::fs::create_dir_all(&bad).unwrap();
            std::fs::write(bad.join("journal.jsonl"), "{bad json\n").unwrap();
            // Exercise malformed-journal isolation rather than a missing lock.
            std::fs::write(bad.join(".journal.lock"), b"").unwrap();
            for iteration in 0..8 {
                let id = format!("good-{iteration}");
                let meta = root.join("runs").join(&id).join("meta");
                std::fs::create_dir_all(&meta).unwrap();
                let mut event = sample_events().remove(0);
                event["run_id"] = json!(id);
                // Use an internal envelope without a public payload schema;
                // the observation path must not fold execution state.
                event["t"] = json!("budget_charged");
                event["amount"] = json!(0);
                let journal = meta.join("journal.jsonl");
                std::fs::write(&journal, format!("{event}\n")).unwrap();
                // EventCursor readers require the writer-shared run lock file.
                std::fs::write(meta.join(".journal.lock"), b"").unwrap();
                let observed = service.observable_run_ids().await.unwrap();
                assert!(
                    observed.contains(&id),
                    "new run must be observable: {observed:?}"
                );
                let batch = service
                    .read_event_batch(&id, service::EventCursor::default())
                    .await
                    .unwrap();
                assert_eq!(batch.events.len(), 1, "new journal event must be readable");
                trace_payload(&id, &batch.events).expect("the test event must map to a trace");
                let (endpoint, collector) =
                    serve_collector_once(200, br#"{"partialSuccess":{"rejectedSpans":1}}"#);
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
                assert!(cursors.contains_key(&id));
                // The collector is now closed. A blind resend would fail,
                // while the advanced cursor reads no events and stays put.
                export_cycle(&service, &client, &config, &mut cursors, &shutdown).await;
                let empty = service
                    .read_event_batch(&id, cursors[&id].clone())
                    .await
                    .unwrap();
                assert!(empty.events.is_empty());
                std::fs::remove_dir_all(meta.parent().unwrap()).unwrap();
                export_cycle(&service, &client, &config, &mut cursors, &shutdown).await;
                assert!(cursors.is_empty(), "GC must prune cursors on every cycle");
            }
            drop(service);
            std::fs::remove_dir_all(root).unwrap();
        })
        .await
        .expect("OTLP observation cycles exceeded the whole-test deadline");
    }

    #[tokio::test]
    async fn collector_outcomes_follow_the_defined_policy() {
        // F11-03: full success advances silently, partial success reports
        // rejections without blindly resending, HTTP rejection retries
        // without advancing, and a dead collector errors instead of
        // advancing.
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("client should build");
        // Full success: empty body, no rejections.
        let (endpoint, handle) = serve_collector_once(200, b"{}");
        let outcome = export_batch(&client, &endpoint, "run-1", &sample_events())
            .await
            .expect("full success must not error");
        assert_eq!(outcome.rejected_spans, 0);
        handle.join().expect("collector should finish");
        // Partial success: rejections observed, still Ok (accepted spans
        // advance; no blind full resend).
        let (endpoint, handle) = serve_collector_once(
            200,
            br#"{"partialSuccess":{"rejectedSpans":2,"errorMessage":"quota"}}"#,
        );
        let outcome = export_batch(&client, &endpoint, "run-1", &sample_events())
            .await
            .expect("partial success must not error");
        assert_eq!(outcome.rejected_spans, 2);
        assert_eq!(outcome.error_message, "quota");
        handle.join().expect("collector should finish");
        // Rejection: non-2xx errors so the caller retries with the cursor
        // unchanged.
        let (endpoint, handle) = serve_collector_once(500, b"boom");
        let error = export_batch(&client, &endpoint, "run-1", &sample_events())
            .await
            .expect_err("rejection must error");
        assert!(error.contains("500"), "{error}");
        handle.join().expect("collector should finish");
        // Disconnect: a dead collector errors instead of advancing.
        let dead_listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("loopback should bind");
        let dead_port = dead_listener.local_addr().expect("address").port();
        drop(dead_listener);
        let error = export_batch(
            &client,
            &format!("http://127.0.0.1:{dead_port}/v1/traces"),
            "run-1",
            &sample_events(),
        )
        .await
        .expect_err("disconnect must error");
        assert!(!error.is_empty());
    }
}
