//! Cumulative GenAI metrics over durable route observations in a run store.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axum::body::Bytes;
use serde_json::{Value, json};
use service::{EventCursor, LocalService};

use super::config::AppState;
use super::otlp::{OtlpConfig, parse_rejections, post_json, string_attribute};

const BOUNDS: [f64; 12] = [
    0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5., 10., 30., 60.,
];
const CUMULATIVE: u8 = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtlpMetricsConfig {
    pub export: OtlpConfig,
    pub series_limit: usize,
}

/// Stable run-store metadata, not part of any deletable journal. Never unlink
/// the lock file: peers must always contend on the same inode.
pub(super) struct MetricsLease {
    file: File,
    start: u64,
}

impl MetricsLease {
    pub(super) fn acquire(runs_dir: &camino::Utf8Path) -> Result<Self, String> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(runs_dir.join(".otlp-metrics.lock"))
            .map_err(|error| format!("cannot open OTLP metrics store lock: {error}"))?;
        match file.try_lock() {
            Ok(()) => Ok(Self { file, start: now()? }),
            Err(TryLockError::WouldBlock) => Err("run store already has an OTLP metrics exporter; configure OTLP_METRICS_ENDPOINT on only one server per store".into()),
            Err(TryLockError::Error(error)) => Err(format!("cannot acquire OTLP metrics store lock: {error}")),
        }
    }
}

impl Drop for MetricsLease {
    fn drop(&mut self) {
        // A concurrent fork can keep the descriptor alive until exec.
        if let Err(error) = self.file.unlock() {
            tracing::warn!(%error, "could not explicitly release OTLP metrics store lock");
        }
    }
}

pub(super) async fn run_exporter(
    state: Arc<AppState>,
    config: OtlpMetricsConfig,
    lease: MetricsLease,
) {
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
    {
        Ok(client) => client,
        Err(error) => {
            tracing::error!(%error, "OTLP metrics exporter could not start");
            return;
        }
    };
    let mut metrics = Metrics::new(lease.start, config.series_limit);
    let mut interval = tokio::time::interval(config.export.interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tracing::info!(
        endpoint = %config.export.redacted_endpoint(),
        interval_ms = config.export.interval.as_millis(),
        series_limit = config.series_limit,
        "resident OTLP GenAI metrics exporter started"
    );
    loop {
        tokio::select! {
            biased;
            _ = state.shutdown.cancelled() => return,
            _ = interval.tick() => {}
        }
        tokio::select! {
            biased;
            _ = state.shutdown.cancelled() => return,
            result = async {
                metrics.read_store(&state.service).await?;
                metrics.export(&client, &config.export.endpoint, now()?).await
            } => {
                if let Err(error) = result {
                    tracing::warn!(%error, "OTLP metrics cycle failed; pending snapshot will retry");
                }
            }
        }
    }
}

fn now() -> Result<u64, String> {
    SystemTime::UNIX_EPOCH
        .elapsed()
        .ok()
        .and_then(|elapsed| u64::try_from(elapsed.as_nanos()).ok())
        .ok_or_else(|| "clock is outside OTLP timestamp range".into())
}

type Route = [(&'static str, String); 3];

#[derive(Default)]
struct Histogram {
    count: u64,
    sum: f64,
    buckets: [u64; BOUNDS.len() + 1],
}

struct Metrics {
    start: u64,
    instance: String,
    series_limit: usize,
    durations: BTreeMap<(Route, Option<String>), Histogram>,
    usage: BTreeMap<&'static str, BTreeMap<Route, i64>>,
    // EventCursor enforces the per-run sequence high-water mark, including
    // on journal replacement. Commit it on observation, never on a POST.
    cursors: BTreeMap<String, EventCursor>,
    pending: Option<Bytes>,
}

impl Metrics {
    fn new(start: u64, series_limit: usize) -> Self {
        Self {
            start,
            instance: uuid::Uuid::now_v7().to_string(),
            series_limit,
            durations: BTreeMap::new(),
            usage: BTreeMap::new(),
            cursors: BTreeMap::new(),
            pending: None,
        }
    }

    async fn read_store(&mut self, service: &LocalService) -> Result<(), String> {
        let runs = match service.observable_run_ids().await {
            Ok(runs) => runs,
            Err(error) => {
                tracing::warn!(%error, "OTLP metrics exporter could not list runs");
                return Ok(()); // Still retry/ship the cumulative snapshot.
            }
        };
        self.cursors
            .retain(|run, _| runs.binary_search(run).is_ok());
        let (mut over_limit, mut out_of_range, mut invalid_timestamps, mut future_timestamps) =
            (0u64, 0u64, 0u64, 0u64);
        for run in runs {
            let cursor = self.cursors.get(&run).cloned().unwrap_or_default();
            match service.read_event_batch(&run, cursor).await {
                Ok(batch) => {
                    let observed_at = now()?;
                    for event in batch.events {
                        match self.observe(&event, observed_at) {
                            Ok(()) => {}
                            Err(Rejection::SeriesLimit) => over_limit += 1,
                            Err(Rejection::OutOfRange) => out_of_range += 1,
                            Err(Rejection::InvalidTimestamp) => invalid_timestamps += 1,
                            Err(Rejection::FutureTimestamp) => future_timestamps += 1,
                        }
                    }
                    self.cursors.insert(run, batch.cursor);
                }
                Err(error) => {
                    tracing::warn!(run_id = %run, %error, "OTLP metrics exporter could not read run events")
                }
            }
        }
        if over_limit > 0 || out_of_range > 0 || invalid_timestamps > 0 || future_timestamps > 0 {
            tracing::warn!(
                over_limit,
                out_of_range,
                invalid_timestamps,
                future_timestamps,
                series_limit = self.series_limit,
                "OTLP metrics rejected route observations; cumulative totals are incomplete"
            );
        }
        Ok(())
    }

    fn observe(&mut self, event: &Value, observed_at: u64) -> Result<(), Rejection> {
        let Some(kind) = event["t"]
            .as_str()
            .filter(|kind| api::is_llm_route_event(kind))
        else {
            return Ok(());
        };
        let Some(timestamp) = event["ts"].as_str().and_then(api::otlp_unix_nano) else {
            return Err(Rejection::InvalidTimestamp);
        };
        if timestamp < self.start {
            return Ok(()); // Expected historical replay, not a rejected observation.
        }
        if timestamp > observed_at {
            return Err(Rejection::FutureTimestamp);
        }
        let Some(route) = api::LlmRouteSpan::from_flat(kind, event) else {
            return Ok(());
        };
        let duration = route
            .time_range()
            .map(|(start, end)| (end - start) as f64 / 1e9);
        // Token usage is independent of duration: when the logical operation
        // and provider response are known, a malformed/missing timer must not
        // erase an otherwise truthful usage contribution.
        let attrs = route
            .attributes()
            .map(|(key, value)| (key, value.to_owned()));
        let duration_key = duration.map(|_| (attrs.clone(), route.error_type()));
        let mut new_series = duration_key
            .as_ref()
            .map_or(0, |key| usize::from(!self.durations.contains_key(key)));
        let series = self.durations.len() + self.usage.values().map(BTreeMap::len).sum::<usize>();
        let attrs = &attrs;
        // Check every contribution before writing any of them. Observations
        // that exceed the cap never create partial duration/usage series.
        let mut updated = Vec::new();
        for (name, count) in route.token_usage().filter(|(_, count)| *count > 0) {
            let prior = self
                .usage
                .get(name)
                .and_then(|points| points.get(attrs))
                .copied();
            new_series += usize::from(prior.is_none());
            let count = i64::try_from(count)
                .ok()
                .and_then(|count| prior.unwrap_or(0).checked_add(count))
                .ok_or(Rejection::OutOfRange)?;
            updated.push((name, count));
        }
        if new_series > self.series_limit.saturating_sub(series) {
            return Err(Rejection::SeriesLimit);
        }
        for (name, count) in updated {
            self.usage
                .entry(name)
                .or_default()
                .insert(attrs.clone(), count);
        }
        if let (Some(duration_key), Some(duration)) = (duration_key, duration) {
            let histogram = self.durations.entry(duration_key).or_default();
            histogram.count += 1;
            histogram.sum += duration;
            histogram.buckets[BOUNDS.partition_point(|bound| *bound < duration)] += 1;
        }
        Ok(())
    }

    fn snapshot(&self, end: u64) -> Option<Bytes> {
        if self.durations.is_empty() && self.usage.is_empty() {
            return None;
        }
        let end = end.max(self.start).to_string();
        let start = self.start.to_string();
        let mut metrics = Vec::new();
        if !self.durations.is_empty() {
            let duration_points = self
                .durations
                .iter()
                .map(|((route, error), point)| {
                    let mut attributes = attributes(route);
                    if let Some(error) = error {
                        attributes.push(string_attribute("error.type", error));
                    }
                    json!({
                        "attributes": attributes,
                        "startTimeUnixNano": start, "timeUnixNano": end,
                        "count": point.count.to_string(), "sum": point.sum,
                        "explicitBounds": BOUNDS, "bucketCounts": point.buckets.map(|n| n.to_string())
                    })
                })
                .collect::<Vec<_>>();
            metrics.push(json!({
                "name": "gen_ai.client.inference.duration", "unit": "s",
                "histogram": {"aggregationTemporality": CUMULATIVE, "dataPoints": duration_points}
            }));
        }
        for (name, points) in &self.usage {
            let points = points
                .iter()
                .map(|(route, count)| {
                    let mut attributes = attributes(route);
                    if *name != "reasoning.output_tokens" {
                        attributes.push(string_attribute("gen_ai.token.modality", "unknown"));
                    }
                    json!({
                        "attributes": attributes,
                        "startTimeUnixNano": start, "timeUnixNano": end, "asInt": count.to_string()
                    })
                })
                .collect::<Vec<_>>();
            metrics.push(json!({
                "name": format!("gen_ai.client.inference.usage.{name}"), "unit": "{token}",
                "sum": {"aggregationTemporality": CUMULATIVE, "isMonotonic": true, "dataPoints": points}
            }));
        }
        let resource_metrics = json!({ "resourceMetrics": [{
            "resource": { "attributes": [
                string_attribute("service.name", &policy::default_service_name()),
                string_attribute("service.instance.id", &self.instance)
            ] },
            "scopeMetrics": [{
                "scope": { "name": "harness", "version": env!("CARGO_PKG_VERSION") },
                "metrics": metrics
            }]
        }] });
        Some(Bytes::from(resource_metrics.to_string()))
    }

    async fn export(
        &mut self,
        client: &reqwest::Client,
        endpoint: &str,
        end: u64,
    ) -> Result<(), String> {
        if self.pending.is_none() {
            self.pending = self.snapshot(end);
        }
        if let Some(snapshot) = &self.pending {
            let body = post_json(client, endpoint, snapshot.clone()).await?;
            let (rejected, message) =
                parse_rejections(&body, ["rejectedDataPoints", "rejected_data_points"])?;
            if rejected > 0 || !message.is_empty() {
                // OTLP requires clients not to retry partial-success
                // responses. The free-form message can echo input, so expose
                // only the rejection count and whether a warning was given.
                tracing::warn!(
                    rejected_data_points = rejected,
                    message_present = !message.is_empty(),
                    "OTLP metrics collector reported partial success; request will not be retried"
                );
            }
            self.pending = None;
        }
        Ok(())
    }
}

fn attributes(route: &Route) -> Vec<Value> {
    route
        .iter()
        .map(|(key, value)| string_attribute(key, value))
        .collect()
}

#[derive(Debug, PartialEq, Eq)]
enum Rejection {
    SeriesLimit,
    OutOfRange,
    InvalidTimestamp,
    FutureTimestamp,
}

#[cfg(test)]
mod tests;
