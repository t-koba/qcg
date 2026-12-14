//! Cumulative GenAI metrics over durable route observations in a run store.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::body::Bytes;
use serde_json::{Value, json};
use service::{EventCursor, LocalService, MetricsIndexLease, MetricsPendingRuns};

use super::config::AppState;
use super::otlp::{
    EXPORT_FAILURES, OtlpConfig, PostError, collector, http_cause, parse_rejections, post_json,
    string_attribute,
};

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
    lock: Arc<MetricsIndexLease>,
    start: u64,
}

impl MetricsLease {
    pub(super) fn acquire(runs_dir: &camino::Utf8Path) -> Result<Self, String> {
        let lock = Arc::new(MetricsIndexLease::acquire(runs_dir)?);
        Ok(Self {
            lock,
            start: MetricsIndexLease::now().map_err(|error| error.to_string())?,
        })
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
            tracing::error!(
                diagnostic_code = "otlp_metrics_client_build_error",
                operation = "build_client", endpoint = %collector(&config.export.endpoint),
                cause = %http_cause(&error),
                "OTLP metrics exporter could not start"
            );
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
                // Local reads report their own failures, not collector errors.
                if metrics.read_store(&state.service, &lease).await.is_err() {
                    return Ok(());
                }
                metrics.export(&client, &config.export.endpoint, MetricsIndexLease::now().map_err(|_| "clock")?).await
            } => {
                if let Err(error) = result {
                    if let Some(http_status) = super::otlp::retryable_http_status(&error) {
                        tracing::warn!(
                            diagnostic_code = "otlp_metrics_retryable_http_status",
                            operation = "export_metrics",
                            endpoint = %collector(&config.export.endpoint),
                            cause = "http_status", http_status,
                            "OTLP metrics cycle failed; pending snapshot will retry"
                        );
                    } else {
                        tracing::warn!(
                            diagnostic_code = "otlp_metrics_cycle_error",
                            operation = "export_metrics",
                            endpoint = %collector(&config.export.endpoint), cause = %error,
                            "OTLP metrics cycle failed; pending snapshot will retry"
                        );
                    }
                }
            }
        }
    }
}

type Route = [(&'static str, String); 3];

#[derive(Default)]
struct Histogram {
    count: u64,
    sum: f64,
    buckets: [u64; BOUNDS.len() + 1],
}

#[derive(Clone, Default)]
struct RunCursor {
    events: EventCursor,
    active: bool,
}

struct Metrics {
    start: u64,
    instance: String,
    series_limit: usize,
    durations: BTreeMap<(Route, Option<String>), Histogram>,
    usage: BTreeMap<&'static str, BTreeMap<Route, i64>>,
    // Retain only active route cursors and temporary progress through a
    // multi-batch marker. Commit on observation, never on a POST.
    cursors: BTreeMap<String, RunCursor>,
    // Runs with a marker or read failure not yet drained or reported
    // deleted. While non-empty no fresh export is
    // authorized; other runs still ingest above, only the publish is held.
    // One entry per failed run, so the set holds at most a page of new IDs
    // per tick (the 32-entry index page) and drains as runs resolve. A failed
    // marker is never acknowledged, so the next index cycle re-presents the
    // run for retry; reporting unresolved IDs as known also surfaces their
    // deletion through the pending-runs `deleted` list.
    unresolved: BTreeSet<String>,
    pending_runs: MetricsPendingRuns,
    pending: Option<Bytes>,
    #[cfg(test)]
    journal_reads: usize,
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
            unresolved: BTreeSet::new(),
            pending_runs: MetricsPendingRuns::default(),
            pending: None,
            #[cfg(test)]
            journal_reads: 0,
        }
    }

    async fn read_store(&mut self, service: &LocalService, lease: &MetricsLease) -> Result<(), ()> {
        let (runs, deleted) = service
            .pending_metrics_runs(
                &mut self.pending_runs,
                self.cursors
                    .keys()
                    .cloned()
                    .chain(self.unresolved.iter().cloned())
                    .collect(),
            )
            .await
            .map_err(|_| ())?;
        for run in deleted {
            self.cursors.remove(&run);
            self.unresolved.remove(&run);
        }
        let (mut over_limit, mut out_of_range, mut invalid_timestamps, mut future_timestamps) =
            (0u64, 0u64, 0u64, 0u64);
        for run in runs {
            #[cfg(test)]
            {
                self.journal_reads += 1;
            }
            let RunCursor { events, mut active } =
                self.cursors.get(&run).cloned().unwrap_or_default();
            let (batch, observed_at) = match service
                .read_pending_metrics_events(&run, events, Arc::clone(&lease.lock))
                .await
            {
                Ok(Some(batch)) => batch,
                Ok(None) => {
                    // No pending observation for this run: a prior failure
                    // for it is resolved without new events.
                    self.unresolved.remove(&run);
                    continue;
                }
                Err(_) => {
                    // The marker persists, so the next index cycle
                    // re-presents this run for retry; other runs in this
                    // page still ingest below, only the publish is held.
                    self.unresolved.insert(run);
                    continue;
                }
            };
            if batch.exhausted {
                self.unresolved.remove(&run);
            } else if batch.recovering_metrics {
                self.unresolved.insert(run.clone());
            }
            for event in batch.events {
                let kind = event["t"].as_str().unwrap();
                if api::is_terminal_event_kind(kind) {
                    active = false;
                    continue;
                }
                active = true;
                match self.observe(&event, observed_at) {
                    Ok(()) => {}
                    Err(Rejection::SeriesLimit) => over_limit += 1,
                    Err(Rejection::OutOfRange) => out_of_range += 1,
                    Err(Rejection::InvalidTimestamp) => invalid_timestamps += 1,
                    Err(Rejection::FutureTimestamp) => future_timestamps += 1,
                }
            }
            if active || !batch.exhausted {
                self.cursors.insert(
                    run,
                    RunCursor {
                        events: batch.cursor,
                        active,
                    },
                );
            } else {
                self.cursors.remove(&run);
            }
        }
        if over_limit > 0 || out_of_range > 0 || invalid_timestamps > 0 || future_timestamps > 0 {
            tracing::warn!(
                diagnostic_code = "otlp_metrics_observations_rejected",
                operation = "aggregate_metrics",
                object = "route_observations",
                cause = "limit_or_invalid_measurement",
                over_limit,
                out_of_range,
                invalid_timestamps,
                future_timestamps,
                series_limit = self.series_limit,
                "OTLP metrics rejected route observations; cumulative totals are incomplete"
            );
        }
        if self.unresolved.is_empty() {
            if self.pending_runs.recovery_incomplete() {
                return Err(());
            }
            Ok(())
        } else {
            tracing::warn!(
                diagnostic_code = "otlp_metrics_export_held",
                operation = "aggregate_metrics",
                object = "route_observations",
                cause = "unresolved_run_read_failure",
                unresolved_runs = self.unresolved.len(),
                "OTLP metrics export held until failed run observations succeed or the runs are deleted"
            );
            Err(())
        }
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
        let Some(snapshot) = &self.pending else {
            return Ok(());
        };
        match post_json(client, endpoint, snapshot.clone()).await {
            Ok(body) => {
                let (rejected, message) =
                    parse_rejections(&body, ["rejectedDataPoints", "rejected_data_points"])
                        .map_err(|_| "invalid_collector_response")?;
                if rejected > 0 || !message.is_empty() {
                    // The free-form message can echo input. Report only the
                    // rejection count and whether a warning was given.
                    tracing::warn!(
                        diagnostic_code = "otlp_metrics_partial_success",
                        operation = "export_metrics", endpoint = %collector(endpoint),
                        cause = "partial_success", rejected_data_points = rejected,
                        message_present = !message.is_empty(),
                        "OTLP metrics collector reported partial success; request will not be retried"
                    );
                }
            }
            Err(PostError::Retry(error)) => return Err(error),
            Err(PostError::Discard(reason)) => {
                EXPORT_FAILURES.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    diagnostic_code = "otlp_metrics_discard",
                    operation = "export_metrics", endpoint = %collector(endpoint),
                    cause = %reason,
                    "OTLP metrics snapshot discarded; response is not retryable"
                );
            }
        }
        // Finalize only the wire snapshot; the cumulative observations remain.
        self.pending = None;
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
