use super::*;
use crate::server::otlp::{
    export_cycle,
    tests::{genai_trace, serve_collector_once},
};
use camino::{Utf8Path, Utf8PathBuf};
use std::fs;

const FIRST: &str = "2026-01-01T00:00:01Z";
const SECOND: &str = "2026-01-01T00:00:02Z";
const THIRD: &str = "2026-01-01T00:00:03Z";

fn time(ts: &str) -> u64 {
    api::otlp_unix_nano(ts).unwrap()
}

fn instruments(body: &[u8]) -> BTreeMap<String, Value> {
    let payload: Value = serde_json::from_slice(body).unwrap();
    payload["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
        .as_array()
        .unwrap()
        .iter()
        .map(|metric| (metric["name"].as_str().unwrap().to_owned(), metric.clone()))
        .collect()
}

fn attr<'a>(point: &'a Value, key: &str) -> Option<&'a str> {
    point["attributes"]
        .as_array()?
        .iter()
        .find(|attr| attr["key"] == key)?["value"]["stringValue"]
        .as_str()
}

fn counts(metrics: &Metrics) -> (u64, i64) {
    (
        metrics.durations.values().map(|h| h.count).sum(),
        metrics.usage.values().flat_map(BTreeMap::values).sum(),
    )
}

#[test]
fn maps_timed_durations_and_known_usage_to_genai_instruments() {
    let mut metrics = Metrics::new(time(FIRST), 32);
    let mut events = genai_trace::records();
    events[0]["tokens"]["input"] = json!(999); // Failure must not supply usage.
    let mut timeout = events[0].clone();
    timeout["kind"] = json!("timed_out");
    events.push(timeout);
    events[1]["tokens"]["output"] = json!(7);
    let invalid_timestamps = [
        Value::Null,
        json!("not-a-timestamp"),
        json!("9999-01-01T00:00:00Z"),
        json!("2026-01-02T00:00:00Z"),
    ]
    .map(|ts| {
        let mut event = events[1].clone();
        event["ts"] = ts;
        event
    });
    let observed_at = time("2026-01-01T00:00:10Z");
    for event in events {
        metrics.observe(&event, observed_at).unwrap();
    }
    for (event, expected) in invalid_timestamps.iter().zip([
        Rejection::InvalidTimestamp,
        Rejection::InvalidTimestamp,
        Rejection::InvalidTimestamp,
        Rejection::FutureTimestamp,
    ]) {
        assert_eq!(metrics.observe(event, observed_at), Err(expected));
    }
    let payload = metrics.snapshot(observed_at).unwrap();
    let wire = std::str::from_utf8(&payload).unwrap();
    assert!(
        !wire.contains("private-"),
        "content and provider payloads are not attributes"
    );
    assert!(
        !wire.contains(genai_trace::RUN),
        "metrics are not keyed by run"
    );

    let mut metrics = instruments(&payload);
    let duration = metrics.remove("gen_ai.client.inference.duration").unwrap();
    assert_eq!(duration["unit"], "s");
    assert_eq!(duration["histogram"]["aggregationTemporality"], 2);
    let points = duration["histogram"]["dataPoints"].as_array().unwrap();
    assert_eq!(points.len(), 4);
    assert!(points.iter().all(|point| point["count"] == "1"));
    let failures: Vec<_> = points
        .iter()
        .filter_map(|p| attr(p, "error.type"))
        .collect();
    assert_eq!(failures, ["503", "timed_out"]);
    let decision = points
        .iter()
        .find(|p| attr(p, "gen_ai.operation.name") == Some("decision"))
        .unwrap();
    assert_eq!(
        attr(decision, "gen_ai.provider.name"),
        Some("configured-decision")
    );
    assert_eq!(attr(decision, "gen_ai.request.model"), Some("v2"));
    assert_eq!(decision["sum"], 0.0);

    assert_eq!(metrics.len(), 5);
    for (name, count) in [
        ("input_tokens", "38"),
        ("output_tokens", "7"),
        ("cache_read.input_tokens", "10"),
        ("cache_write.input_tokens", "4"),
        ("reasoning.output_tokens", "8"),
    ] {
        let metric = &metrics[&format!("gen_ai.client.inference.usage.{name}")];
        assert_eq!(metric["unit"], "{token}");
        assert_eq!(metric["sum"]["aggregationTemporality"], 2);
        assert_eq!(metric["sum"]["isMonotonic"], true);
        let points = metric["sum"]["dataPoints"].as_array().unwrap();
        assert_eq!(points.len(), if name == "input_tokens" { 2 } else { 1 });
        let fallback = points
            .iter()
            .find(|point| attr(point, "gen_ai.provider.name") == Some("fallback-alias"))
            .unwrap();
        assert_eq!(fallback["asInt"], count);
        for point in points {
            assert_eq!(
                attr(point, "gen_ai.token.modality"),
                (name != "reasoning.output_tokens").then_some("unknown")
            );
            assert_eq!(attr(point, "error.type"), None);
        }
    }
}

#[test]
fn known_usage_survives_missing_or_invalid_route_timing() {
    let mut event = genai_trace::records().remove(2);
    let input = event["tokens"]["input"].as_u64().unwrap();
    let mut without_duration = event.clone();
    without_duration["inference"]["duration_ns"] = Value::Null;
    event["inference"]["started_at"] = json!("invalid-timestamp");

    let mut metrics = Metrics::new(time(FIRST), 32);
    for event in [without_duration, event] {
        metrics.observe(&event, time(THIRD)).unwrap();
    }
    assert!(metrics.durations.is_empty());
    let payload = metrics.snapshot(time(THIRD)).unwrap();
    let instruments = instruments(&payload);
    assert!(!instruments.contains_key("gen_ai.client.inference.duration"));
    let points = instruments["gen_ai.client.inference.usage.input_tokens"]["sum"]["dataPoints"]
        .as_array()
        .unwrap();
    assert_eq!(points.len(), 1);
    assert_eq!(points[0]["asInt"], (input * 2).to_string());
}

#[test]
fn histogram_uses_exact_inclusive_seconds_bounds() {
    let mut event = genai_trace::records().remove(0);
    let mut metrics = Metrics::new(time(FIRST), 1);
    for ms in [
        10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 30_000, 60_000, 61_000_u64,
    ] {
        event["inference"]["duration_ns"] = json!(ms * 1_000_000);
        metrics.observe(&event, time(SECOND)).unwrap();
    }
    let instruments = instruments(&metrics.snapshot(time(SECOND)).unwrap());
    let point = &instruments["gen_ai.client.inference.duration"]["histogram"]["dataPoints"][0];
    assert_eq!(
        point["explicitBounds"],
        json!([
            0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0
        ])
    );
    assert_eq!(point["bucketCounts"], json!(vec!["1"; 13]));
    assert_eq!(point["count"], "13");
    assert!((point["sum"].as_f64().unwrap() - 170.435).abs() < 1e-10);
}

#[test]
fn cap_rejects_new_series_atomically_but_updates_existing_series() {
    let mut metrics = Metrics::new(time(FIRST), 2);
    let mut event = genai_trace::records().remove(2); // One duration, one positive input instrument.
    metrics.observe(&event, time(THIRD)).unwrap();
    event["tokens"]["output"] = json!(42);
    assert_eq!(
        metrics.observe(&event, time(THIRD)),
        Err(Rejection::SeriesLimit)
    );
    event["tokens"]["output"] = json!(0);
    metrics.observe(&event, time(THIRD)).unwrap();
    event["model"] = json!("new-model");
    assert_eq!(
        metrics.observe(&event, time(THIRD)),
        Err(Rejection::SeriesLimit)
    );
    assert_eq!(counts(&metrics), (2, 2));
    assert_eq!(
        metrics.durations.len() + metrics.usage.values().map(BTreeMap::len).sum::<usize>(),
        2
    );
}

struct Store(Utf8PathBuf);

impl Store {
    fn new() -> Self {
        let path = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("qcg-otlp-metrics-{}", uuid::Uuid::now_v7()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn journal(&self, run_id: &str, events: &[Value]) -> Utf8PathBuf {
        let meta = self.0.join("runs").join(run_id).join("meta");
        fs::create_dir_all(&meta).unwrap();
        fs::write(meta.join(".journal.lock"), []).unwrap();
        let journal = meta.join("journal.jsonl");
        let mut content = String::new();
        for event in events {
            let mut event = event.clone();
            event["run_id"] = json!(run_id);
            content.push_str(&event.to_string());
            content.push('\n');
        }
        fs::write(&journal, content).unwrap();
        journal
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn only_one_lease_per_store_and_release_keeps_the_lock_file() {
    let store = Store::new();
    let lease = MetricsLease::acquire(&store.0).unwrap();
    let alias: &Utf8Path = &store.0.join(".");
    assert!(
        MetricsLease::acquire(alias)
            .err()
            .unwrap()
            .contains("already has an OTLP metrics exporter")
    );
    drop(lease);
    assert!(store.0.join(".otlp-metrics.lock").is_file());
    assert!(MetricsLease::acquire(alias).is_ok());
}

#[tokio::test]
async fn per_run_cursors_filter_history_and_ignore_trace_retries_and_journal_replay() {
    let store = Store::new();
    let service =
        crate::tests::single_run_service(store.0.join("generators"), store.0.join("runs"));
    let mut events = genai_trace::records();
    let historical = events.remove(0);
    let mut current = events.remove(0);
    current["tokens"] = json!({"input": 19, "output": 0});
    store.journal("run-a", &[historical.clone(), current.clone()]);

    let mut metrics = Metrics::new(time(SECOND), 32);
    let mut trace_cursors = BTreeMap::new();
    let shutdown = tokio_util::sync::CancellationToken::new();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    for _ in 0..2 {
        let (endpoint, collector) = serve_collector_once(503, b"");
        let trace = OtlpConfig {
            endpoint,
            interval: Duration::from_millis(100),
        };
        export_cycle(&service, &client, &trace, &mut trace_cursors, &shutdown).await;
        assert!(!collector.join().unwrap().is_empty());
        assert!(trace_cursors.is_empty());
        metrics.read_store(&service).await.unwrap();
        assert_eq!(counts(&metrics), (1, 19));
    }

    // Shrink run-a's journal to replay seq 2 through the same cursor, and
    // give the unrelated run-b the same seq: only run-b adds an observation.
    store.journal("run-a", std::slice::from_ref(&current));
    current["ts"] = json!(THIRD);
    store.journal("run-b", &[current]);
    metrics.read_store(&service).await.unwrap();
    assert_eq!(counts(&metrics), (2, 38));
    let mut restarted = Metrics::new(time(THIRD), 32);
    restarted.read_store(&service).await.unwrap();
    assert_eq!(counts(&restarted), (1, 19));
    let body = restarted.snapshot(time(THIRD) + 1).unwrap();
    let points = instruments(&body);
    assert_eq!(
        points["gen_ai.client.inference.duration"]["histogram"]["dataPoints"][0]["startTimeUnixNano"],
        time(THIRD).to_string()
    );
    assert_ne!(metrics.instance, restarted.instance);
}

#[tokio::test]
async fn retries_failed_posts_but_not_partial_success() {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let event = genai_trace::records().remove(2);
    let mut metrics = Metrics::new(time(FIRST), 32);
    metrics.observe(&event, time(THIRD)).unwrap();
    let original = metrics.snapshot(time(THIRD)).unwrap();
    for (i, (status, body, error)) in [
        (0, b"".as_slice(), "error sending request"),
        (503, b"".as_slice(), "503"),
    ]
    .into_iter()
    .enumerate()
    {
        let (endpoint, collector) = serve_collector_once(status, body);
        let result = metrics
            .export(&client, &endpoint, time(THIRD) + i as u64)
            .await;
        assert!(result.unwrap_err().contains(error));
        assert_eq!(collector.join().unwrap(), original);
        assert_eq!(metrics.pending.as_ref(), Some(&original));
    }

    let (endpoint, collector) =
        serve_collector_once(200, br#"{"partialSuccess":{"rejectedDataPoints":"3"}}"#);
    metrics
        .export(&client, &endpoint, time(THIRD) + 3)
        .await
        .unwrap();
    assert_eq!(collector.join().unwrap(), original);
    assert!(metrics.pending.is_none());

    // The next cumulative snapshot contains the new observation. A warning-only
    // partial success is also final for that request, even with zero rejected.
    metrics.observe(&event, time(THIRD)).unwrap();
    let (endpoint, collector) = serve_collector_once(
        200,
        br#"{"partial_success":{"rejected_data_points":0,"error_message":"warning"}}"#,
    );
    metrics
        .export(&client, &endpoint, time(THIRD) + 10)
        .await
        .unwrap();
    let updated = instruments(&collector.join().unwrap());
    let point = &updated["gen_ai.client.inference.usage.input_tokens"]["sum"]["dataPoints"][0];
    assert_eq!(point["asInt"], "2");
    assert_eq!(point["startTimeUnixNano"], time(FIRST).to_string());
    assert_eq!(point["timeUnixNano"], (time(THIRD) + 10).to_string());
    assert!(metrics.pending.is_none());
}
