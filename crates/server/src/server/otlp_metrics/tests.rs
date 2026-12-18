use super::*;
use crate::server::otlp::{
    export_cycle,
    tests::{genai_trace, observation_identity, serve_collector, serve_collector_once},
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

fn capture_logs() -> (
    std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    tracing::subscriber::DefaultGuard,
    std::sync::MutexGuard<'static, ()>,
) {
    let capture_guard = crate::server::error::log_capture_lock();
    let output = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = std::sync::Arc::clone(&output);
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || CapturedWriter(std::sync::Arc::clone(&writer)))
        .finish();
    let subscriber_guard = tracing::subscriber::set_default(subscriber);
    tracing::callsite::rebuild_interest_cache();
    (output, subscriber_guard, capture_guard)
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
    let mut timeout = events[0].clone();
    timeout["kind"] = json!("timed_out");
    timeout.as_object_mut().unwrap().remove("tokens");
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
        let primary = points
            .iter()
            .find(|p| attr(p, "gen_ai.provider.name") == Some("primary-alias"));
        assert_eq!(
            primary.map(|p| &p["asInt"]),
            (name == "input_tokens").then_some(&json!("11"))
        );
        assert_eq!(points.len(), if name == "input_tokens" { 3 } else { 1 });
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
fn histogram_uses_exact_inclusive_seconds_bounds() {
    let mut event = genai_trace::records().remove(0);
    event.as_object_mut().unwrap().remove("tokens");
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

    fn runs(&self) -> Utf8PathBuf {
        self.0.join("runs")
    }

    fn index(&self) -> Utf8PathBuf {
        self.runs().join(engine::metrics_index::DIRECTORY)
    }

    fn marker(&self, run_id: &str) -> Utf8PathBuf {
        self.index().join(format!("{run_id}.pending"))
    }

    fn writer(&self, id: &str) -> engine::JournalWriter {
        let writer = engine::JournalWriter::create(
            &self.runs().join(id).join("meta/journal.jsonl"),
            id,
            false,
            None,
        )
        .unwrap();
        observation_identity(&self.runs().join(id).join("meta"));
        writer
    }

    fn journal(&self, run_id: &str, events: &[Value]) -> Utf8PathBuf {
        let meta = self.runs().join(run_id).join("meta");
        fs::create_dir_all(&meta).unwrap();
        fs::write(meta.join(".journal.lock"), []).unwrap();
        observation_identity(&meta);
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
    let in_flight = Arc::clone(&lease.lock);
    drop(lease);
    assert!(MetricsLease::acquire(alias).is_err());
    drop(in_flight);

    let path = store.0.join(".otlp-metrics.lock");
    let writer = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    writer.try_lock_shared().unwrap();
    assert!(
        MetricsLease::acquire(alias)
            .err()
            .unwrap()
            .contains("busy with journal writers")
    );
    writer.unlock().unwrap();
    assert!(path.is_file());
    assert!(MetricsLease::acquire(alias).is_ok());
}

#[tokio::test]
async fn indexed_usage_survives_missing_or_invalid_route_timing() {
    let mut valid = genai_trace::records().remove(2);
    valid["tokens"] = json!({"input": 19, "output": 7});
    assert!(api::RunEvent::from_flat(&valid).is_ok());
    for (field, replacement, strict_ok) in [
        ("started_at", None, false),
        ("duration_ns", Some(json!("500")), false),
        ("started_at", Some(json!("invalid-timestamp")), true),
        ("duration_ns", Some(Value::Null), true),
    ] {
        let mut event = valid.clone();
        let inference = event["inference"].as_object_mut().unwrap();
        if let Some(value) = replacement {
            inference.insert(field.into(), value);
        } else {
            inference.remove(field);
        }
        assert_eq!(api::RunEvent::from_flat(&event).is_ok(), strict_ok);

        let store = Store::new();
        let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
        let lease = MetricsLease::acquire(&store.runs()).unwrap();
        store.journal("run-a", &[event]);
        fs::write(store.marker("run-a"), "3 3\n").unwrap();
        assert_eq!(
            service
                .read_event_batch("run-a", EventCursor::default())
                .await
                .is_ok(),
            strict_ok
        );

        let mut metrics = Metrics::new(time(FIRST), 32);
        metrics.read_store(&service, &lease).await.unwrap();
        let payload = metrics.snapshot(time(THIRD)).unwrap();
        let instruments = instruments(&payload);
        assert!(!instruments.contains_key("gen_ai.client.inference.duration"));
        assert_eq!(instruments.len(), 2);
        for (name, expected) in [("input_tokens", "19"), ("output_tokens", "7")] {
            let points =
                instruments[&format!("gen_ai.client.inference.usage.{name}")]["sum"]["dataPoints"]
                    .as_array()
                    .unwrap();
            assert_eq!(points.len(), 1);
            assert_eq!(points[0]["asInt"], expected);
        }
    }
}

#[tokio::test]
async fn per_run_cursors_filter_history_and_ignore_trace_retries_and_journal_replay() {
    let store = Store::new();
    let service =
        crate::tests::single_run_service(store.0.join("generators"), store.0.join("runs"));
    let mut events = genai_trace::records();
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let historical = events.remove(0);
    let mut current = events.remove(0);
    current["tokens"] = json!({"input": 19, "output": 0});
    store.journal("run-a", &[historical, current.clone()]);
    fs::write(store.marker("run-a"), "1 2\n").unwrap();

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
        assert!(!collector.join().unwrap()[0].is_empty());
        assert!(trace_cursors.is_empty());
        metrics.read_store(&service, &lease).await.unwrap();
        assert_eq!(counts(&metrics), (1, 19));
    }

    // Shrink run-a's journal to replay seq 2 through the same cursor, and
    // give the unrelated run-b the same seq: only run-b adds an observation.
    store.journal("run-a", std::slice::from_ref(&current));
    current["ts"] = json!(THIRD);
    store.journal("run-b", &[current]);
    for run in ["run-a", "run-b"] {
        fs::write(store.marker(run), "2 2\n").unwrap();
    }
    metrics.read_store(&service, &lease).await.unwrap();
    assert_eq!(counts(&metrics), (2, 38));
    assert_eq!(metrics.journal_reads, 3);
}

#[tokio::test]
async fn retries_disconnect_but_not_partial_success() {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let event = genai_trace::records().remove(2);
    let mut metrics = Metrics::new(time(FIRST), 32);
    metrics.observe(&event, time(THIRD)).unwrap();
    let original = metrics.snapshot(time(THIRD)).unwrap();
    let (endpoint, collector) = serve_collector_once(0, b"");
    let error = metrics
        .export(&client, &endpoint, time(THIRD))
        .await
        .unwrap_err();
    assert!(error.contains("error sending request"));
    assert_eq!(collector.join().unwrap()[0], original);
    assert_eq!(metrics.pending.as_ref(), Some(&original));

    let (endpoint, collector) =
        serve_collector_once(
            200,
            br#"{"futureEnvelope":{"version":2},"partialSuccess":{"rejectedDataPoints":"3","futureReason":true}}"#,
        );
    metrics
        .export(&client, &endpoint, time(THIRD) + 3)
        .await
        .unwrap();
    assert_eq!(collector.join().unwrap()[0], original);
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
    let updated = instruments(&collector.join().unwrap()[0]);
    let point = &updated["gen_ai.client.inference.usage.input_tokens"]["sum"]["dataPoints"][0];
    assert_eq!(point["asInt"], "2");
    assert_eq!(point["startTimeUnixNano"], time(FIRST).to_string());
    assert_eq!(point["timeUnixNano"], (time(THIRD) + 10).to_string());
    assert!(metrics.pending.is_none());
}

#[tokio::test]
async fn permanent_http_rejection_drops_only_the_pending_metrics_snapshot() {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let mut event = genai_trace::records().remove(2);
    let mut metrics = Metrics::new(time(FIRST), 32);
    metrics.observe(&event, time(THIRD)).unwrap();
    let original = metrics.snapshot(time(THIRD)).unwrap();
    let old_snapshot = original.clone();
    let (endpoint, collector) = serve_collector::<3>(move |index, request| match index {
        0 => (503, b""),
        _ if request == old_snapshot.as_ref() => (400, b"invalid snapshot"),
        _ => (200, b"{}"),
    });

    let error = metrics
        .export(&client, &endpoint, time(THIRD))
        .await
        .unwrap_err();
    assert!(error.contains("503"));
    assert_eq!(metrics.pending.as_ref(), Some(&original));

    // Accumulate while the old bytes are pending. The collector will keep
    // rejecting those bytes even after newer observations are available.
    let later = "2026-01-01T00:00:04Z";
    event["ts"] = json!(later);
    event["tokens"]["input"] = json!(4);
    metrics.observe(&event, time(later)).unwrap();
    metrics
        .export(&client, &endpoint, time(later))
        .await
        .unwrap();
    assert!(metrics.pending.is_none());
    metrics
        .export(&client, &endpoint, time(later))
        .await
        .unwrap();
    assert!(metrics.pending.is_none());

    let [first, rejected, accepted] = collector.join().unwrap();
    assert_eq!(first, original);
    assert_eq!(rejected, original);
    let instruments = instruments(&accepted);
    let histogram = &instruments["gen_ai.client.inference.duration"]["histogram"]["dataPoints"][0];
    let usage = &instruments["gen_ai.client.inference.usage.input_tokens"]["sum"]["dataPoints"][0];
    assert_eq!(histogram["count"], "2");
    assert_eq!(usage["asInt"], "5");
    assert_eq!(usage["startTimeUnixNano"], time(FIRST).to_string());
    assert_eq!(usage["timeUnixNano"], time(later).to_string());
}

fn route(index: usize) -> Value {
    let mut event = genai_trace::records().remove(index);
    event.as_object_mut().unwrap().remove("run_id");
    event
}

#[tokio::test]
async fn journal_reads_scale_with_pending_runs_not_retained_runs() {
    let store = Store::new();
    let service = LocalService::with_generator_roots_policy_and_store_mode(
        vec![store.0.join("generators")],
        store.runs(),
        None,
        1,
        policy::DEFAULT_MAX_TRACKED_RUNS,
        service::RunStoreMode::Exclusive,
        service::ServiceDeploymentPolicy {
            max_directory_scan_entries: 8,
            ..Default::default()
        },
    )
    .unwrap();
    let retained = genai_trace::records().remove(2);
    for i in 0..128 {
        store.journal(&format!("history-{i}"), std::slice::from_ref(&retained));
    }
    assert!(service.observable_run_ids().await.is_err());

    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let writer = store.writer("changed");
    writer.event("llm_call", route(2)).unwrap();
    let mut metrics = Metrics::new(lease.start, 32);
    // The initial discovery pass holds publication, not index ingestion.
    for _ in 0..4 {
        assert!(metrics.read_store(&service, &lease).await.is_err());
        assert!(metrics.pending_runs.recovery_incomplete());
    }
    metrics.read_store(&service, &lease).await.unwrap();
    assert_eq!(counts(&metrics), (1, 1));
    assert_eq!(metrics.journal_reads, 1);
    assert_eq!(metrics.cursors.len(), 1);
    assert!(!store.marker("changed").exists());
    for _ in 0..4 {
        metrics.read_store(&service, &lease).await.unwrap();
    }
    assert_eq!(
        metrics.journal_reads, 1,
        "idle intervals do not open journals"
    );
    drop(writer);
    fs::remove_dir_all(store.runs().join("changed")).unwrap();
    metrics.read_store(&service, &lease).await.unwrap();
    assert!(metrics.cursors.is_empty());
    assert_eq!(metrics.journal_reads, 1);
}

#[tokio::test]
async fn writers_index_only_relevant_appends_and_terminal_eviction_does_not_recount() {
    let store = Store::new();
    let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
    let id = "run.with-dots";
    let writer = store.writer(id);
    writer.event("llm_call", route(2)).unwrap();
    assert!(!store.index().exists(), "disabled exporter leaves no index");
    let peer = store.writer(id);
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let mut metrics = Metrics::new(0, 32);
    writer.event("audit_degraded", json!({})).unwrap();
    assert!(!store.marker(id).exists());
    peer.event("llm_route_failed", route(0)).unwrap(); // Audit stream, stale writer state.
    assert_eq!(fs::read_to_string(store.marker(id)).unwrap(), "3 3\n");
    writer.event("llm_call", route(2)).unwrap(); // Durable stream.
    assert_eq!(fs::read_to_string(store.marker(id)).unwrap(), "3 4\n");
    metrics.read_store(&service, &lease).await.unwrap();
    assert_eq!(counts(&metrics), (2, 12));
    assert!(!store.marker(id).exists());
    assert!(metrics.cursors.contains_key(id));

    let journal = store.runs().join(id).join("meta/journal.jsonl");
    engine::JournalWriter::append_single_event(
        &journal,
        id,
        "run_interrupted",
        json!({"reason":{"code":"interrupted","message":"test interruption"}}),
        engine::JournalLimits::default(),
        None,
    )
    .unwrap();
    assert_eq!(fs::read_to_string(store.marker(id)).unwrap(), "5 5\n");
    metrics.read_store(&service, &lease).await.unwrap();
    assert!(metrics.cursors.is_empty());
    assert!(!store.marker(id).exists());

    // Continuing after a terminal record must not replay the observed prefix.
    writer.event("llm_call", route(2)).unwrap();
    writer
        .event(
            "run_interrupted",
            json!({"reason":{"code":"interrupted","message":"test interruption"}}),
        )
        .unwrap();
    assert_eq!(fs::read_to_string(store.marker(id)).unwrap(), "6 7\n");
    metrics.read_store(&service, &lease).await.unwrap();
    assert_eq!(counts(&metrics), (3, 13));
    assert!(metrics.cursors.is_empty());
}

#[tokio::test]
async fn failed_first_marker_holds_publish_and_recovers_through_terminal() {
    let store = Store::new();
    let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let mut metrics = Metrics::new(0, 32);
    let writer = store.writer("run");
    let staged = store.index().join("run.staged");
    fs::create_dir(&staged).unwrap();
    writer.event("llm_call", route(2)).unwrap();
    assert!(!store.marker("run").exists());
    // read_store's error gates the POST while clear_staged fails.
    assert!(metrics.read_store(&service, &lease).await.is_err());
    assert!(metrics.unresolved.contains("run"));
    fs::remove_dir(&staged).unwrap();
    writer.event("llm_route_failed", route(0)).unwrap();
    metrics.read_store(&service, &lease).await.unwrap();
    assert_eq!(counts(&metrics), (2, 12));
    assert!(metrics.cursors.contains_key("run"));

    fs::create_dir(&staged).unwrap();
    writer
        .event(
            "run_interrupted",
            json!({"reason":{"code":"interrupted","message":"test interruption"}}),
        )
        .unwrap();
    fs::remove_dir(staged).unwrap();
    // No later writer: discovery of the terminal alone evicts the cursor.
    metrics.read_store(&service, &lease).await.unwrap();
    assert!(metrics.cursors.is_empty());
    assert_eq!(counts(&metrics), (2, 12));
    assert_eq!(fs::read_dir(store.index()).unwrap().count(), 0);
}

fn unrelated_page() -> Vec<Value> {
    let mut seed = genai_trace::records().remove(2);
    seed["t"] = json!("audit_degraded");
    (1..=service::EVENT_BATCH_COUNT)
        .map(|seq| {
            seed["seq"] = json!(seq);
            seed.clone()
        })
        .collect()
}

#[tokio::test]
async fn double_marker_failure_recovers_terminal_without_another_append() {
    let store = Store::new();
    let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let mut metrics = Metrics::new(lease.start, 32);
    store.journal("run", &unrelated_page());
    let writer = store.writer("run");
    // Neither slot can be written, even as root. Remove both obstructions
    // before discovery so no entry in the index can hint at the run ID.
    let slots = [
        store.index().join("run.staged"),
        store.index().join("run.failed"),
    ];
    for slot in &slots {
        fs::create_dir(slot).unwrap();
    }
    writer.event("llm_call", route(2)).unwrap();
    writer
        .event(
            "run_interrupted",
            json!({"reason":{"code":"interrupted","message":"test interruption"}}),
        )
        .unwrap();
    for slot in slots {
        fs::remove_dir(slot).unwrap();
    }
    assert_eq!(fs::read_dir(store.index()).unwrap().count(), 0);
    // Publication must wait for the second page containing the route and terminal.
    assert!(metrics.read_store(&service, &lease).await.is_err());
    assert!(metrics.unresolved.contains("run"));
    assert!(store.marker("run").exists());
    for _ in 0..2 {
        metrics.read_store(&service, &lease).await.unwrap();
        assert_eq!(counts(&metrics), (1, 1));
        assert!(metrics.cursors.is_empty());
        assert!(!store.marker("run").exists());
    }
}

#[tokio::test]
async fn legacy_fallback_without_signal_is_ingested_once() {
    let store = Store::new();
    let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let mut metrics = Metrics::new(lease.start, 32);
    let writer = store.writer("run");
    writer.event("llm_call", route(2)).unwrap();
    fs::remove_file(store.marker("run")).unwrap();
    let fallback = store
        .runs()
        .join("run/meta")
        .join(engine::metrics_index::FALLBACK);
    fs::write(&fallback, format!("1 {}\n", u64::MAX)).unwrap();
    let signal = store.runs().join(engine::metrics_index::RECOVERY);
    assert!(!signal.exists());
    for _ in 0..4 {
        metrics.read_store(&service, &lease).await.unwrap();
        assert_eq!(counts(&metrics), (1, 1));
        assert_eq!(metrics.journal_reads, 1);
    }
    assert!(!fallback.exists());
    assert_eq!(fs::metadata(signal).unwrap().len(), 0);
}

#[tokio::test]
async fn transient_recovery_signal_failure_discovers_saved_fallback() {
    let store = Store::new();
    fs::create_dir_all(store.runs()).unwrap();
    let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let mut metrics = Metrics::new(0, 32);
    let writer = store.writer("run");
    let staged = store.index().join("run.staged");
    let failed = store.index().join("run.failed");
    fs::create_dir(&staged).unwrap();
    fs::create_dir(&failed).unwrap();
    let signal = store.runs().join(engine::metrics_index::RECOVERY);
    fs::write(&signal, []).unwrap();

    // The index and primary signal fail independently, but the journal append
    // and run-local fallback remain successful and do not depend on the reader.
    engine::metrics_index::test_probe::fail_next_recovery_raise();
    writer.event("llm_call", route(2)).unwrap();
    let fallback = store
        .runs()
        .join("run/meta")
        .join(engine::metrics_index::FALLBACK);
    let retry = store.runs().join(engine::metrics_index::RECOVERY_RETRY);
    assert!(fallback.is_file());
    assert_eq!(fs::metadata(&signal).unwrap().len(), 0);
    assert_eq!(fs::metadata(&retry).unwrap().len(), 16);

    // Repair the transient index fault before the next scheduled read; no
    // further event arrives to re-raise the primary signal.
    fs::remove_dir(staged).unwrap();
    fs::remove_dir(failed).unwrap();
    metrics.read_store(&service, &lease).await.unwrap();
    assert_eq!(counts(&metrics), (1, 1));
    assert_eq!(metrics.journal_reads, 1);
    assert!(!fallback.exists());

    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let (endpoint, collector) = serve_collector_once(200, b"{}");
    metrics
        .export(&client, &endpoint, time(THIRD))
        .await
        .unwrap();
    let instruments = instruments(&collector.join().unwrap()[0]);
    let usage = &instruments["gen_ai.client.inference.usage.input_tokens"]["sum"]["dataPoints"][0];
    assert_eq!(usage["asInt"], "1");

    // Once recovery drains, both tokens clear and later idle reads do not
    // revisit the retained journal.
    for _ in 0..2 {
        metrics.read_store(&service, &lease).await.unwrap();
    }
    assert_eq!(metrics.journal_reads, 1);
    assert_eq!(fs::metadata(&signal).unwrap().len(), 0);
    assert_eq!(fs::metadata(&retry).unwrap().len(), 0);
}

#[tokio::test]
async fn torn_failure_drains_without_a_later_writer_or_terminal_recount() {
    let store = Store::new();
    let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let mut metrics = Metrics::new(0, 32);
    let writer = store.writer("run");
    let staged = store.index().join("run.staged");
    let failed = store.index().join("run.failed");
    for (torn, expected) in [("", (1, 1)), ("3 18446", (2, 2))] {
        fs::create_dir(&staged).unwrap();
        writer.event("llm_call", route(2)).unwrap();
        fs::write(&failed, torn).unwrap();
        writer
            .event(
                "run_interrupted",
                json!({"reason":{"code":"interrupted","message":"test interruption"}}),
            )
            .unwrap();
        assert!(!store.marker("run").exists());
        assert!(metrics.read_store(&service, &lease).await.is_err());
        fs::remove_dir(&staged).unwrap();
        for _ in 0..2 {
            metrics.read_store(&service, &lease).await.unwrap();
            assert_eq!(counts(&metrics), expected);
            assert!(metrics.cursors.is_empty());
        }
        assert_eq!(fs::read_dir(store.index()).unwrap().count(), 0);
    }

    // Only the terminal is missing from the active cursor. The reader must
    // evict it without observing the already exported route a second time.
    writer.event("llm_call", route(2)).unwrap();
    metrics.read_store(&service, &lease).await.unwrap();
    assert!(metrics.cursors.contains_key("run"));
    writer
        .event(
            "run_interrupted",
            json!({"reason":{"code":"interrupted","message":"test interruption"}}),
        )
        .unwrap();
    fs::remove_file(store.marker("run")).unwrap();
    fs::write(store.runs().join(engine::metrics_index::RECOVERY), [1]).unwrap();
    fs::write(
        store
            .runs()
            .join("run/meta")
            .join(engine::metrics_index::FALLBACK),
        "9 18446",
    )
    .unwrap();
    metrics.read_store(&service, &lease).await.unwrap();
    assert!(metrics.cursors.is_empty());
    assert_eq!(counts(&metrics), (3, 3));
}

#[tokio::test]
async fn failed_marker_survives_ack_of_older_pending_range() {
    let store = Store::new();
    let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let mut metrics = Metrics::new(0, 32);
    let writer = store.writer("run");
    writer.event("llm_call", route(2)).unwrap();
    let staged = store.index().join("run.staged");
    fs::create_dir(&staged).unwrap();
    writer.event("llm_route_failed", route(0)).unwrap();
    // Simulate an old reader acknowledging only its previously observed seq.
    let marker = engine::metrics_index::Marker::new(&store.runs(), "run").unwrap();
    assert_eq!(marker.read().unwrap(), Some(1..=1));
    marker.acknowledge().unwrap();
    fs::remove_dir(staged).unwrap();
    writer.event("llm_call", route(2)).unwrap();
    for _ in 0..2 {
        metrics.read_store(&service, &lease).await.unwrap();
        assert_eq!(counts(&metrics), (2, 12));
    }
    assert_eq!(fs::read_dir(store.index()).unwrap().count(), 0);
}

#[tokio::test]
async fn bounded_index_and_event_batches_resume_without_early_ack() {
    let store = Store::new();
    let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    for i in 0..33 {
        fs::write(store.marker(&format!("marker-{i}")), "1 1\n").unwrap();
    }
    let mut traversal = MetricsPendingRuns::default();
    for size in [32, 1, 32] {
        let (batch, _) = service
            .pending_metrics_runs(&mut traversal, vec![])
            .await
            .unwrap();
        assert_eq!(batch.len(), size);
    }
    // Drain the deleted/aborted runs' orphan markers in bounded pages.
    let mut metrics = Metrics::new(0, 32);
    for _ in 0..2 {
        metrics.read_store(&service, &lease).await.unwrap();
    }
    assert_eq!(fs::read_dir(store.index()).unwrap().count(), 0);

    let id = "long-run";
    let mut events = unrelated_page();
    let seq = events.len() + 1;
    let mut indexed = genai_trace::records().remove(2);
    indexed["seq"] = json!(seq);
    events.push(indexed);
    store.journal(id, &events);
    fs::write(store.marker(id), format!("{seq} {seq}\n")).unwrap();
    metrics.read_store(&service, &lease).await.unwrap();
    assert_eq!(counts(&metrics), (0, 0));
    assert!(store.marker(id).exists());
    store.writer(id).event("llm_call", route(2)).unwrap();
    assert_eq!(
        fs::read_to_string(store.marker(id)).unwrap(),
        format!("{seq} {}\n", seq + 1)
    );
    metrics.read_store(&service, &lease).await.unwrap();
    assert_eq!(counts(&metrics), (2, 2));
    assert!(!store.marker(id).exists());

    // Even if staging was repaired before discovery, hold the POST until
    // the full recovery range has been read, not just the first page.
    for (id, slot, total) in [
        ("recover", format!("{seq} {}\n", u64::MAX), 3),
        ("partial", "25".into(), 4),
    ] {
        store.journal(id, &events);
        let failed = store.index().join(format!("{id}.failed"));
        fs::write(&failed, slot).unwrap();
        assert!(metrics.read_store(&service, &lease).await.is_err());
        assert!(metrics.unresolved.contains(id));
        assert!(!failed.exists());
        assert!(store.marker(id).exists());
        metrics.read_store(&service, &lease).await.unwrap();
        assert_eq!(counts(&metrics), (total, total as i64));
    }
}

#[tokio::test]
// Holding the log-capture lock across awaits is the serialization
// mechanism itself; see error::log_capture_lock.
#[allow(clippy::await_holding_lock)]
async fn metrics_run_read_logs_do_not_expose_store_paths() {
    if crate::tests::isolate_environment_test(
        "server::otlp_metrics::tests::metrics_run_read_logs_do_not_expose_store_paths",
    ) {
        return;
    }
    let store = Store::new();
    let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let mut metrics = Metrics::new(0, 32);
    let run_id = "run-1";
    store.journal(run_id, &[]);
    fs::write(store.marker(run_id), "1 1\n").unwrap();
    let audit = store.runs().join(run_id).join("meta/audit.jsonl");
    fs::create_dir(&audit).unwrap();

    let Err(raw_error) = service
        .read_pending_metrics_events(
            run_id,
            EventCursor::default(),
            std::sync::Arc::clone(&lease.lock),
        )
        .await
    else {
        panic!("a non-plain audit journal must fail the metrics read");
    };
    let raw_error = raw_error.to_string().replace('\\', "/");
    let audit_path = audit.as_str().replace('\\', "/");
    assert!(raw_error.contains(audit_path.as_str()));

    // The first probe created this run's stable admission shard.
    let shard = fs::read_dir(store.runs().join(".admission-shards"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let lock = fs::File::open(shard.path()).unwrap();
    lock.lock().unwrap();
    let (output, _subscriber, _capture_guard) = capture_logs();
    assert!(metrics.read_store(&service, &lease).await.is_err());
    lock.unlock().unwrap();
    assert!(metrics.read_store(&service, &lease).await.is_err());
    assert!(store.marker(run_id).exists());

    let output = String::from_utf8(output.lock().unwrap().clone()).unwrap();
    let failures: Vec<_> = output
        .lines()
        .filter(|line| line.contains("otlp_metrics_run_read_error"))
        .collect();
    assert_eq!(failures.len(), 2, "{output}");
    assert!(
        failures
            .iter()
            .all(|line| line.contains(run_id) && line.contains("read_metrics_events"))
    );
    assert!(failures[0].contains("lock_admission") && failures[0].contains("cause=\"busy\""));
    assert!(failures[0].contains(shard.file_name().to_str().unwrap()));
    assert!(
        failures[1].contains("invalid_audit") && failures[1].contains("run-1/meta/audit.jsonl")
    );
    for private in [store.0.as_str(), "is not a plain file", "admission is busy"] {
        assert!(!output.contains(private), "{output}");
    }
}

#[tokio::test]
// Holding the log-capture lock across awaits is the serialization
// mechanism itself; see error::log_capture_lock.
#[allow(clippy::await_holding_lock)]
async fn broken_index_and_journal_fail_closed_and_retry() {
    if crate::tests::isolate_environment_test(
        "server::otlp_metrics::tests::broken_index_and_journal_fail_closed_and_retry",
    ) {
        return;
    }
    let store = Store::new();
    let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let mut metrics = Metrics::new(0, 32);
    let id = "broken";
    let journal = store.journal(id, &[]);
    let (output, _subscriber, _capture_guard) = capture_logs();
    for name in ["unexpected", "token=hidden-value"] {
        let bad_name = store.index().join(name);
        fs::write(&bad_name, "private contents").unwrap();
        assert!(metrics.read_store(&service, &lease).await.is_err());
        fs::remove_file(bad_name).unwrap();
    }
    let marker = store.marker(id);
    fs::write(&marker, "not a sequence").unwrap();
    assert!(metrics.read_store(&service, &lease).await.is_err());
    assert!(marker.exists());
    fs::write(&marker, "1 1\n").unwrap();
    let audit = journal.with_file_name("audit.jsonl");
    for path in [&journal, &audit] {
        fs::write(path, "malformed event\n").unwrap();
        assert!(metrics.read_store(&service, &lease).await.is_err());
        assert!(marker.exists());
        fs::write(path, "").unwrap();
    }
    assert_eq!(counts(&metrics), (0, 0));

    let mut event = genai_trace::records().remove(2);
    event["seq"] = json!(1);
    store.journal(id, &[event]);
    // Marker 2 was published, but its journal record was torn before commit.
    fs::write(&marker, "1 2\n").unwrap();
    use std::io::Write as _;
    write!(
        fs::OpenOptions::new().append(true).open(journal).unwrap(),
        "{{\"seq\":2"
    )
    .unwrap();
    fs::write(store.index().join(format!("{id}.staged")), "torn marker").unwrap();
    metrics.read_store(&service, &lease).await.unwrap();
    assert_eq!(counts(&metrics), (1, 1));
    assert_eq!(fs::read_dir(store.index()).unwrap().count(), 0);
    fs::remove_dir(store.index()).unwrap();
    assert!(metrics.read_store(&service, &lease).await.is_err());
    let missing = fs::symlink_metadata(store.index()).unwrap_err();
    let writer = store.writer("degraded");
    writer.event("llm_call", route(2)).unwrap();
    let event = fs::read(store.runs().join("degraded/meta/journal.jsonl")).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&event).unwrap()["t"],
        "llm_call"
    );
    fs::write(store.index(), "not a directory").unwrap();
    assert!(metrics.read_store(&service, &lease).await.is_err());
    assert_eq!(counts(&metrics), (1, 1));

    let logs = String::from_utf8(output.lock().unwrap().clone()).unwrap();
    let mut acquisition = logs
        .lines()
        .filter(|line| line.contains("otlp_metrics_acquire_failed"));
    let warning = acquisition.next().unwrap();
    assert!(
        warning.contains("check_metrics_directory")
            && warning.contains(engine::metrics_index::DIRECTORY)
            && warning.contains("failure_kind=NotFound")
            && warning.contains(&format!("os_code={:?}", missing.raw_os_error())),
        "{warning}"
    );
    assert!(acquisition.next().is_none());
    let mut run_failures = logs.lines().filter(|line| {
        line.contains("otlp_metrics_run_read_error") && line.contains("parse_event")
    });
    for file in ["journal.jsonl", "audit.jsonl"] {
        let line = run_failures.next().unwrap();
        assert!(
            line.contains(&format!("object={id}/meta/{file}")) && line.contains("cause=\"json\""),
            "{line}"
        );
    }
    assert!(run_failures.next().is_none());
    let failures: Vec<_> = logs
        .lines()
        .filter(|line| line.contains("otlp_metrics_index_read_error"))
        .collect();
    assert_eq!(failures.len(), 4);
    assert!(
        failures
            .iter()
            .all(|line| line.contains("read_metrics_index")
                && line.contains(engine::metrics_index::DIRECTORY))
    );
    assert!(failures[0].contains("/unexpected") && failures[0].contains("invalid_entry_name"));
    assert!(
        failures[2].contains("NotFound")
            && failures[2].contains(&format!("os_code={:?}", missing.raw_os_error()))
    );
    assert!(failures[3].contains("not_plain_directory"));
    for private in [
        store.0.as_str(),
        "private contents",
        "hidden-value",
        "not a sequence",
        "malformed event",
        "export_metrics",
    ] {
        assert!(!logs.contains(private));
    }
}

#[tokio::test]
async fn a_bad_run_does_not_starve_other_changed_runs_and_deletion_unblocks() {
    let store = Store::new();
    let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let mut metrics = Metrics::new(0, 32);

    // A torn journal keeps a valid marker pending: the read fails while the
    // unrelated run still ingests, but no export is authorized.
    let mut event = route(2);
    event["seq"] = json!(1);
    store.journal("a-broken", std::slice::from_ref(&event));
    fs::write(
        store.runs().join("a-broken/meta/journal.jsonl"),
        "malformed event\n",
    )
    .unwrap();
    fs::write(store.marker("a-broken"), "1 1\n").unwrap();
    // No index entry: deletion must also release a discovered fallback
    // whose missing journal lock prevents consolidation.
    let orphan = store.runs().join("no-lock/meta");
    fs::create_dir_all(&orphan).unwrap();
    fs::write(store.runs().join(engine::metrics_index::RECOVERY), [1]).unwrap();
    fs::write(orphan.join(engine::metrics_index::FALLBACK), "").unwrap();
    store.journal("z-good", std::slice::from_ref(&event));
    fs::write(store.marker("z-good"), "1 1\n").unwrap();

    assert!(metrics.read_store(&service, &lease).await.is_err());
    assert_eq!(counts(&metrics), (1, 1));
    assert!(metrics.unresolved.contains("a-broken"));
    assert!(metrics.unresolved.contains("no-lock"));
    assert!(store.marker("a-broken").exists());
    assert!(!store.marker("z-good").exists());

    // Only the run's deletion resolves an observation that can never
    // succeed; the orphan marker then drains without observations.
    fs::remove_dir_all(store.runs().join("a-broken")).unwrap();
    fs::remove_dir_all(store.runs().join("no-lock")).unwrap();
    metrics.read_store(&service, &lease).await.unwrap();
    assert!(metrics.unresolved.is_empty());
    assert_eq!(counts(&metrics), (1, 1));
    assert!(!store.marker("a-broken").exists());
}

#[tokio::test]
async fn unresolved_run_failures_hold_export_across_pages_until_recovery() {
    let store = Store::new();
    let service = crate::tests::single_run_service(store.0.join("generators"), store.runs());
    let lease = MetricsLease::acquire(&store.runs()).unwrap();
    let mut metrics = Metrics::new(0, 32);

    // Run A is unreadable (torn journal under a valid marker); run B is
    // clean. Both fit in one index page, so the first tick observes the
    // failure and ingests B without authorizing an export.
    let mut event = route(2);
    event["seq"] = json!(1);
    store.journal("run-a", std::slice::from_ref(&event));
    fs::write(
        store.runs().join("run-a/meta/journal.jsonl"),
        "malformed event\n",
    )
    .unwrap();
    fs::write(store.marker("run-a"), "1 1\n").unwrap();
    store.journal("run-b", std::slice::from_ref(&event));
    fs::write(store.marker("run-b"), "1 1\n").unwrap();

    assert!(metrics.read_store(&service, &lease).await.is_err());
    assert_eq!(counts(&metrics), (1, 1), "clean runs ingest while held");
    assert!(metrics.unresolved.contains("run-a"));
    assert!(store.marker("run-a").exists());
    assert!(!store.marker("run-b").exists());

    // Succeeding pages ingest while the established failure is unresolved:
    // the next tick still holds the publish even for runs it reads cleanly.
    for i in 0..33 {
        store.journal(&format!("fill-{i:02}"), std::slice::from_ref(&event));
        fs::write(store.marker(&format!("fill-{i:02}")), "1 1\n").unwrap();
    }
    assert!(metrics.read_store(&service, &lease).await.is_err());
    assert!(
        metrics.unresolved.contains("run-a"),
        "a clean page never clears an established failure"
    );
    assert!(
        counts(&metrics).0 > 1,
        "later pages still ingest while the publish is held"
    );

    // Repairing the journal lets the re-presented run ingest exactly once;
    // every other run was already acknowledged, so nothing recounts.
    store.journal("run-a", std::slice::from_ref(&event));
    let mut recovered = false;
    for _ in 0..4 {
        if metrics.read_store(&service, &lease).await.is_ok() {
            recovered = true;
            break;
        }
    }
    assert!(recovered, "export resumes once the failure is resolved");
    assert!(metrics.unresolved.is_empty());
    assert_eq!(counts(&metrics), (35, 35));
    assert_eq!(fs::read_dir(store.index()).unwrap().count(), 0);
}
