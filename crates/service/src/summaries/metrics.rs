use super::super::types::ServiceError;
use api::{RunEvent, RunEventData};
use camino::{Utf8Path, Utf8PathBuf};
#[cfg(test)]
use engine::JournalLimits;
use futures_util::StreamExt as _;
use futures_util::stream::BoxStream;
use model::RunMetrics;
use tokio_stream::wrappers::ReceiverStream;

#[cfg(test)]
use super::summary::run_meta_dir;
use policy::JOURNAL_POLL_CHANNEL_CAPACITY;

/// Cost metrics for one run: exact terminal totals when present, otherwise a
/// live synthesis from the folded budget. A terminal event without metrics
/// stays unavailable rather than being reported as zero or live totals.
pub fn read_run_metrics(run_dir: &Utf8Path) -> Result<Option<RunMetrics>, ServiceError> {
    let (events, state, _) = super::runs::read_summary_state(run_dir)?;
    read_run_metrics_from_view(&events, &state)
}

/// A failed route makes displayed cost inexact when its usage or price is
/// incomplete, or when the gateway marked an estimate.
pub(crate) fn failed_route_cost_is_inexact(data: &api::LlmRouteFailedEventData) -> bool {
    data.cost_estimated
        || (data.inference.is_some() && data.tokens.is_none())
        || data.tokens.as_ref().is_some_and(|tokens| {
            tokens.input.saturating_add(tokens.output) > 0 && data.cost_microusd.is_none()
        })
}

/// Metrics from one journal read: typed events plus their fold. Callers
/// that already hold both never re-read the journal per metric.
pub fn read_run_metrics_from_view(
    events: &[RunEvent],
    state: &engine::RunState,
) -> Result<Option<RunMetrics>, ServiceError> {
    if state.terminal.is_some() {
        return Ok(terminal_metrics(events));
    }
    if state.last_seq == 0 {
        return Ok(None);
    }
    Ok(Some(live_metrics(state)))
}

/// Metrics on the latest terminal event. Missing metrics on that event are
/// meaningful and must not fall back to an earlier terminal record.
pub fn terminal_metrics(events: &[RunEvent]) -> Option<RunMetrics> {
    let event = events
        .iter()
        .rev()
        .find(|event| api::is_terminal_event_kind(&event.kind))?;
    match &event.data {
        RunEventData::RunFinished(data) => data.metrics.clone(),
        RunEventData::RunError(data) => data.metrics.clone(),
        RunEventData::RunCanceled(data) | RunEventData::RunInterrupted(data) => {
            data.metrics.clone()
        }
        _ => None,
    }
}

/// Best-effort totals for a run that has not terminated yet. The duration
/// is quantized to whole seconds: snapshot bodies feed exact-digest ETags,
/// so a millisecond-synthesized duration would change every body and a
/// conditional request could never return 304. Second precision still
/// reflects live progress while letting the validator hold within a second
/// (E16).
fn live_metrics(state: &engine::RunState) -> RunMetrics {
    let budget = &state.budget;
    // A corrupt start instant (never written by this service) must never
    // silently read as zero duration: the failure is logged and the
    // display-only snapshot reports zero, while settlement never consults
    // this field. Second quantization keeps exact-digest ETags stable.
    let duration_ms = match budget.started_at.as_deref() {
        None => 0,
        Some(started) => match chrono::DateTime::parse_from_rfc3339(started) {
            Ok(started) => {
                let raw = chrono::Utc::now()
                    .signed_duration_since(started)
                    .num_milliseconds()
                    .max(0) as u64;
                raw - (raw % 1000)
            }
            Err(error) => {
                tracing::warn!(
                    diagnostic_code = "live_duration_start_invalid",
                    operation = "parse_live_duration_start",
                    run_id = state.run_id.as_deref().map(policy::sanitize_diagnostic_value).as_deref(),
                    object = "budget.started_at",
                    cause = ?error.kind(),
                    "run start instant is unparseable; reporting zero live duration"
                );
                0
            }
        },
    };
    RunMetrics {
        steps_total: budget.steps_executed as u64,
        steps_succeeded: budget.steps_succeeded,
        steps_failed: budget.steps_failed,
        steps_skipped: budget.steps_skipped,
        steps_executed: budget.steps_executed as u64,
        budget_charged: budget.budget_charged as u64,
        repair_attempts: budget.repair_attempts,
        regenerate_attempts: budget.regenerate_attempts,
        llm_calls: budget.llm_calls,
        tokens_input: budget.tokens_input,
        tokens_output: budget.tokens_output,
        tokens_cached_input: budget.tokens_cached_input,
        tokens_cache_creation_input: budget.tokens_cache_creation_input,
        tokens_total: budget.tokens_input.saturating_add(budget.tokens_output),
        cost_microusd: budget.cost_microusd,
        duration_ms,
    }
}

/// Failure-close marker for the shared journal poller. Every poll failure
/// ends the stream with this event first, so consumers distinguish a
/// failure-close from a terminal-close (terminal kinds) and from a
/// shutdown-close (no marker). The kind is intentionally not terminal and
/// never fakes a normal outcome: `RunEventData::parse` carries it as
/// `Unknown`, which the SSE layer forwards like the `lagged` control
/// signal (E05).
///
/// Store-lock participation (E12): this poller deliberately does NOT join
/// the runs-directory store lock. The store lock serializes store *writers*
/// (exclusive boot vs shared peer boots, held for the process lifetime at
/// construction); this poller is a read-only journal observer that must
/// keep serving while any owner writes. Mutual exclusion is already
/// guaranteed at construction (the process holds its store-mode lock for
/// life), and per-run authority stays with the execution lease plus the
/// journal lock. Taking the store lock per poll tick would serialize every
/// subscriber against boot and GC for no safety gain.
pub(crate) fn stream_error_event(run_id: &str, seq: u64, detail: String) -> RunEvent {
    RunEvent {
        seq,
        ts: chrono::Utc::now().to_rfc3339(),
        run_id: run_id.to_string(),
        trace_id: api::trace_id_for_run(run_id),
        span_id: api::span_id_for_seq(seq),
        parent_span_id: None,
        path: None,
        kind: "stream_error".to_string(),
        data: api::RunEventData::Unknown(serde_json::json!({"error": detail})),
    }
}

pub(crate) fn poll_journal_events(
    run_dir: Utf8PathBuf,
    run_id: String,
    mut delivered_seq: u64,
    limits: engine::RunReadBounds,
    poll_interval_millis: u64,
    shutdown: tokio_util::sync::CancellationToken,
) -> BoxStream<'static, RunEvent> {
    let (sender, receiver) = tokio::sync::mpsc::channel(JOURNAL_POLL_CHANNEL_CAPACITY);
    tokio::spawn(async move {
        let mut cursor = crate::EventCursor::default();
        let mut terminal = false;
        loop {
            if shutdown.is_cancelled() {
                return;
            }
            let directory = run_dir.clone();
            let current = cursor.clone();
            static PERMITS: std::sync::OnceLock<std::sync::Arc<tokio::sync::Semaphore>> =
                std::sync::OnceLock::new();
            let permits = PERMITS
                .get_or_init(|| std::sync::Arc::new(tokio::sync::Semaphore::new(8)))
                .clone();
            let permit = tokio::select! {_=shutdown.cancelled()=>return, permit=permits.acquire_owned()=>permit.expect("poll permits are never closed")};
            let result = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                current.read_with_limits(&directory, limits)
            })
            .await;
            let batch = match result {
                Ok(Ok(batch)) => batch,
                result => {
                    let detail = match result {
                        Ok(Err(e)) => e.to_string(),
                        Err(e) => e.to_string(),
                        _ => unreachable!(),
                    };
                    let event = stream_error_event(&run_id, delivered_seq, detail);
                    tokio::select! { _ = shutdown.cancelled() => {}, _ = sender.send(event) => {} }
                    return;
                }
            };
            cursor = batch.cursor;
            for value in batch.events {
                let event = match RunEvent::from_flat(&value) {
                    Ok(event) => event,
                    Err(detail) => {
                        let _ = sender
                            .send(stream_error_event(&run_id, delivered_seq, detail))
                            .await;
                        return;
                    }
                };
                if api::is_terminal_event_kind(&event.kind) {
                    terminal = true;
                } else if matches!(
                    event.kind.as_str(),
                    "run_queued" | "run_started" | "run_resumed"
                ) {
                    terminal = false;
                }
                if event.seq > delivered_seq {
                    delivered_seq = event.seq;
                    tokio::select! {
                        _ = shutdown.cancelled() => return,
                        result = sender.send(event) => { if result.is_err() { return; } }
                    }
                }
            }
            if terminal && batch.exhausted {
                return;
            }
            if batch.exhausted {
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = tokio::time::sleep(std::time::Duration::from_millis(poll_interval_millis)) => {}
                }
            }
        }
    });
    ReceiverStream::new(receiver).boxed()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_shutdown_ends_journal_poll_before_the_first_tick() {
        // E05: a poll task started during shutdown must exit on the token
        // instead of waiting for events that will never arrive.
        let dir = Utf8PathBuf::from_path_buf(
            std::env::temp_dir().join(format!("poll-cancel-{}", uuid::Uuid::now_v7())),
        )
        .expect("temporary path must be UTF-8");
        std::fs::create_dir_all(run_meta_dir(&dir)).expect("meta dir should be created");
        std::fs::write(run_meta_dir(&dir).join("journal.jsonl"), "").expect("journal");
        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        let mut stream = poll_journal_events(
            dir.clone(),
            "run".into(),
            0,
            JournalLimits::default().into(),
            policy::JOURNAL_POLL_INTERVAL_MILLIS,
            shutdown,
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
                .await
                .expect("poll must end promptly")
                .is_none(),
            "a cancelled poll must close its stream"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn resumed_history_does_not_end_a_live_poll() {
        let directory = Utf8PathBuf::from_path_buf(
            std::env::temp_dir().join(format!("poll-resumed-{}", uuid::Uuid::now_v7())),
        )
        .unwrap();
        std::fs::create_dir_all(run_meta_dir(&directory)).unwrap();
        let path = run_meta_dir(&directory).join("journal.jsonl");
        let writer = engine::JournalWriter::create(&path, "resumed", false, None).unwrap();
        let baseline = serde_json::json!(api::StepBudgetBaseline::INITIAL);
        writer.event("run_started", serde_json::json!({
            "generator":"test", "generator_path": crate::DIRECT_FIXTURE.root, "contract_sha256": crate::DIRECT_FIXTURE.sha256, "inputs":{},
            "schema_version":api::JOURNAL_SCHEMA_VERSION, "elapsed_budget_mode":"wall_clock",
            "step_budget_baseline":baseline
        })).unwrap();
        writer
            .event(
                "run_interrupted",
                serde_json::json!({"reason":{"code":"interrupted", "message":"test"}}),
            )
            .unwrap();
        writer
            .event(
                "run_resumed",
                serde_json::json!({"step_budget_baseline":baseline}),
            )
            .unwrap();
        drop(writer);
        let token = tokio_util::sync::CancellationToken::new();
        let mut stream = poll_journal_events(
            directory.clone(),
            "resumed".into(),
            3,
            JournalLimits::default().into(),
            10,
            token.clone(),
        );
        // Let the initial batch be consumed, then append a new durable event.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), stream.next())
                .await
                .is_err()
        );
        engine::JournalWriter::append_single_event(
            &path,
            "resumed",
            "run_finished",
            serde_json::json!({
                "status": "success",
                "metrics": model::RunMetrics::default(),
            }),
            JournalLimits::default(),
            None,
        )
        .unwrap();
        let event = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.seq, 4);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
                .await
                .unwrap()
                .is_none()
        );
        token.cancel();
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn invalid_journal_json_ends_with_a_failure_marker_not_a_terminal() {
        // E05: corrupt journal bytes end the poll with a `stream_error`
        // marker first, never a faked terminal event, so consumers tell
        // failure-close apart from terminal-close.
        let dir = Utf8PathBuf::from_path_buf(
            std::env::temp_dir().join(format!("poll-corrupt-{}", uuid::Uuid::now_v7())),
        )
        .expect("temporary path must be UTF-8");
        std::fs::create_dir_all(run_meta_dir(&dir)).expect("meta dir should be created");
        std::fs::write(
            run_meta_dir(&dir).join("journal.jsonl"),
            "{not valid json\n",
        )
        .expect("corrupt journal should be written");
        let mut stream = poll_journal_events(
            dir.clone(),
            "corrupt-run".into(),
            0,
            JournalLimits::default().into(),
            policy::JOURNAL_POLL_INTERVAL_MILLIS,
            tokio_util::sync::CancellationToken::new(),
        );
        let failure = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
            .await
            .expect("corrupt journal should emit a failure marker")
            .expect("failure marker should be delivered");
        assert_eq!(failure.kind, "stream_error");
        assert!(
            !api::is_terminal_event_kind(failure.kind.as_str()),
            "the failure marker must never fake a terminal event"
        );
        let end = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
            .await
            .expect("stream should close after the failure marker");
        assert!(end.is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod terminal_metrics_tests {
    use super::*;
    use serde_json::json;

    fn event(seq: u64, kind: &str, payload: serde_json::Value) -> RunEvent {
        RunEvent {
            seq,
            ts: String::new(),
            run_id: "run".into(),
            trace_id: String::new(),
            span_id: String::new(),
            parent_span_id: None,
            path: None,
            kind: kind.into(),
            data: RunEventData::parse(kind, payload).unwrap(),
        }
    }

    #[test]
    fn latest_terminal_without_metrics_does_not_fall_back_to_prior_totals() {
        let events = [
            event(
                1,
                "run_finished",
                json!({"status": "success", "metrics": RunMetrics::default()}),
            ),
            event(2, "run_error", json!({"error": "recovery stopped"})),
        ];
        assert!(terminal_metrics(&events).is_none());

        let mut state = engine::RunState::default();
        state.last_seq = 2;
        state.terminal = Some(engine::TerminalState::Failed);
        assert!(
            read_run_metrics_from_view(&events, &state)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn canceled_terminal_without_metrics_stays_unavailable() {
        let canceled = event(
            1,
            "run_canceled",
            json!({"reason": {"code": "canceled", "message": "canceled"}}),
        );
        assert!(terminal_metrics(&[canceled]).is_none());
    }
}
