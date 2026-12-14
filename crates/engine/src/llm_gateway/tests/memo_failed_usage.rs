use super::super::reuse::request_digest;
use super::*;

fn memo_response() -> ChatResponse {
    ChatResponse {
        content: vec![ChatContent::Text("replayable answer".into())],
        usage: TokenUsage {
            input: 5,
            output: 5,
            ..Default::default()
        },
        stop: StopReason::EndTurn,
        provider_state: None,
        web_search: None,
    }
}

fn journal_events(dir: &Utf8PathBuf) -> Vec<serde_json::Value> {
    persisted_text(dir)
        .lines()
        .map(|line| serde_json::from_str(line).expect("journal line should be valid JSON"))
        .collect()
}

/// A memo hit must replay the failed-attempt usage settled while reaching
/// the recorded response, not a zero: local token ceilings count that
/// spend on the fresh path too.
#[tokio::test]
async fn memo_round_trip_preserves_failed_usage() {
    let source_dir = test_dir("memo-failed-usage");
    let journal = test_journal(&source_dir, "memo-failed-usage-source");
    let secrets = SecretStore::default();
    let gateway = test_gateway(Arc::new(LeakingProvider), &secrets, &journal).with_reuse(
        true,
        None,
        &source_dir,
    );
    let node = test_node();
    let request = test_request();
    let digest = request_digest(&node, &request).expect("request should digest");
    let response = memo_response();
    let failed_usage = TokenUsage {
        input: 95,
        output: 0,
        ..Default::default()
    };
    gateway
        .record_response(&node, &digest, &response, Some(&failed_usage), None, false)
        .expect("memo should record");

    // The sidecar carries the settled charge beside the response payload.
    let memo_ref = journal_events(&source_dir)
        .iter()
        .find(|event| event["t"] == "llm_memo")
        .expect("recorded response should journal a memo event")["memo_ref"]
        .as_str()
        .expect("memo event should carry its sidecar reference")
        .to_string();
    let sidecar: serde_json::Value = serde_json::from_slice(
        &std::fs::read(source_dir.join(format!("llm-memo/{memo_ref}.json")))
            .expect("memo sidecar should be readable"),
    )
    .expect("memo sidecar should be JSON");
    assert_eq!(
        sidecar["failed_usage"],
        json!({
            "input": 95,
            "output": 0,
            "reasoning": 0,
            "cached_input": 0,
            "cache_creation_input": 0,
        }),
        "the memo record must persist the settled failed usage"
    );

    // Index the recorded memo as a reuse source: the memo event plus a
    // synthetic success marker for this node, mirroring a finished source
    // run whose response may be replayed.
    let mut source_events = journal_events(&source_dir);
    source_events.push(json!({"t": "step_finished", "node": "llm", "status": "success"}));
    let source = Arc::new(ReuseSource::from_events(
        "memo-failed-usage-source",
        &source_dir,
        &source_events,
    ));

    let replay_dir = test_dir("memo-failed-usage-replay");
    let replay_journal = test_journal(&replay_dir, "memo-failed-usage-replay");
    let replay = test_gateway(Arc::new(LeakingProvider), &secrets, &replay_journal).with_reuse(
        true,
        Some(source),
        &replay_dir,
    );
    let (replayed, replayed_failed) = replay
        .reuse_response(&node, &digest)
        .expect("memo lookup should not fail")
        .expect("recorded memo should replay");
    assert_eq!(
        serde_json::to_value(&replayed).expect("response should serialize"),
        serde_json::to_value(&response).expect("response should serialize"),
        "the replayed response must match the recorded one"
    );
    let replayed_failed = replayed_failed.expect("present-field memos carry a known charge");
    assert_eq!(
        (replayed_failed.input, replayed_failed.output),
        (failed_usage.input, failed_usage.output),
        "the replayed failed usage must match the settled charge"
    );

    // A replay re-records the memo for its own run, so a resume of the
    // replay still carries the charge instead of dropping it to zero.
    let mut resume_events = journal_events(&replay_dir);
    resume_events.push(json!({"t": "step_finished", "node": "llm", "status": "success"}));
    let resume_source = Arc::new(ReuseSource::from_events(
        "memo-failed-usage-replay",
        &replay_dir,
        &resume_events,
    ));
    let resume_dir = test_dir("memo-failed-usage-resume");
    let resume_journal = test_journal(&resume_dir, "memo-failed-usage-resume");
    let resume = test_gateway(Arc::new(LeakingProvider), &secrets, &resume_journal).with_reuse(
        true,
        Some(resume_source),
        &resume_dir,
    );
    let (_, resume_failed) = resume
        .reuse_response(&node, &digest)
        .expect("memo lookup should not fail")
        .expect("re-recorded memo should replay");
    let resume_failed = resume_failed.expect("re-recorded known charges stay known");
    assert_eq!(
        (resume_failed.input, resume_failed.output),
        (failed_usage.input, failed_usage.output),
        "failed usage must survive a replay-of-replay"
    );

    drop((journal, replay_journal, resume_journal));
    let _ = std::fs::remove_dir_all(&source_dir);
    let _ = std::fs::remove_dir_all(&replay_dir);
    let _ = std::fs::remove_dir_all(&resume_dir);
}

/// Memos written before the gateway persisted failed usage carry no such
/// field and load as unknown (`None`): local ceilings must fail closed
/// instead of counting zero. Both eras (pre-082bd721 with no settlement
/// and cb19ece8 with unsettled persistence) share the same absent shape,
/// so no replay may invent a zero.
#[tokio::test]
async fn absent_failed_usage_field_loads_as_unknown() {
    let source_dir = test_dir("memo-absent-failed-usage");
    let response = memo_response();
    // A pre-change sidecar: the raw response with no `failed_usage` key.
    let memo_ref = write_model_state(
        &source_dir,
        &serde_json::to_value(&response).expect("response should serialize"),
    )
    .expect("legacy memo sidecar should write");
    let node = test_node();
    let digest = request_digest(&node, &test_request()).expect("request should digest");
    let events = vec![
        json!({
            "t": "llm_memo",
            "node": "llm",
            "request_digest": digest,
            "memo_ref": memo_ref,
            "seq": 7,
        }),
        json!({"t": "step_finished", "node": "llm", "status": "success"}),
    ];
    let source = Arc::new(ReuseSource::from_events(
        "memo-absent-failed-usage-source",
        &source_dir,
        &events,
    ));

    let replay_dir = test_dir("memo-absent-failed-usage-replay");
    let replay_journal = test_journal(&replay_dir, "memo-absent-failed-usage-replay");
    let secrets = SecretStore::default();
    let replay = test_gateway(Arc::new(LeakingProvider), &secrets, &replay_journal).with_reuse(
        true,
        Some(source),
        &replay_dir,
    );
    let (replayed, replayed_failed) = replay
        .reuse_response(&node, &digest)
        .expect("memo lookup should not fail")
        .expect("legacy memo should still replay");
    assert_eq!(
        serde_json::to_value(&replayed).expect("response should serialize"),
        serde_json::to_value(&response).expect("response should serialize"),
        "the legacy response must replay intact"
    );
    assert!(
        replayed_failed.is_none(),
        "a memo without the field must stay unknown, never zero"
    );

    // The replay re-records the memo for its own run: the re-recorded
    // sidecar must still omit the field so a replay-of-replay stays
    // unknown instead of inventing `Some(zero)`.
    let mut resume_events = journal_events(&replay_dir);
    resume_events.push(json!({"t": "step_finished", "node": "llm", "status": "success"}));
    let resume_source = Arc::new(ReuseSource::from_events(
        "memo-absent-failed-usage-replay",
        &replay_dir,
        &resume_events,
    ));
    let resume_dir = test_dir("memo-absent-failed-usage-resume");
    let resume_journal = test_journal(&resume_dir, "memo-absent-failed-usage-resume");
    let resume = test_gateway(Arc::new(LeakingProvider), &secrets, &resume_journal).with_reuse(
        true,
        Some(resume_source),
        &resume_dir,
    );
    let (_, resume_failed) = resume
        .reuse_response(&node, &digest)
        .expect("memo lookup should not fail")
        .expect("re-recorded unknown memo should still replay");
    assert!(
        resume_failed.is_none(),
        "a replay-of-replay of an absent field must stay unknown"
    );
    let resume_memo_ref = journal_events(&resume_dir)
        .iter()
        .find(|event| event["t"] == "llm_memo")
        .expect("re-recorded memo should journal an event")["memo_ref"]
        .as_str()
        .expect("memo event should carry its sidecar reference")
        .to_string();
    let resume_sidecar: serde_json::Value = serde_json::from_slice(
        &std::fs::read(resume_dir.join(format!("llm-memo/{resume_memo_ref}.json")))
            .expect("re-recorded sidecar should be readable"),
    )
    .expect("re-recorded sidecar should be JSON");
    assert!(
        resume_sidecar.get("failed_usage").is_none(),
        "re-recording unknown must omit the field, never write zero"
    );

    drop((replay_journal, resume_journal));
    let _ = std::fs::remove_dir_all(&source_dir);
    let _ = std::fs::remove_dir_all(&replay_dir);
    let _ = std::fs::remove_dir_all(&resume_dir);
}

/// A paused Anthropic turn as a memo segment: the provider state pins the
/// original route (`leak`/`test`, matching `test_routes`) so the segment
/// loop can build the continuation request exactly as production does.
fn paused_memo_response() -> ChatResponse {
    ChatResponse {
        content: vec![ChatContent::Text("partial".into())],
        usage: TokenUsage {
            input: 10,
            output: 5,
            ..Default::default()
        },
        stop: StopReason::PauseTurn,
        provider_state: Some(json!([{
            "type": "qcg.anthropic_messages",
            "provider": "leak",
            "model": "test",
            "paused": true,
            "turn_open": true,
            "blocks": [
                {"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {"query": "query"}}
            ]
        }])),
        web_search: None,
    }
}

fn final_memo_response() -> ChatResponse {
    ChatResponse {
        content: vec![ChatContent::Text("done".into())],
        usage: TokenUsage {
            input: 3,
            output: 4,
            ..Default::default()
        },
        stop: StopReason::EndTurn,
        provider_state: None,
        web_search: None,
    }
}

/// The continuation request the segment loop builds after a `PauseTurn`:
/// the paused route pinned plus the recorded provider state appended.
fn continued_request(initial: &ChatRequest, paused: &ChatResponse) -> ChatRequest {
    let (provider, model, items) = paused
        .paused_anthropic_route()
        .expect("paused memo must pin its original route");
    let mut next = initial.clone();
    next.provider = provider.to_string();
    next.model = model.to_string();
    next.messages
        .push(ChatMessage::provider_state(items.to_vec()));
    next
}

/// Counts fresh provider dispatches: any call is a leaked spend the
/// unknown-charge guard must prevent.
struct CountingProvider {
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl LlmProvider for CountingProvider {
    fn id(&self) -> &str {
        "count"
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }

    async fn complete(&self, _req: ChatRequest) -> Result<ChatResponse, LlmError> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(ChatResponse {
            content: vec![ChatContent::Text("fresh continuation".into())],
            usage: TokenUsage::default(),
            stop: StopReason::EndTurn,
            provider_state: None,
            web_search: None,
        })
    }
}

fn llm_memo_count(events: &[serde_json::Value]) -> usize {
    events
        .iter()
        .filter(|event| event["t"] == "llm_memo")
        .count()
}

/// An absent-field `PauseTurn` memo poisons the ceiling to unknown, so a
/// continuation memo miss must abort before dispatch: no provider call and
/// no continuation journal settle (no `llm_call`, no second `llm_memo`).
#[tokio::test]
async fn unknown_failed_usage_aborts_fresh_continuation_before_dispatch() {
    let source_dir = test_dir("memo-unknown-pause-abort-source");
    let node = test_node();
    let initial = test_request();
    let paused = paused_memo_response();
    let initial_digest = request_digest(&node, &initial).expect("request should digest");

    let journal = test_journal(&source_dir, "memo-unknown-pause-abort-source");
    let secrets = SecretStore::default();
    test_gateway(Arc::new(LeakingProvider), &secrets, &journal)
        .with_reuse(true, None, &source_dir)
        .record_response(&node, &initial_digest, &paused, None, None, true)
        .expect("pause memo should record");
    let pause_ref = journal_events(&source_dir)
        .iter()
        .find(|event| event["t"] == "llm_memo")
        .expect("pause memo should journal an event")["memo_ref"]
        .as_str()
        .expect("memo event should carry its sidecar reference")
        .to_string();
    let pause_sidecar: serde_json::Value = serde_json::from_slice(
        &std::fs::read(source_dir.join(format!("llm-memo/{pause_ref}.json")))
            .expect("pause sidecar should be readable"),
    )
    .expect("pause sidecar should be JSON");
    assert!(
        pause_sidecar.get("failed_usage").is_none(),
        "the pause sidecar must omit the field to simulate a pre-change memo"
    );

    let mut source_events = journal_events(&source_dir);
    source_events.push(json!({"t": "step_finished", "node": "llm", "status": "success"}));
    let source = Arc::new(ReuseSource::from_events(
        "memo-unknown-pause-abort-source",
        &source_dir,
        &source_events,
    ));

    // No continuation memo: the second segment would dispatch fresh.
    let replay_dir = test_dir("memo-unknown-pause-abort-replay");
    let replay_journal = test_journal(&replay_dir, "memo-unknown-pause-abort-replay");
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let replay = test_gateway(
        Arc::new(CountingProvider {
            calls: std::sync::Arc::clone(&calls),
        }),
        &secrets,
        &replay_journal,
    )
    .with_reuse(true, Some(source), &replay_dir);
    let failure = replay
        .complete_with_reuse_and_exposure(&node, initial, &test_routes(&[("leak", "test")]), |_| {
            json!({})
        })
        .await
        .expect_err("an unknown charge must abort the fresh continuation");
    let message = failure.error.to_string();
    assert!(
        message.contains("unknown")
            && message.contains("failed-attempt usage")
            && message.contains("memo"),
        "the abort must name the unknown failed usage on memo replay: {message}"
    );
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the aborted continuation must never reach the provider"
    );
    assert!(
        !failure.fresh_segment_received,
        "a memo-hit pause replays without dispatch, so no exposure precedes the abort"
    );
    let replayed = journal_events(&replay_dir);
    assert!(
        replayed.iter().all(|event| event["t"] != "llm_call"),
        "the aborted continuation must settle nothing into the journal"
    );
    assert_eq!(
        llm_memo_count(&replayed),
        1,
        "only the pause hit re-records; the continuation writes no memo"
    );

    drop((journal, replay_journal));
    let _ = std::fs::remove_dir_all(&source_dir);
    let _ = std::fs::remove_dir_all(&replay_dir);
}

/// An absent-field `PauseTurn` memo followed by a continuation memo hit
/// stays dispatch-free: the completion succeeds with `failed_usage: None`
/// (callers fail closed) and zero provider calls.
#[tokio::test]
async fn unknown_failed_usage_continuation_hit_completes_without_dispatch() {
    let source_dir = test_dir("memo-unknown-pause-hit-source");
    let node = test_node();
    let initial = test_request();
    let paused = paused_memo_response();
    let final_response = final_memo_response();
    let initial_digest = request_digest(&node, &initial).expect("request should digest");
    let continued = continued_request(&initial, &paused);
    let continued_digest = request_digest(&node, &continued).expect("continuation should digest");
    let known = TokenUsage {
        input: 7,
        output: 0,
        ..Default::default()
    };

    let journal = test_journal(&source_dir, "memo-unknown-pause-hit-source");
    let secrets = SecretStore::default();
    let recorder = test_gateway(Arc::new(LeakingProvider), &secrets, &journal).with_reuse(
        true,
        None,
        &source_dir,
    );
    recorder
        .record_response(&node, &initial_digest, &paused, None, None, true)
        .expect("pause memo should record");
    recorder
        .record_response(
            &node,
            &continued_digest,
            &final_response,
            Some(&known),
            None,
            true,
        )
        .expect("continuation memo should record");

    let mut source_events = journal_events(&source_dir);
    source_events.push(json!({"t": "step_finished", "node": "llm", "status": "success"}));
    let source = Arc::new(ReuseSource::from_events(
        "memo-unknown-pause-hit-source",
        &source_dir,
        &source_events,
    ));

    let replay_dir = test_dir("memo-unknown-pause-hit-replay");
    let replay_journal = test_journal(&replay_dir, "memo-unknown-pause-hit-replay");
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let replay = test_gateway(
        Arc::new(CountingProvider {
            calls: std::sync::Arc::clone(&calls),
        }),
        &secrets,
        &replay_journal,
    )
    .with_reuse(true, Some(source), &replay_dir);
    let outcome = replay
        .complete_with_reuse_and_exposure(&node, initial, &test_routes(&[("leak", "test")]), |_| {
            json!({})
        })
        .await
        .expect("a dispatch-free continuation hit must still complete");
    assert!(
        outcome.reused,
        "both segments replayed, so no provider exposure happened"
    );
    assert!(
        outcome.failed_usage.is_none(),
        "the absent pause charge poisons the completion to unknown, never zero"
    );
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "memo hits must never reach the provider"
    );
    assert_eq!(
        (outcome.response.usage.input, outcome.response.usage.output),
        (
            paused.usage.input + final_response.usage.input,
            paused.usage.output + final_response.usage.output
        ),
        "the completion must merge both replayed segments"
    );
    assert!(
        outcome.response.stop == StopReason::EndTurn,
        "the merged turn must end with the continuation stop"
    );

    drop((journal, replay_journal));
    let _ = std::fs::remove_dir_all(&source_dir);
    let _ = std::fs::remove_dir_all(&replay_dir);
}

/// A `PauseTurn` memo that carries `failed_usage` replays unchanged: pause
/// plus continuation hits sum the known charges with zero provider calls.
#[tokio::test]
async fn known_failed_usage_paused_replay_is_unchanged() {
    let source_dir = test_dir("memo-known-pause-hit-source");
    let node = test_node();
    let initial = test_request();
    let paused = paused_memo_response();
    let final_response = final_memo_response();
    let initial_digest = request_digest(&node, &initial).expect("request should digest");
    let continued = continued_request(&initial, &paused);
    let continued_digest = request_digest(&node, &continued).expect("continuation should digest");
    let pause_known = TokenUsage {
        input: 95,
        output: 1,
        ..Default::default()
    };
    let final_known = TokenUsage {
        input: 7,
        output: 2,
        ..Default::default()
    };

    let journal = test_journal(&source_dir, "memo-known-pause-hit-source");
    let secrets = SecretStore::default();
    let recorder = test_gateway(Arc::new(LeakingProvider), &secrets, &journal).with_reuse(
        true,
        None,
        &source_dir,
    );
    recorder
        .record_response(
            &node,
            &initial_digest,
            &paused,
            Some(&pause_known),
            None,
            true,
        )
        .expect("pause memo should record");
    recorder
        .record_response(
            &node,
            &continued_digest,
            &final_response,
            Some(&final_known),
            None,
            true,
        )
        .expect("continuation memo should record");

    let mut source_events = journal_events(&source_dir);
    source_events.push(json!({"t": "step_finished", "node": "llm", "status": "success"}));
    let source = Arc::new(ReuseSource::from_events(
        "memo-known-pause-hit-source",
        &source_dir,
        &source_events,
    ));

    let replay_dir = test_dir("memo-known-pause-hit-replay");
    let replay_journal = test_journal(&replay_dir, "memo-known-pause-hit-replay");
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let replay = test_gateway(
        Arc::new(CountingProvider {
            calls: std::sync::Arc::clone(&calls),
        }),
        &secrets,
        &replay_journal,
    )
    .with_reuse(true, Some(source), &replay_dir);
    let outcome = replay
        .complete_with_reuse_and_exposure(&node, initial, &test_routes(&[("leak", "test")]), |_| {
            json!({})
        })
        .await
        .expect("a known-charge paused replay must complete");
    assert!(outcome.reused, "both segments replayed without dispatch");
    let replayed_failed = outcome
        .failed_usage
        .expect("present-field memos carry a known charge");
    assert_eq!(
        (replayed_failed.input, replayed_failed.output),
        (
            pause_known.input + final_known.input,
            pause_known.output + final_known.output
        ),
        "known charges must sum across replayed segments"
    );
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "memo hits must never reach the provider"
    );

    drop((journal, replay_journal));
    let _ = std::fs::remove_dir_all(&source_dir);
    let _ = std::fs::remove_dir_all(&replay_dir);
}
