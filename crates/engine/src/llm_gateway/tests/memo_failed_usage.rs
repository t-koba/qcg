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

/// A failure-free response still persists zero usage: current memo records
/// always carry the exact charge field needed for local ceilings.
#[tokio::test]
async fn memo_round_trip_preserves_zero_failed_usage() {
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
    let failed_usage = TokenUsage::default();
    gateway
        .record_response(&node, &digest, &response, &failed_usage, None, false)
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
            "input": 0,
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

/// A normal memo without the current exact-charge field is a miss, not a
/// reusable response; ordinary execution falls back to the provider.
#[tokio::test]
async fn missing_failed_usage_memo_falls_back_to_provider() {
    let source_dir = test_dir("memo-missing-usage-source");
    let response = memo_response();
    let memo_ref = write_model_state(
        &source_dir,
        &serde_json::to_value(&response).expect("response should serialize"),
    )
    .expect("historical memo sidecar should write");
    let node = test_node();
    let request = test_request();
    let digest = request_digest(&node, &request).expect("request should digest");
    let events = vec![
        json!({"t": "llm_memo", "node": "llm", "request_digest": digest, "memo_ref": memo_ref, "seq": 7}),
        json!({"t": "step_finished", "node": "llm", "status": "success"}),
    ];
    let source = Arc::new(ReuseSource::from_events(
        "memo-missing-usage-source",
        &source_dir,
        &events,
    ));

    let replay_dir = test_dir("memo-missing-usage-replay");
    let replay_journal = test_journal(&replay_dir, "memo-missing-usage-replay");
    let secrets = SecretStore::default();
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
        .complete_with_reuse_and_exposure(
            &node,
            request,
            &test_routes(&[("leak", "test")]),
            None,
            None,
        )
        .await
        .expect("a normal historical memo miss should use the provider");
    assert!(!outcome.reused, "the historical response was not replayed");
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "a normal memo miss falls back to one provider request"
    );
    assert!(matches!(
        outcome.response.content.first(),
        Some(ChatContent::Text(text)) if text == "fresh continuation"
    ));

    drop(replay_journal);
    let _ = std::fs::remove_dir_all(&source_dir);
    let _ = std::fs::remove_dir_all(&replay_dir);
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

/// A continuation memo without the exact-charge field is refused before
/// dispatch; it cannot safely be replayed or replaced with fresh work.
#[tokio::test]
async fn missing_failed_usage_continuation_memo_refuses_before_dispatch() {
    let source_dir = test_dir("memo-missing-pause-source");
    let node = test_node();
    let initial = test_request();
    let paused = paused_memo_response();
    let initial_digest = request_digest(&node, &initial).expect("request should digest");
    let memo_ref = write_model_state(
        &source_dir,
        &serde_json::to_value(&paused).expect("response should serialize"),
    )
    .expect("historical pause memo should write");
    let events = vec![
        json!({
            "t": "llm_memo",
            "node": "llm",
            "request_digest": initial_digest,
            "memo_ref": memo_ref,
            "anthropic_continuation": true,
            "seq": 7,
        }),
        json!({"t": "step_finished", "node": "llm", "status": "success"}),
    ];
    let source = Arc::new(ReuseSource::from_events(
        "memo-missing-pause-source",
        &source_dir,
        &events,
    ));

    let replay_dir = test_dir("memo-missing-pause-replay");
    let replay_journal = test_journal(&replay_dir, "memo-missing-pause-replay");
    let secrets = SecretStore::default();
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
        .complete_with_reuse_and_exposure(
            &node,
            initial,
            &test_routes(&[("leak", "test")]),
            None,
            None,
        )
        .await
        .expect_err("a historical continuation memo must be refused");
    assert!(
        failure.error.to_string().contains("failed_usage"),
        "the refusal must name the missing current-form charge: {}",
        failure.error
    );
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "a refused continuation must never reach the provider"
    );
    assert!(!failure.fresh_segment_received);
    assert!(
        journal_events(&replay_dir)
            .iter()
            .all(|event| event["t"] != "llm_call"),
        "the refused memo must not settle a continuation call"
    );

    drop(replay_journal);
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
        .record_response(&node, &initial_digest, &paused, &pause_known, None, true)
        .expect("pause memo should record");
    recorder
        .record_response(
            &node,
            &continued_digest,
            &final_response,
            &final_known,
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
        .complete_with_reuse_and_exposure(
            &node,
            initial,
            &test_routes(&[("leak", "test")]),
            None,
            None,
        )
        .await
        .expect("a known-charge paused replay must complete");
    assert!(outcome.reused, "both segments replayed without dispatch");
    let replayed_failed = outcome.failed_usage;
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

#[test]
fn persisted_model_state_rejects_rounded_integer_tokens() {
    use sha2::Digest as _;

    let dir = test_dir("memo-out-of-range-number");
    let bytes = br#"{"content":[{"type":"tool_call","id":"call1","name":"lookup","args":{"id":18446744073709551617}}]}"#;
    let name = hex::encode(sha2::Sha256::digest(bytes));
    let memo_dir = dir.join("llm-memo");
    std::fs::create_dir_all(&memo_dir).expect("memo directory should be created");
    std::fs::write(memo_dir.join(format!("{name}.json")), bytes)
        .expect("hashed memo should be written");

    let error = read_model_state(&dir, &name).expect_err("out-of-range token must be refused");
    assert!(
        error
            .to_string()
            .contains("private model state is missing or did not verify")
    );
    assert!(!error.to_string().contains("18446744073709551617"));
    let _ = std::fs::remove_dir_all(&dir);
}
