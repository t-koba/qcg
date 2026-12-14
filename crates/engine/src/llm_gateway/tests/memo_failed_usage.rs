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

/// Memos written before the gateway reported failed usage carry no such
/// field and load as zero, preserving their original local-ceiling
/// accounting.
#[tokio::test]
async fn absent_failed_usage_field_loads_as_zero() {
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
    assert_eq!(
        (replayed_failed.input, replayed_failed.output),
        (0, 0),
        "a memo without the additive field replays the original zero accounting"
    );

    drop(replay_journal);
    let _ = std::fs::remove_dir_all(&source_dir);
    let _ = std::fs::remove_dir_all(&replay_dir);
}
