use super::support::*;
use crate::*;
use api::{AnswerPayload, ApiError, RunStatus, StartRun};
use camino::{Utf8Path, Utf8PathBuf};
use engine::JournalLimits;
use futures_util::StreamExt as _;
use serde_json::json;
use std::collections::BTreeMap;
use tokio_util::sync::CancellationToken;

fn fixture_generators() -> Utf8PathBuf {
    Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators")
}

fn fresh_run_dir(name: &str) -> Utf8PathBuf {
    let root = temp_run_dir(name);
    let _ = std::fs::remove_dir_all(&root);
    root
}

fn create_journal(runs: &Utf8Path, id: &str) -> engine::JournalWriter {
    let meta = runs.join(id).join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    engine::JournalWriter::create(&meta.join("journal.jsonl"), id, false, None).unwrap()
}

fn write_run_started(
    journal: &engine::JournalWriter,
    generator: &str,
    generator_path: &Utf8Path,
    contract_sha256: &str,
) {
    journal
        .event(
            "run_started",
            json!({
                "generator": generator,
                "generator_path": generator_path,
                "contract_sha256": contract_sha256,
                "inputs": {},
                "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
            }),
        )
        .unwrap();
}

fn llm_contract(root: &Utf8Path, id: &str, name: &str, model_costs: &str) -> contract::Contract {
    let contract_dir = root.join("contract");
    std::fs::create_dir_all(&contract_dir).unwrap();
    std::fs::write(
        contract_dir.join(contract::MANIFEST_FILE),
        format!(
            r#"
[generator]
id = "{id}"
name = "{name}"
version = "0.1.0"

[llm]
max_tokens = 1024
[llm.model]
provider = "provider"
model = "model"
{model_costs}

[[flow]]
id = "emit"
type = "write"
params = {{ content = "x", output_file = "x.txt" }}
"#
        ),
    )
    .unwrap();
    contract::Contract::load_with_operational_limits(
        &contract_dir,
        &policy::OperationalLimits::default(),
    )
    .unwrap()
}

#[tokio::test]
async fn generator_detail_exposes_bounded_package_tree_identity() {
    let root = fresh_run_dir("generator-detail-package-identity");
    let generators = fixture_generators();
    let service = test_service(vec![generators.clone()], root.clone());
    let detail = service
        .describe("hello-template")
        .await
        .expect("generator detail should load");
    let expected = crate::package::package_identity_sha256(
        &generators.join("hello-template"),
        &crate::package::PackageLimits::default(),
    )
    .expect("fixture package identity should compute");
    assert_eq!(detail.package_sha256, expected);
    assert_eq!(detail.package_sha256.len(), 64);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn reviewed_package_mismatch_fails_before_run_side_effects() {
    let root = fresh_run_dir("start-package-mismatch");
    let service = test_service(vec![fixture_generators()], root.clone());
    let detail = service.describe("hello-template").await.expect("detail");
    let wrong = if detail.package_sha256.starts_with('0') {
        format!("1{}", &detail.package_sha256[1..])
    } else {
        format!("0{}", &detail.package_sha256[1..])
    };
    let error = service
        .start_run_with_package_identity(
            StartRun {
                generator_id: "hello-template".into(),
                inputs: BTreeMap::from([("name".into(), json!("mismatch"))]),
                ..Default::default()
            },
            Some("reserved-test-run".into()),
            &wrong,
        )
        .await
        .expect_err("changed package identity must be refused");
    assert!(matches!(error, ApiError::Conflict { .. }));
    assert!(service.list_run_items().await.expect("runs").is_empty());
    assert!(!root.join("reserved-test-run").exists());
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn snapshot_and_cost_endpoint_expose_terminal_metrics() {
    let root = fresh_run_dir("cost-metrics");
    let service = test_service(vec![fixture_generators()], root.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "hello-template".into(),
            inputs: BTreeMap::from([("name".into(), json!("metrics"))]),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    let metrics = terminal
        .metrics
        .expect("terminal snapshot should carry metrics");
    assert_eq!(metrics.llm_calls, 0);
    assert_eq!(metrics.cost_microusd, 0);
    let costs = service
        .run_cost_metrics(id)
        .await
        .expect("cost metrics should load");
    assert_eq!(costs.cost_usd, Some(0.0));
    assert_eq!(costs.known_cost_microusd, 0);
    assert!(costs.priced);
    assert_eq!(costs.metrics.unwrap().tokens_total, 0);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn cost_endpoint_preserves_missing_terminal_metrics_as_unavailable() {
    let root = fresh_run_dir("missing-terminal-metrics");
    let service = test_service(vec![], root.clone());
    for (id, kind, payload, status) in [
        (
            "finished",
            "run_finished",
            json!({"status": "success"}),
            RunStatus::Succeeded,
        ),
        (
            "recovery-error",
            "run_error",
            json!({"error": "recovery stopped"}),
            RunStatus::Failed,
        ),
    ] {
        let journal = create_journal(&root, id);
        let journal_path = root.join(id).join("meta").join("journal.jsonl");
        write_run_started(
            &journal,
            "recovery-fixture@0.1.0",
            &crate::DIRECT_FIXTURE.root,
            &crate::DIRECT_FIXTURE.sha256,
        );
        if id == "recovery-error" {
            journal
                .event(
                    "llm_call",
                    json!({"node": "generate", "provider": "provider", "model": "model",
                        "max_tokens": 16,
                        "tokens": {"input": 100, "output": 20, "cached_input": 0},
                        "cost_microusd": 42_u64}),
                )
                .unwrap();
        }
        drop(journal);
        engine::JournalWriter::append_single_event(
            &journal_path,
            id,
            kind,
            payload,
            engine::JournalLimits::default(),
            None,
        )
        .unwrap();

        let snapshot = service
            .snapshot(id.into())
            .await
            .expect("snapshot should load");
        assert_eq!(snapshot.state, status);
        assert!(snapshot.metrics.is_none());
        let costs = service
            .run_cost_metrics(id.into())
            .await
            .expect("terminal run cost metrics should load");
        assert!(costs.metrics.is_none());
        assert!(costs.cost_usd.is_none());
        assert_eq!(
            costs.known_cost_microusd,
            if id == "recovery-error" { 42 } else { 0 }
        );
        assert!(
            !costs.priced,
            "missing terminal totals are incomplete coverage"
        );
        let response = serde_json::to_value(&costs).unwrap();
        assert!(response["metrics"].is_null());
        assert!(response["cost_usd"].is_null());
        assert_eq!(response["known_cost_microusd"], costs.known_cost_microusd);
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn concurrent_hitl_sessions_keep_answers_and_artifacts_isolated() {
    let root = fresh_run_dir("concurrent-hitl");
    let service = LocalService::with_generator_roots_policy_and_store_mode(
        vec![fixture_generators()],
        root.clone(),
        None,
        8,
        policy::DEFAULT_MAX_TRACKED_RUNS,
        RunStoreMode::Exclusive,
        ServiceDeploymentPolicy::default(),
    )
    .expect("service should initialize");
    let ids = futures_util::future::join_all((0..8).map(|_| {
        let service = service.clone();
        async move {
            service
                .start_run(StartRun {
                    generator_id: "ask-user".into(),
                    inputs: BTreeMap::new(),
                    ..Default::default()
                })
                .await
        }
    }))
    .await
    .into_iter()
    .map(|result| result.expect("HITL run should start"))
    .collect::<Vec<_>>();
    let waiting = futures_util::future::join_all(
        ids.iter()
            .map(|id| wait_for_snapshot(&service, id, RunStatus::Waiting)),
    )
    .await;
    let expected = waiting
        .iter()
        .enumerate()
        .map(|(index, snapshot)| {
            (
                snapshot.run_id.clone(),
                snapshot
                    .question
                    .as_ref()
                    .expect("run should expose its own question")
                    .id
                    .clone(),
                if index % 2 == 0 { "brief" } else { "detailed" },
            )
        })
        .collect::<Vec<_>>();
    let answers =
        futures_util::future::join_all(expected.iter().map(|(run_id, question_id, answer)| {
            let service = service.clone();
            let run_id = run_id.clone();
            let question_id = question_id.clone();
            let answer = (*answer).to_string();
            async move {
                service
                    .answer(
                        run_id,
                        question_id,
                        AnswerPayload {
                            values: BTreeMap::from([("answer".into(), json!(answer))]),
                        },
                    )
                    .await
            }
        }))
        .await;
    assert!(answers.into_iter().all(|result| result.is_ok()));
    for (run_id, _, answer) in expected {
        let snapshot = wait_for_terminal_snapshot(&service, &run_id).await;
        assert_eq!(snapshot.state, RunStatus::Succeeded);
        let artifact = std::fs::read_to_string(
            run_workspace_dir(
                &service
                    .run_dir_for(&run_id)
                    .await
                    .expect("run directory should exist"),
            )
            .join("answer.txt"),
        )
        .expect("HITL artifact should be readable");
        assert_eq!(artifact, format!("mode={answer}"));
    }
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn shared_journal_poll_rejects_event_body_above_limit_with_newline() {
    let run_dir = fresh_run_dir("shared-journal-event-limit");
    let meta_dir = run_meta_dir(&run_dir);
    std::fs::create_dir_all(&meta_dir).expect("run metadata should be created");
    // Explicit max only: the poller enforces the given journal event bound.
    let limits = JournalLimits {
        max_event_bytes: Some(16),
        max_total_bytes: None,
        max_event_count: None,
        max_state_bytes: None,
        scan_window_bytes: None,
    };
    let mut oversized = vec![b' '; 17];
    oversized.push(b'\n');
    std::fs::write(meta_dir.join("journal.jsonl"), oversized)
        .expect("oversized journal event should be written");

    let mut events = poll_journal_events(
        run_dir.clone(),
        "oversized-run".into(),
        0,
        limits.into(),
        policy::JOURNAL_POLL_INTERVAL_MILLIS,
        CancellationToken::new(),
    );
    // E05: a poll failure ends with a `stream_error` marker first, so
    // consumers distinguish failure-close from terminal-close, then the
    // stream closes.
    let failure = tokio::time::timeout(std::time::Duration::from_secs(2), events.next())
        .await
        .expect("poller should emit a failure marker after rejecting the event")
        .expect("failure marker should be delivered");
    assert_eq!(
        failure.kind, "stream_error",
        "a poll failure must end with a failure marker, not a terminal event"
    );
    assert_eq!(
        failure.seq, 0,
        "the failure marker must carry the last delivered real seq, never a fabricated next seq"
    );
    assert!(
        !api::is_terminal_event_kind(failure.kind.as_str()),
        "the failure marker must never fake a normal terminal event"
    );
    let end = tokio::time::timeout(std::time::Duration::from_secs(2), events.next())
        .await
        .expect("poller should close after the failure marker");
    assert!(end.is_none());
    std::fs::remove_dir_all(run_dir).expect("temporary run should be removed");
}

#[tokio::test]
async fn oversized_observation_stream_is_refused_before_delivery() {
    // P0-05: the merged journal view must never allocate the observation
    // stream without a bound. An audit file above the run's effective
    // limit is refused with TooLarge at open, exactly like the durable
    // stream, instead of being read whole and merged.
    let runs = fresh_run_dir("audit-stream-bound");
    let _temp_guard = TempGuard(runs.clone());
    let service = test_service(vec![fixture_generators()], runs.clone());
    let id = start_ask_user_and_answer(&service, "brief").await;
    assert_eq!(
        wait_for_terminal_snapshot(&service, &id).await.state,
        RunStatus::Succeeded
    );
    let run_dir = service
        .run_dir_for(&id)
        .await
        .expect("run directory should resolve");
    let opened = service
        .open_journal_stream(id.clone())
        .await
        .expect("a run within its observation bound must open");
    assert_eq!(
        opened.audit_limit,
        Some(policy::DEFAULT_MAX_AUDIT_TOTAL_BYTES),
        "an unset `[audit].max_bytes` must resolve to the hard default, never unbounded"
    );
    assert!(
        opened.audit_len <= opened.audit_limit.unwrap_or(0) as u64,
        "the fixture observation stream must start inside its bound"
    );

    // One byte over the effective limit must be refused, not truncated.
    let audit_path = run_meta_dir(&run_dir).join("audit.jsonl");
    let oversized = vec![b'x'; policy::DEFAULT_MAX_AUDIT_TOTAL_BYTES + 1];
    std::fs::write(&audit_path, &oversized).expect("oversized observation stream should write");
    match service.open_journal_stream(id.clone()).await {
        Err(ApiError::TooLarge {
            limit_bytes,
            actual_bytes,
        }) => {
            assert_eq!(limit_bytes, policy::DEFAULT_MAX_AUDIT_TOTAL_BYTES);
            assert_eq!(actual_bytes, oversized.len());
        }
        other => panic!("an oversized observation stream must be refused, got {other:?}"),
    }
}

#[tokio::test]
async fn snapshot_exposes_generator_id_without_parsing_run_id() {
    // C03: snapshots carry the generator id explicitly so UUID hyphens
    // never leak into parsed ids.
    let runs = fresh_run_dir("snapshot-generator-id");
    let service = test_service(vec![fixture_generators()], runs.clone());
    let id = start_ask_user_and_answer(&service, "brief").await;
    let snapshot = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(snapshot.generator_id.as_str(), "ask-user");
    assert!(
        !snapshot.generator_id.contains('-') || snapshot.generator_id == "ask-user",
        "generator id must not contain UUID fragments"
    );
    let _ = std::fs::remove_dir_all(&runs);
}

/// The operator-facing HTTP snapshot folds the same state-free diagnostic
/// as `qcg runs show`: an open effect plus `effect_unresolved`, without
/// changing the already-journaled terminal result.
#[tokio::test]
async fn snapshot_surfaces_unresolved_effect_diagnostic_from_journal() {
    const MARKER: &str = "qcg has not proved that the effect stopped";

    fn write_terminal_run(runs: &Utf8Path, id: &str, diagnostic: bool) {
        let journal = create_journal(runs, id);
        write_run_started(
            &journal,
            "demo@1.0.0",
            &crate::DIRECT_FIXTURE.root,
            &crate::DIRECT_FIXTURE.sha256,
        );
        journal
            .event(
                "effect_intent",
                json!({"effect": "orphan-instance", "backend": {"unknown": true}}),
            )
            .unwrap();
        journal
            .event("run_finished", json!({"status": "success"}))
            .unwrap();
        if diagnostic {
            journal
                .event(
                    "effect_unresolved",
                    json!({"detail": format!("container effect `orphan-instance`: reconcile failed; {MARKER}; reconcile the external outcome manually")}),
                )
                .unwrap();
        }
        drop(journal);
    }

    let runs = fresh_run_dir("snapshot-unresolved-effect");
    write_terminal_run(&runs, "unresolved", true);
    write_terminal_run(&runs, "clean", false);
    let service = test_service(vec![], runs.clone());

    let snapshot = service
        .snapshot("unresolved".into())
        .await
        .expect("disk-only terminal snapshot should load");
    assert!(snapshot.unresolved_effect, "{snapshot:?}");
    assert_eq!(snapshot.state, RunStatus::Succeeded);
    // The HTTP detail path uses the same assembly with artifact limits.
    let limited = service
        .snapshot_with_limits(
            "unresolved".into(),
            &crate::package::ArtifactZipLimits::default(),
        )
        .await
        .expect("limited snapshot should load");
    assert!(limited.unresolved_effect, "{limited:?}");

    let clean = service
        .snapshot("clean".into())
        .await
        .expect("clean terminal snapshot should load");
    assert!(!clean.unresolved_effect, "{clean:?}");
    assert_eq!(clean.state, RunStatus::Succeeded);

    // The diagnostic is appended, not substituted: the terminal event and
    // its reason stay authoritative and the exact marker stays durable.
    let events = crate::summaries::read_journal_events(&runs.join("unresolved")).unwrap();
    let finished: Vec<_> = events
        .iter()
        .filter(|event| event["t"] == "run_finished")
        .collect();
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["status"], "success");
    assert_eq!(finished[0]["reason"], serde_json::Value::Null);
    let diagnostics: Vec<_> = events
        .iter()
        .filter(|event| event["t"] == "effect_unresolved")
        .collect();
    assert_eq!(diagnostics.len(), 1);
    assert!(
        diagnostics[0]["detail"]
            .as_str()
            .is_some_and(|detail| detail.contains(MARKER)),
        "{diagnostics:?}"
    );
    // A journal produced by the settlement helper itself surfaces the same
    // derived flag: the diagnostic leads the batch and the failed terminal
    // outcome closes it.
    {
        let settled_id = "settled";
        let journal = create_journal(&runs, settled_id);
        write_run_started(
            &journal,
            "demo@1.0.0",
            &crate::DIRECT_FIXTURE.root,
            &crate::DIRECT_FIXTURE.sha256,
        );
        journal
            .event(
                "effect_intent",
                json!({"effect": "orphan-instance", "backend": {"unknown": true}}),
            )
            .unwrap();
        drop(journal);
        crate::run_dirs::settle_unresolved_effect(&runs.join(settled_id)).unwrap();
        let settled = service
            .snapshot(settled_id.into())
            .await
            .expect("settled snapshot should load");
        assert!(settled.unresolved_effect, "{settled:?}");
        assert_eq!(settled.state, RunStatus::Failed);
        let settled_events = crate::summaries::read_journal_events(&runs.join(settled_id)).unwrap();
        assert_eq!(
            settled_events[settled_events.len() - 2]["t"],
            "effect_unresolved"
        );
        assert_eq!(settled_events.last().unwrap()["t"], "run_finished");
    }
    let _ = std::fs::remove_dir_all(&runs);
}

#[tokio::test]
async fn cost_metrics_treat_unmetered_search_as_unpriced() {
    let root = fresh_run_dir("search-priced");
    let service = test_service(vec![], root.clone());
    let contract = llm_contract(
        &root,
        "search-fixture",
        "Search Fixture",
        "input_cost_per_million_usd = 2.0\noutput_cost_per_million_usd = 10.0",
    );
    let journal = create_journal(&root, "search-call");
    write_run_started(
        &journal,
        "search-fixture@0.1.0",
        &contract.root,
        &contract.sha256,
    );
    journal
        .event(
            "llm_call",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "max_tokens": 16,
                "tokens": {"input": 100, "output": 20, "cached_input": 0},
                "cost_microusd": 42,
                "web_search": {"calls": null, "cost_microusd": null}}),
        )
        .unwrap();
    journal
        .event("run_finished", json!({"status": "success"}))
        .unwrap();
    let costs = service
        .run_cost_metrics("search-call".into())
        .await
        .expect("cost metrics should load");
    assert!(!costs.priced, "unmetered hosted search must report risk");

    // Liability-only shape: no billed call at all, only a failed route whose
    // hosted search was not metered. `pricing_covered` returns true early on an
    // empty call list, so the marker in `run_cost_metrics` alone must keep the
    // run unpriced.
    let meta = root.join("search-route-failed").join("meta");
    let journal = create_journal(&root, "search-route-failed");
    write_run_started(
        &journal,
        "search-fixture@0.1.0",
        &contract.root,
        &contract.sha256,
    );
    // A search liability makes the engine write this otherwise observational
    // event durably. The writer keeps that choice internal, so append the
    // durable record here; the next writer event resynchronizes from it.
    let mut line = serde_json::to_vec(&json!({
        "t": "llm_route_failed",
        "seq": 2,
        "ts": "2026-11-02T00:00:00Z",
        "run_id": "search-route-failed",
        "trace_id": api::trace_id_for_run("search-route-failed"),
        "span_id": api::span_id_for_seq(2),
        "parent_span_id": api::span_id_for_scope("search-route-failed", "step:generate"),
        "node": "generate", "provider": "provider", "model": "model",
        "attempt": 1, "kind": {"http_status": 503},
        "web_search": {"calls": null, "cost_microusd": null}
    }))
    .unwrap();
    line.push(b'\n');
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(meta.join("journal.jsonl"))
        .unwrap();
    std::io::Write::write_all(&mut file, &line).unwrap();
    journal
        .event("run_finished", json!({"status": "success"}))
        .unwrap();
    let view = service
        .read_view(root.join("search-route-failed"))
        .await
        .expect("the liability-only run should read");
    assert!(
        view.state.budget.unresolved_search_cost,
        "the route-failure event must mark unresolved hosted-search cost"
    );
    let costs = service
        .run_cost_metrics("search-route-failed".into())
        .await
        .expect("cost metrics should load");
    assert!(
        !costs.priced,
        "a liability-only run with unmetered search must stay unpriced"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn cost_metrics_treat_unresolved_llm_liability_as_unpriced() {
    // Mirrors the CLI `runs costs` liability reporting at the HTTP/service
    // boundary: a priced call plus a durable `llm_cost_unresolved` record,
    // with no unresolved-search liability, must report `priced: false`
    // while the settled amount stays at the priced charge. Without the
    // folded `unresolved_llm_cost` gate the priced call alone would label
    // the subtotal fully priced.
    let root = fresh_run_dir("llm-liability-priced");
    let service = test_service(vec![], root.clone());
    let contract = llm_contract(
        &root,
        "llm-liability-fixture",
        "LLM Liability Fixture",
        "input_cost_per_million_usd = 2.0\noutput_cost_per_million_usd = 10.0",
    );
    let journal = create_journal(&root, "llm-liability");
    write_run_started(
        &journal,
        "llm-liability-fixture@0.1.0",
        &contract.root,
        &contract.sha256,
    );
    journal
        .event(
            "llm_call",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "max_tokens": 16,
                "tokens": {"input": 100, "output": 20, "cached_input": 0},
                "cost_microusd": 42_u64}),
        )
        .unwrap();
    // The liability carries no `web_search` marker, so only the folded
    // `unresolved_llm_cost` flag (never the search one) may degrade `priced`.
    journal
        .event(
            "llm_cost_unresolved",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "tokens": {"input": 10, "output": 5, "cached_input": 0},
                "liability": "actual_cost_unrepresentable"}),
        )
        .unwrap();
    journal
        .event(
            "run_finished",
            json!({"status": "success", "metrics": {
                "llm_calls": 2, "tokens_input": 110, "tokens_output": 25,
                "cost_microusd": 42_u64,
            }}),
        )
        .unwrap();
    drop(journal);
    let view = service
        .read_view(root.join("llm-liability"))
        .await
        .expect("the liability run should read");
    assert!(
        view.state.budget.unresolved_llm_cost,
        "the liability record must mark unresolved LLM cost"
    );
    assert!(
        !view.state.budget.unresolved_search_cost,
        "no search usage is unmetered, so only the LLM liability degrades priced"
    );
    let costs = service
        .run_cost_metrics("llm-liability".into())
        .await
        .expect("cost metrics should load");
    assert!(
        !costs.priced,
        "a durable llm_cost_unresolved liability must keep HTTP cost metrics unpriced"
    );
    assert_eq!(
        costs.metrics.as_ref().map(|metrics| metrics.cost_microusd),
        Some(42),
        "the liability settles no dollars: the settled amount is unchanged"
    );
    assert_eq!(costs.known_cost_microusd, 42);
    assert_eq!(costs.cost_usd, Some(42_f64 / 1_000_000.0));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn cost_metrics_flag_unreported_or_unpriced_failed_usage() {
    let root = fresh_run_dir("failed-usage-inexact");
    let service = test_service(vec![], root.clone());
    let contract = llm_contract(
        &root,
        "failed-usage-fixture",
        "Failed Usage Fixture",
        "input_cost_per_million_usd = 2.0\noutput_cost_per_million_usd = 10.0",
    );
    for (id, extra) in [
        (
            "unreported",
            json!({
                "inference": {"operation": "chat", "started_at": "2026-11-02T00:00:00Z", "duration_ns": 3},
                "cost_estimated": true
            }),
        ),
        (
            "unpriced",
            json!({"tokens": {"input": 100, "output": 20, "cached_input": 0}}),
        ),
    ] {
        let journal = create_journal(&root, id);
        write_run_started(
            &journal,
            "failed-usage-fixture@0.1.0",
            &contract.root,
            &contract.sha256,
        );
        if id == "unreported" {
            journal
                .durable_event(
                    "llm_route_failed",
                    json!({"node": "generate", "provider": "provider", "model": "model",
                        "attempt": 1, "kind": "network", "retry_decisions": [],
                        "tokens": {"input": 100, "output": 20, "cached_input": 0},
                        "cost_microusd": 0_u64}),
                )
                .unwrap();
        }
        let mut route = json!({
            "node": "generate", "provider": "provider", "model": "model",
            "attempt": 2, "kind": "network", "retry_decisions": []
        });
        for (key, value) in extra.as_object().unwrap() {
            route[key] = value.clone();
        }
        journal.durable_event("llm_route_failed", route).unwrap();
        journal
            .event("run_finished", json!({"status": "success"}))
            .unwrap();

        let costs = service
            .run_cost_metrics(id.into())
            .await
            .expect("cost metrics should load");
        assert!(!costs.priced, "{id} usage must not look like exact zero");
        assert_eq!(
            costs.metrics.as_ref().map(|metrics| metrics.cost_microusd),
            Some(0),
            "unknown/unpriced charges do not invent a dollar amount"
        );
    }

    let no_rate_contract = llm_contract(
        &root.join("no-rate"),
        "failed-usage-no-rate",
        "Failed Usage Without Rates",
        "",
    );
    let journal = create_journal(&root, "zero-unpriced");
    write_run_started(
        &journal,
        "failed-usage-no-rate@0.1.0",
        &no_rate_contract.root,
        &no_rate_contract.sha256,
    );
    journal
        .durable_event(
            "llm_route_failed",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "attempt": 1, "kind": "network", "retry_decisions": [],
                "tokens": {"input": 100, "output": 20, "cached_input": 0},
                "cost_microusd": 0_u64}),
        )
        .unwrap();
    journal
        .event("run_finished", json!({"status": "success"}))
        .unwrap();
    let costs = service
        .run_cost_metrics("zero-unpriced".into())
        .await
        .expect("cost metrics should load");
    assert!(
        !costs.priced,
        "a zero-priced failed route without contract rates is unpriced"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn cost_metrics_treat_conservative_cache_settlement_as_estimate() {
    // The gateway settles an omitted cache split at the dearest candidate
    // rate: the journaled figure is exact-or-higher, never an exact
    // metering. `run_cost_metrics.priced` reuses the not-exact signal; an
    // explicit-zero settlement with the same counters stays priced.
    let root = fresh_run_dir("cache-estimate-priced");
    let service = test_service(vec![], root.clone());
    let contract = llm_contract(
        &root,
        "cache-fixture",
        "Cache Fixture",
        "input_cost_per_million_usd = 1.0\noutput_cost_per_million_usd = 0.0\ncache_read_input_cost_per_million_usd = 1.0\ncache_creation_input_cost_per_million_usd = 2.0",
    );
    for (id, estimated) in [("cache-estimated", true), ("cache-exact", false)] {
        let journal = create_journal(&root, id);
        write_run_started(
            &journal,
            "cache-fixture@0.1.0",
            &contract.root,
            &contract.sha256,
        );
        let call = |input: u64, output: u64, cost: u64| {
            json!({"node": "generate", "provider": "provider", "model": "model",
                "max_tokens": 16,
                "tokens": {"input": input, "output": output, "cached_input": 0, "cache_creation_input": 0},
                "cost_microusd": cost})
        };
        // A known free output on this model cannot mask a later estimate.
        journal.event("llm_call", call(0, 1, 0)).unwrap();
        let settled = if estimated { 200 } else { 100 };
        let mut call = call(100, 0, settled);
        if estimated {
            call["tokens"]["cache_creation_input_omitted"] = json!(true);
            call["cost_estimated"] = json!(true);
        }
        journal.event("llm_call", call).unwrap();
        // Terminal metrics are what the writer embeds from the folded
        // budget: the conservative figure, exactly as a live run settles it.
        journal
            .event(
                "run_finished",
                json!({"status": "success", "metrics": {
                    "llm_calls": 2, "tokens_output": 1, "tokens_input": 100, "cost_microusd": settled,
                }}),
            )
            .unwrap();
        drop(journal);
        let costs = service
            .run_cost_metrics(id.into())
            .await
            .expect("cost metrics should load");
        assert_eq!(
            costs.priced, !estimated,
            "estimated settlements degrade priced, exact ones do not"
        );
        assert_eq!(
            costs.metrics.as_ref().map(|metrics| metrics.cost_microusd),
            Some(settled),
            "the conservative figure is what the metrics carry"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}
