use camino::Utf8PathBuf;
use engine::JournalWriter;
use serde_json::{Value, json};
use std::process::{Command, Output};

const REFERENCE: &str = "reference";
const CANDIDATE: &str = "candidate";
const INPUT: &str = "RAW_INPUT_SENTINEL";
const OUTPUT: &str = "RAW_OUTPUT_SENTINEL";
const ERROR: &str = "RAW_ERROR_SENTINEL";
const ARG: &str = "RAW_TOOL_ARGUMENT_SENTINEL";
const RESULT: &str = "RAW_TOOL_RESULT_SENTINEL";
const ANSWER: &str = "RAW_ANSWER_SENTINEL";
const QUESTION: &str = "RAW_QUESTION_SENTINEL";
const PRIVATE: &str = "PRIVATE_CONTINUATION_SENTINEL";

type Event = (&'static str, Value);

struct Runs(Utf8PathBuf);

impl Runs {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("qcg-compare-{}", uuid::Uuid::now_v7()));
        Self(Utf8PathBuf::from_path_buf(root).unwrap())
    }

    fn seed(&self, id: &str, mut identity: Value, events: &[Event], terminal: Option<&str>) {
        let meta = self.0.join(id).join("meta");
        std::fs::create_dir_all(&meta).unwrap();
        if identity["package_sha256"].is_string() {
            let package = self.0.join(id).join("generator-package");
            std::fs::create_dir(&package).unwrap();
            service::package::copy_dir_all(
                camino::Utf8Path::new(identity["generator_path"].as_str().unwrap()),
                &package,
                &Default::default(),
            )
            .unwrap();
        }
        let journal = JournalWriter::create(&meta.join("journal.jsonl"), id, false, None).unwrap();
        // Real service journals can have a queued identity before resources are resolved.
        journal.event("run_queued", &identity).unwrap();
        identity["step_budget_baseline"] = serde_json::json!(api::StepBudgetBaseline::INITIAL);
        journal.event("run_started", &identity).unwrap();
        for (kind, data) in events {
            journal.event(kind, data).unwrap();
        }
        if let Some(status) = terminal {
            journal
                .event("run_finished", json!({"status": status, "metrics": {}}))
                .unwrap();
        }
    }

    fn seed_recovery_error(&self, id: &str, identity: Value) {
        self.seed(id, identity, &[], None);
        engine::JournalWriter::append_single_event(
            &self.0.join(id).join("meta/journal.jsonl"),
            id,
            "run_error",
            json!({"error": "recovery stopped"}),
            engine::JournalLimits::default(),
            None,
        )
        .unwrap();
    }

    fn append(&self, id: &str, kind: &str, data: Value) {
        let path = self.0.join(id).join("meta/journal.jsonl");
        let journal = JournalWriter::create(&path, id, false, None).unwrap();
        journal.event(kind, data).unwrap();
    }

    fn compare(&self, candidate: &str, json_output: bool) -> Output {
        self.run_compare("compare", &[candidate], false, json_output)
    }

    fn compare_set(&self, candidates: &[&str], json_output: bool) -> Output {
        self.run_compare("compare-set", candidates, false, json_output)
    }

    fn run_compare(
        &self,
        command: &str,
        candidates: &[&str],
        allow_variant: bool,
        json_output: bool,
    ) -> Output {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_qcg"));
        cmd.args(["runs", command, REFERENCE])
            .args(candidates)
            .arg("--runs-dir")
            .arg(&self.0)
            // Neither comparison needs provider configuration or a store census.
            .env("PROVIDERS", self.0.join("nonexistent.toml"))
            .env("MAX_DIRECTORY_SCAN_ENTRIES", "1");
        if allow_variant {
            cmd.arg("--allow-variant");
        }
        if json_output {
            cmd.arg("--json");
        }
        cmd.output().unwrap()
    }

    fn report(&self, candidate: &str) -> Value {
        serde_json::from_str(&safe_report(self.compare(candidate, true))).unwrap()
    }
}

impl Drop for Runs {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn identity() -> Value {
    package_identity(&service::DIRECT_FIXTURE)
}

fn package_identity(contract: &contract::Contract) -> Value {
    json!({
        "generator": "demo@1.0.0",
        "generator_path": contract.root,
        "contract_sha256": contract.sha256,
        "package_sha256": service::package::package_identity_sha256(&contract.root, &Default::default()).unwrap(),
        "inputs": {"source": INPUT},
        "answers": {"preset": ANSWER},
        "confirmations": {"preset": true},
        "schema_version": api::JOURNAL_SCHEMA_VERSION,
        "elapsed_budget_mode": "wall_clock",
    })
}

fn safe_report(output: Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    for sentinel in [INPUT, OUTPUT, ERROR, ARG, RESULT, ANSWER, QUESTION, PRIVATE] {
        assert!(
            !stdout.contains(sentinel) && !stderr.contains(sentinel),
            "leaked {sentinel}"
        );
    }
    stdout
}

fn started(node: &str, attempt: u32) -> Event {
    (
        "step_started",
        json!({"node": node, "type": "test", "attempt": attempt}),
    )
}

fn finished(node: &str, output: &str) -> Event {
    (
        "step_finished",
        json!({"node": node, "status": "success", "output": output}),
    )
}

fn tool(duration: u64, id: &str, result: &str) -> Event {
    (
        "tool_call",
        json!({"node": "z-first", "tool": "demo", "id": id,
        "status": "failed", "phase": "completed", "duration_ms": duration,
        "error": {"code": "execution_failed", "message": ERROR},
        "arguments": {"arg": ARG}, "result": result, "sources": [], "truncated": false}),
    )
}

fn llm_with_accounting(duration: u64, input_tokens: u64, cost: u64) -> Event {
    (
        "llm_call",
        json!({"node": "z-first", "provider": "demo", "model": "test",
        "max_tokens": 100, "tokens": {"input": input_tokens, "output": 1, "cached_input": 0, "cache_creation_input": 0}, "cost_microusd": cost,
        "inference": {"operation": "chat", "started_at": "2026-01-01T00:00:00Z",
            "duration_ns": duration}}),
    )
}

#[test]
fn reports_accounting_separately_from_identical_behavior() {
    let runs = Runs::new();
    for (id, duration, input_tokens, cost) in [(REFERENCE, 1, 10, 50), (CANDIDATE, 20, 50, 10)] {
        runs.seed(
            id,
            identity(),
            &[
                started("z-first", 1),
                tool(duration, id, RESULT),
                llm_with_accounting(duration, input_tokens, cost),
                finished("z-first", OUTPUT),
                (
                    "user_answered",
                    json!({"question_id": "question", "values": {"answer": ANSWER},
                "queued_at": format!("2026-01-01T00:00:{duration:02}Z")}),
                ),
            ],
            Some("success"),
        );
    }
    let before = std::fs::read(runs.0.join(REFERENCE).join("meta/journal.jsonl")).unwrap();
    let output = safe_report(runs.compare(CANDIDATE, true));
    assert_eq!(output, safe_report(runs.compare(CANDIDATE, true)));
    let report: Value = serde_json::from_str(&output).unwrap();
    assert_eq!(report["comparable"], true);
    assert!(report["first_divergence"].is_null());
    assert_eq!(
        report["metrics"]["tokens_input"],
        json!({"reference": 10, "candidate": 50,
            "delta": {"direction": "increase", "magnitude": 40}})
    );
    assert_eq!(
        report["metrics"]["cost_microusd"],
        json!({"reference": 50, "candidate": 10,
            "delta": {"direction": "decrease", "magnitude": 40}})
    );
    assert_eq!(
        report["metrics"]["tokens_output"]["delta"],
        json!({"direction": "unchanged"})
    );
    let text = safe_report(runs.compare(CANDIDATE, false));
    assert!(text.contains("Observed step behavior matches"));
    assert!(text.contains("tokens_input: 10 -> 50 (delta +40)"));
    assert!(text.contains("cost_microusd: 50 -> 10 (delta -40)"));
    assert_eq!(
        std::fs::read(runs.0.join(REFERENCE).join("meta/journal.jsonl")).unwrap(),
        before
    );
}

#[test]
fn absent_terminal_metrics_stay_unavailable_in_pairwise_and_cohort_reports() {
    let runs = Runs::new();
    runs.seed(REFERENCE, identity(), &[], Some("success"));
    runs.seed(CANDIDATE, identity(), &[], None);
    let journal = runs.0.join(CANDIDATE).join("meta/journal.jsonl");
    JournalWriter::append_single_event(
        &journal,
        CANDIDATE,
        "run_finished",
        json!({"status": "success"}),
        engine::JournalLimits::default(),
        None,
    )
    .unwrap();
    let terminal = std::fs::read_to_string(&journal)
        .unwrap()
        .lines()
        .last()
        .unwrap()
        .to_owned();
    assert!(terminal.contains("\"t\":\"run_finished\""));
    assert!(!terminal.contains("\"metrics\""));
    runs.seed_recovery_error("recovery-error", identity());

    let pairwise = runs.report(CANDIDATE);
    assert_eq!(pairwise["comparable"], true);
    assert_eq!(pairwise["candidate"]["status"], "success");
    assert_eq!(pairwise.get("metrics"), Some(&Value::Null));

    let cohort: Value = serde_json::from_str(&safe_report(
        runs.compare_set(&[CANDIDATE, "recovery-error"], true),
    ))
    .unwrap();
    let rows = cohort["candidates"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    for (row, status) in rows.iter().zip(["success", "failed"]) {
        assert_eq!(row["comparable"], true);
        assert_eq!(row["candidate"]["status"], status);
        assert_eq!(row.get("metrics"), Some(&Value::Null));
    }
}

#[test]
fn reports_earliest_observation_and_payload_change_without_values() {
    let runs = Runs::new();
    for (id, result, status) in [
        (REFERENCE, RESULT, "success"),
        (CANDIDATE, "other", "failed"),
    ] {
        runs.seed(
            id,
            identity(),
            &[
                started("z-first", 1),
                tool(1, id, result),
                finished("z-first", OUTPUT),
                // The lexically first node executes last. Its output is not displayed.
                started("a-last", 1),
                finished("a-last", result),
                (
                    "mcp_continuation_consumed",
                    json!({"node": "z-first", "ignored": PRIVATE}),
                ),
            ],
            Some(status),
        );
    }
    let report = runs.report(CANDIDATE);
    assert_eq!(report["comparable"], true);
    let first = &report["first_divergence"];
    assert_eq!(first["kind"], "node_observation");
    assert_eq!(first["node"], "z-first");
    assert_eq!(first["observation"], 2);
    assert_eq!(first["payload_changed"], true);
    for side in ["reference", "candidate"] {
        assert_eq!(
            first[side],
            json!({"kind": "tool_call", "status": "failed"})
        );
    }
    assert_eq!(report["later_divergences"], 1);
    let text = safe_report(runs.compare(CANDIDATE, false));
    assert!(
        text.contains("First divergence at node \"z-first\", observation 2")
            && text.contains("Payload changed (values redacted)")
    );
    assert!(text.contains("Later divergences: 1") && !text.contains("a-last"));
}

#[test]
fn compares_variants_only_with_opt_in_and_redacts_the_report() {
    let runs = Runs::new();
    let pins = ["0137", "9126"];
    let path = service::DIRECT_FIXTURE.root.with_file_name("ask-user");
    let mut variant = package_identity(&contract::Contract::load(&path).unwrap());
    variant["generator"] = json!("demo@2.0.0");
    let mut other_task = variant.clone();
    other_task["inputs"]["source"] = json!(PRIVATE);
    for (id, start, pin) in [
        (REFERENCE, identity(), pins[0]),
        (CANDIDATE, variant, pins[1]),
        ("exact", identity(), pins[1]),
        ("other-task", other_task, pins[1]),
    ] {
        runs.seed(
            id,
            start,
            &[
                finished("pin", pin),
                (
                    "mcp_continuation_consumed",
                    json!({"node": "pin", "ignored": PRIVATE}),
                ),
            ],
            Some("success"),
        );
    }
    let identity_differences = json!([
        "Generator identities differ.",
        "Contract identities differ.",
        "Package identities differ.",
    ]);
    let ids = ["other-task", CANDIDATE, "exact"];
    let hex_digest = regex::Regex::new(r"[[:xdigit:]]{64}").unwrap();
    for (command, candidates, cohort) in [
        ("compare", &[CANDIDATE][..], false),
        ("compare-set", &ids[..], true),
    ] {
        let candidate_path = if cohort { "/candidates/0" } else { "" };
        let strict: Value = serde_json::from_str(&safe_report(
            runs.run_compare(command, candidates, false, true),
        ))
        .unwrap();
        let strict_row = strict.pointer(candidate_path).unwrap();
        assert_eq!(strict_row["comparable"], false);
        assert_eq!(strict_row["reasons"], identity_differences);
        assert!(strict_row.get("variant_reasons").is_none());
        assert!(strict_row["first_divergence"].is_null());
        assert!(strict_row["metrics"].is_null());

        for json_output in [true, false] {
            let output = runs.run_compare(command, candidates, true, json_output);
            let stderr = String::from_utf8(output.stderr.clone()).unwrap();
            let stdout = safe_report(output);
            for stream in [&stdout, &stderr] {
                assert!(!hex_digest.is_match(stream), "leaked a hash or fingerprint");
                for hidden in pins
                    .into_iter()
                    .chain([path.as_str(), "demo@2.0.0", runs.0.as_str()])
                {
                    assert!(!stream.contains(hidden), "leaked {hidden}");
                }
            }
            if json_output {
                let report: Value = serde_json::from_str(&stdout).unwrap();
                let row = report.pointer(candidate_path).unwrap();
                assert_eq!(row["comparable"], true);
                assert_eq!(row["reasons"], json!([]));
                assert_eq!(row["variant_reasons"], identity_differences);
                assert!(row["metrics"].is_object());
                assert_eq!(
                    row["first_divergence"],
                    json!({"kind": "node_observation", "node": "pin", "observation": 1,
                        "payload_changed": true,
                        "reference": {"kind": "step_finished", "status": "success"},
                        "candidate": {"kind": "step_finished", "status": "success"}})
                );
                if cohort {
                    assert_eq!(strict["patterns"][0]["count"], 1);
                    assert_eq!(report["patterns"].as_array().unwrap().len(), 1);
                    assert_eq!(report["patterns"][0]["count"], 2);
                    assert!(report["candidates"][1].get("variant_reasons").is_none());
                    let blocked = &report["candidates"][2];
                    assert_incomparable(blocked, "Recorded inputs differ.");
                    assert_eq!(blocked["variant_reasons"], identity_differences);
                }
            } else {
                assert!(stdout.contains("Variant identity differences (--allow-variant):"));
                assert!(stdout.contains("Package identities differ."));
                assert!(stdout.contains("Payload changed (values redacted)"));
                assert!(stdout.contains("Run metrics (reference -> candidate):"));
            }
        }
    }
}

#[test]
fn lifecycle_kind_divergence_does_not_claim_payload_change() {
    let runs = Runs::new();
    runs.seed(
        REFERENCE,
        identity(),
        &[started("write", 1)],
        Some("success"),
    );
    runs.seed(
        CANDIDATE,
        identity(),
        &[finished("write", OUTPUT)],
        Some("success"),
    );

    for (output, cohort) in [
        (runs.compare(CANDIDATE, true), false),
        (runs.compare_set(&[CANDIDATE], true), true),
    ] {
        let stdout = safe_report(output);
        let report: Value = serde_json::from_str(&stdout).unwrap();
        let row = if cohort {
            &report["candidates"][0]
        } else {
            &report
        };
        let first = &row["first_divergence"];
        assert_eq!(row["comparable"], true);
        assert_eq!(first["node"], "write");
        assert_eq!(first["observation"], 1);
        assert_eq!(first["payload_changed"], false);
        assert_eq!(first["reference"]["kind"], "step_started");
        assert_eq!(first["candidate"]["kind"], "step_finished");
    }
    for output in [
        runs.compare(CANDIDATE, false),
        runs.compare_set(&[CANDIDATE], false),
    ] {
        assert!(!safe_report(output).contains("Payload changed"));
    }
}

#[test]
fn reports_no_payload_change_when_payloads_match_or_one_is_absent() {
    let runs = Runs::new();
    runs.seed(
        REFERENCE,
        identity(),
        &[finished("write", OUTPUT)],
        Some("success"),
    );
    let mut same_payload = finished("write", OUTPUT);
    same_payload.1["status"] = json!("failed");
    let no_payload = (
        "step_replayed",
        json!({"node": "write", "status": "success"}),
    );
    for (id, events) in [
        ("same-payload", [same_payload].as_slice()),
        ("no-payload", [no_payload].as_slice()),
        ("no-observation", &[]),
    ] {
        runs.seed(id, identity(), events, Some("success"));
        assert_eq!(
            runs.report(id)["first_divergence"]["payload_changed"],
            false
        );
        assert!(!safe_report(runs.compare(id, false)).contains("Payload changed"));
    }
}

#[test]
fn detects_question_changes_without_printing_question_text() {
    let runs = Runs::new();
    let question = |title: &str| {
        let mut event = finished("ask", "same output");
        event.1["question"] = json!({"id": "question", "title": title, "fields": []});
        event
    };
    runs.seed(REFERENCE, identity(), &[question(QUESTION)], Some("failed"));
    runs.seed(
        CANDIDATE,
        identity(),
        &[question("a different prompt")],
        Some("failed"),
    );
    let report = runs.report(CANDIDATE);
    assert_eq!(report["first_divergence"]["node"], "ask");
    assert_eq!(
        report["first_divergence"]["reference"]["kind"],
        "step_finished"
    );
    assert_eq!(report["first_divergence"]["payload_changed"], true);
}

#[test]
fn aligns_retries_within_each_foreach_iteration_despite_parallel_interleaving() {
    let runs = Runs::new();
    let marker = |index| ("foreach_iteration", json!({"node": "each", "index": index}));
    let retry = |error: &str| {
        (
            "step_retry",
            json!({"node": "each[2]/write", "error": error,
        "attempt": 2, "max_attempts": 3}),
        )
    };
    let left = "each[2]/write";
    let right = "each[10]/write";
    runs.seed(
        REFERENCE,
        identity(),
        &[
            marker(2),
            started(left, 1),
            marker(10),
            started(right, 1),
            retry(ERROR),
            finished(right, "right"),
            started(left, 2),
            finished(left, "left"),
        ],
        Some("success"),
    );
    for (id, error) in [(CANDIDATE, ERROR), ("different-retry", "different")] {
        runs.seed(
            id,
            identity(),
            &[
                marker(10),
                started(right, 1),
                marker(2),
                started(left, 1),
                finished(right, "right"),
                retry(error),
                started(left, 2),
                finished(left, "left"),
            ],
            Some("success"),
        );
    }
    assert!(runs.report(CANDIDATE)["first_divergence"].is_null());
    let report = runs.report("different-retry");
    let first = &report["first_divergence"];
    assert_eq!(first["node"], left);
    assert_eq!(first["reference"]["kind"], "step_retry");
    assert_eq!(first["reference"]["attempt"], 2);
    assert_eq!(report["later_divergences"], 0);
}

#[test]
fn refuses_to_compare_different_or_unknown_task_contexts() {
    let runs = Runs::new();
    let resource = |sha: &str| {
        (
            "resource",
            json!({"name": "resource", "type": "file",
        "source": {"kind": "path", "path": "relative"}, "sha256": sha, "bytes": 3,
        "cache": "local", "trust": "trusted", "llm_visible": false}),
        )
    };
    let answer = |value: &str| {
        (
            "user_answered",
            json!({"question_id": "prompt", "values": {"answer": value}}),
        )
    };
    let confirmation = |approved| {
        (
            "user_confirmed",
            json!({"confirmation_id": "prompt", "approved": approved}),
        )
    };
    let responses = [resource("matching"), answer(ANSWER), confirmation(true)];
    runs.seed(REFERENCE, identity(), &responses, Some("success"));
    let variant_report = |id: &str| {
        serde_json::from_str::<Value>(&safe_report(runs.run_compare("compare", &[id], true, true)))
            .unwrap()
    };
    for (index, (key, value, strict_reason, variant_reason)) in [
        (
            "package_sha256",
            Value::Null,
            "Package identity is unknown (missing SHA-256).",
            "Package identity is unknown (missing SHA-256).",
        ),
        (
            "inputs",
            json!({"source": "other"}),
            "Recorded inputs differ.",
            "Recorded inputs differ.",
        ),
        (
            "answers",
            json!({"preset": "other"}),
            "Initial answers differ.",
            "Initial answers differ.",
        ),
        (
            "confirmations",
            json!({"preset": false}),
            "Initial confirmations differ.",
            "Initial confirmations differ.",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("context-{index}");
        let mut start = identity();
        if value.is_null() {
            start.as_object_mut().unwrap().remove(key);
        } else {
            start[key] = value;
        }
        runs.seed(&id, start, &responses, Some("failed"));
        assert_incomparable(&runs.report(&id), strict_reason);
        assert_incomparable(&variant_report(&id), variant_reason);
    }
    for (index, event, reason) in [
        (0, resource("different"), "Recorded resource pins differ."),
        (1, answer("different"), "Recorded user answers differ."),
        (
            2,
            confirmation(false),
            "Recorded user confirmations differ.",
        ),
    ] {
        let id = format!("response-{index}");
        let mut events = responses.clone();
        events[index] = event;
        runs.seed(&id, identity(), &events, Some("failed"));
        assert_incomparable(&runs.report(&id), reason);
        assert_incomparable(&variant_report(&id), reason);
    }
    let mut patched = responses.to_vec();
    patched.push(("state_patched", json!({"inputs": {"source": PRIVATE}})));
    runs.seed("patched", identity(), &patched, Some("success"));
    assert_incomparable(
        &variant_report("patched"),
        "Patched task state cannot be compared.",
    );

    let text = safe_report(runs.compare("response-1", false));
    assert!(text.contains("incomparable") && text.contains("Recorded user answers differ."));
}

#[test]
fn refuses_equal_invalid_package_identities() {
    let mut digests = vec![String::new(), "not-a-sha256".to_owned()];
    let mut mismatch = identity()["package_sha256"].as_str().unwrap().to_owned();
    let replacement = if mismatch.starts_with('0') { "1" } else { "0" };
    mismatch.replace_range(0..1, replacement);
    digests.push(mismatch);

    for digest in digests {
        let runs = Runs::new();
        let mut invalid = identity();
        invalid["package_sha256"] = json!(digest);
        for id in [REFERENCE, CANDIDATE] {
            runs.seed(id, invalid.clone(), &[], Some("failed"));
        }
        // The pinned package must verify before either comparison can read the journal.
        for command in ["compare", "compare-set"] {
            for allow_variant in [false, true] {
                let output = runs.run_compare(command, &[CANDIDATE], allow_variant, true);
                assert!(!output.status.success());
                assert!(output.stdout.is_empty());
                assert!(
                    String::from_utf8_lossy(&output.stderr)
                        .contains("cannot read reference run journal")
                );
            }
        }
    }
}

fn assert_incomparable(report: &Value, reason: &str) {
    assert_eq!(report["comparable"], false);
    assert_eq!(report["reasons"], json!([reason]));
    assert!(report["metrics"].is_null());
    assert!(report["first_divergence"].is_null());
    assert_eq!(report["later_divergences"], 0);
}

#[test]
fn preserves_unresolved_external_effect_warning_in_the_comparison_report() {
    let runs = Runs::new();
    for id in [REFERENCE, CANDIDATE] {
        runs.seed(
            id,
            identity(),
            &[(
                "effect_intent",
                json!({"effect": "external", "backend": {"unknown": true}}),
            )],
            Some("success"),
        );
        runs.append(id, "effect_unresolved", json!({"detail": PRIVATE}));
    }
    let report = runs.report(CANDIDATE);
    assert_eq!(report["comparable"], true);
    assert_eq!(report["reference"]["unresolved_effect"], true);
    assert_eq!(report["candidate"]["unresolved_effect"], true);
    let text = safe_report(runs.compare(CANDIDATE, false));
    assert!(text.contains("qcg has not proved that the effect stopped"));
}

#[test]
fn falls_back_to_run_status_and_rejects_an_unsettled_direct_run_without_writing() {
    let runs = Runs::new();
    runs.seed(REFERENCE, identity(), &[], Some("success"));
    runs.seed(CANDIDATE, identity(), &[], Some("failed"));
    let report = runs.report(CANDIDATE);
    assert_eq!(
        report["first_divergence"],
        json!({"kind": "run_status", "reference": "success", "candidate": "failed"})
    );
    assert_eq!(report["later_divergences"], 0);
    let direct_id = format!("direct-{}", "d".repeat(64));
    let mut direct = identity();
    direct["package_sha256"] = Value::Null;
    runs.seed(&direct_id, direct, &[], None);
    let lock = runs.0.join(&direct_id).join("meta/execution.lock");
    assert!(!lock.exists());
    let output = runs.compare(&direct_id, true);
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("must be terminal"));
    assert!(!lock.exists());
}

#[test]
fn cohort_counts_only_first_divergences_in_stable_order() {
    let runs = Runs::new();
    // Journal order is z-first then a-last, even though pattern order is alphabetical.
    let events = |result, output| [tool(1, "call", result), finished("a-last", output)];
    runs.seed(
        REFERENCE,
        identity(),
        &events(RESULT, OUTPUT),
        Some("success"),
    );
    let mut different = identity();
    different["inputs"]["source"] = json!(PRIVATE);
    for (id, start, result, output, status) in [
        (
            "b-repeat",
            identity(),
            "different result",
            "different output",
            "success",
        ),
        ("e-repeat", identity(), "another result", OUTPUT, "success"),
        (
            "f-output",
            identity(),
            RESULT,
            "different output",
            "success",
        ),
        ("c-status", identity(), RESULT, OUTPUT, "failed"),
        ("a-match", identity(), RESULT, OUTPUT, "success"),
        (
            "d-incompatible",
            different,
            "another result",
            OUTPUT,
            "failed",
        ),
    ] {
        runs.seed(id, start, &events(result, output), Some(status));
    }
    // A different observation status at the same node is a separate group.
    let mut changed = events(RESULT, OUTPUT);
    changed[0].1["status"] = json!("succeeded");
    runs.seed("g-tool-status", identity(), &changed, Some("success"));
    runs.seed("h-missing", identity(), &[], Some("success"));

    let ids = [
        "e-repeat",
        "d-incompatible",
        "f-output",
        "b-repeat",
        "c-status",
        "a-match",
        "h-missing",
        "g-tool-status",
    ];
    let mut sorted_ids = ids;
    sorted_ids.sort_unstable();
    let json = safe_report(runs.compare_set(&ids, true));
    assert_eq!(json, safe_report(runs.compare_set(&sorted_ids, true)));
    let text = safe_report(runs.compare_set(&ids, false));
    assert_eq!(text, safe_report(runs.compare_set(&sorted_ids, false)));
    assert!(text.contains("Runs are incomparable:\n  - Recorded inputs differ."));
    assert!(text.contains("First divergence patterns (candidate count):"));

    let report: Value = serde_json::from_str(&json).unwrap();
    assert_eq!(report["reference"]["run_id"], REFERENCE);
    let rows = report["candidates"].as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row["candidate"]["run_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        sorted_ids
    );
    assert!(rows[0]["first_divergence"].is_null());
    assert_eq!(rows[0]["comparable"], true);
    assert_eq!(
        rows[0]["metrics"]["cost_microusd"]["delta"],
        json!({"direction": "unchanged"})
    );
    assert_eq!(rows[1]["first_divergence"]["node"], "z-first");
    assert_eq!(rows[1]["later_divergences"], 1);
    assert_incomparable(&rows[3], "Recorded inputs differ.");

    let step = json!({"kind": "step_finished", "status": "success"});
    let failed = json!({"kind": "tool_call", "status": "failed"});
    assert_eq!(
        report["patterns"],
        json!([
            {"kind": "node_observation", "node": "a-last", "reference": step, "candidate": step, "count": 1},
            {"kind": "node_observation", "node": "z-first", "reference": failed, "candidate": null, "count": 1},
            {"kind": "node_observation", "node": "z-first", "reference": failed, "candidate": failed, "count": 2},
            {"kind": "node_observation", "node": "z-first", "reference": failed, "candidate": {"kind": "tool_call", "status": "succeeded"}, "count": 1},
            {"kind": "run_status", "reference": "success", "candidate": "failed", "count": 1},
        ])
    );
}

#[test]
fn cohort_rejects_invalid_members_without_partial_output_or_writes() {
    let runs = Runs::new();
    for id in [REFERENCE, CANDIDATE, "unreadable"] {
        runs.seed(id, identity(), &[], Some("success"));
    }
    let meta = |id| runs.0.join(id).join("meta");
    std::fs::write(
        meta("unreadable").join("journal.jsonl"),
        format!("{PRIVATE}\n"),
    )
    .unwrap();
    let direct = format!("direct-{}", "d".repeat(64));
    let mut admission = identity();
    admission["package_sha256"] = Value::Null;
    runs.seed(&direct, admission, &[], None);
    // Even when the merged audit view shows settlement, durable nonterminal state
    // must not trigger an execution-lock probe.
    let path = meta(CANDIDATE).join("journal.jsonl");
    let journal = std::fs::read_to_string(&path).unwrap();
    let mut terminal: Value = serde_json::from_str(journal.lines().last().unwrap()).unwrap();
    terminal["run_id"] = json!(&direct);
    std::fs::write(meta(&direct).join("audit.jsonl"), format!("{terminal}\n")).unwrap();
    for (ids, error) in [
        (&[][..], "CANDIDATE_ID"),
        (&[CANDIDATE, CANDIDATE][..], "repeated run ID \"candidate\""),
        (&[REFERENCE][..], "repeated run ID \"reference\""),
        (
            &[CANDIDATE, "missing"][..],
            "cannot resolve candidate run \"missing\"",
        ),
        (
            &[CANDIDATE, "unreadable"][..],
            "cannot read candidate run journal for \"unreadable\"",
        ),
        (&[CANDIDATE, direct.as_str()][..], "must be terminal"),
    ] {
        let output = runs.compare_set(ids, false);
        assert!(!output.status.success(), "accepted {ids:?}");
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(error), "{ids:?}: {stderr}");
        assert!(!stderr.contains(PRIVATE));
    }
    assert_eq!(std::fs::read_to_string(&path).unwrap(), journal);
    assert!(!meta(&direct).join("execution.lock").exists());
}
