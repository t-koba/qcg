use camino::Utf8PathBuf;
use serde_json::{Value, json};
use std::process::Command;

fn write_cost_run(
    root: &Utf8PathBuf,
    name: &str,
    cost_microusd: u64,
    contract: &contract::Contract,
    search: bool,
    route_failed: bool,
) -> Utf8PathBuf {
    let runs = root.join("runs");
    let meta = runs.join(name).join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    let journal =
        engine::JournalWriter::create(&meta.join("journal.jsonl"), name, false, None).unwrap();
    journal
        .event(
            "run_started",
            json!({"generator": "demo@1.0.0", "generator_path": contract.root,
                "contract_sha256": contract.sha256, "inputs": {}, "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": "wall_clock", "retention_days": 10}),
        )
        .unwrap();
    let mut call = json!({"node": "generate", "provider": "provider", "model": "model",
        "seed": 1_u64, "max_tokens": 16,
        "tokens": {"input": 100, "output": 20, "cached_input": 0},
        "cost_microusd": cost_microusd});
    if search {
        call["web_search"] = json!({"calls": null, "cost_microusd": null});
    }
    journal.event("llm_call", call).unwrap();
    if route_failed {
        journal
            .event(
                "llm_route_failed",
                json!({"provider": "provider", "model": "model", "attempt": 1,
                    "kind": "network",
                    "web_search": {"calls": null, "cost_microusd": null}}),
            )
            .unwrap();
    }
    journal
        .event("run_finished", json!({"status": "success"}))
        .unwrap();
    drop(journal);
    runs
}

fn write_terminal_cost_run(root: &Utf8PathBuf, name: &str, terminal_kind: &str) -> Utf8PathBuf {
    let runs = root.join("runs");
    let meta = runs.join(name).join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    let journal =
        engine::JournalWriter::create(&meta.join("journal.jsonl"), name, false, None).unwrap();
    journal
        .event(
            "run_started",
            json!({"generator": "demo@1.0.0", "generator_path": service::DIRECT_FIXTURE.root,
                "contract_sha256": service::DIRECT_FIXTURE.sha256, "inputs": {}, "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": "wall_clock", "retention_days": 10}),
        )
        .unwrap();
    journal
        .event(
            "llm_call",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "seed": 1_u64, "max_tokens": 16,
                "tokens": {"input": 100, "output": 20, "cached_input": 0},
                "cost_microusd": 42_u64}),
        )
        .unwrap();
    let reason = match terminal_kind {
        "run_canceled" => {
            model::FailureDetail::new(model::FailureCode::Canceled, "cancellation requested")
        }
        "run_interrupted" => {
            model::FailureDetail::new(model::FailureCode::Interrupted, "service shutdown")
        }
        _ => panic!("unsupported service terminal kind: {terminal_kind}"),
    };
    // Service cancellation and shutdown use this reason-only terminal record;
    // the single-append path preserves the absence of aggregate metrics.
    drop(journal);
    engine::JournalWriter::append_single_event(
        &meta.join("journal.jsonl"),
        name,
        terminal_kind,
        json!({"reason": reason}),
        engine::JournalLimits::default(),
        None,
    )
    .unwrap();
    runs
}

fn write_contract(dir: &Utf8PathBuf, input: f64, output: f64) -> contract::Contract {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(
        dir.join(contract::MANIFEST_FILE),
        format!(
            r#"
[generator]
id = "pricing-fixture"
name = "Pricing Fixture"
version = "0.1.0"

[llm]
max_tokens = 1024
[llm.model]
provider = "provider"
model = "model"
input_cost_per_million_usd = {input}
output_cost_per_million_usd = {output}

[[flow]]
id = "emit"
type = "write"
params = {{ content = "x", output_file = "x.txt" }}
"#
        ),
    )
    .unwrap();
    contract::Contract::load(dir).unwrap()
}

fn costs(runs: &Utf8PathBuf, by_model: bool) -> Value {
    let mut command = Command::new(env!("CARGO_BIN_EXE_qcg"));
    command
        .args(["runs", "costs", "--runs-dir"])
        .arg(runs)
        .arg("--json")
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false");
    if by_model {
        command.arg("--by-model");
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn costs_ignore_unrelated_directories_but_reject_corrupt_journals() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-corrupt-{}", uuid::Uuid::now_v7()));
    let runs = write_cost_run(
        &root,
        "valid-run",
        42,
        &service::DIRECT_FIXTURE,
        false,
        false,
    );
    std::fs::create_dir_all(runs.join("unrelated-directory")).unwrap();

    let valid = costs(&runs, false);
    assert_eq!(valid["total_cost_microusd"], 42);

    let corrupt_meta = runs.join("corrupt-run").join("meta");
    std::fs::create_dir_all(&corrupt_meta).unwrap();
    std::fs::write(corrupt_meta.join("journal.jsonl"), "not a journal\n").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .args(["runs", "costs", "--runs-dir"])
        .arg(&runs)
        .arg("--json")
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn by_model_json_carries_the_breakdown_and_only_with_the_flag() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-json-{}", uuid::Uuid::now_v7()));
    let runs = write_cost_run(
        &root,
        "cost-run",
        42,
        &service::DIRECT_FIXTURE,
        false,
        false,
    );

    let value = costs(&runs, true);
    let models = value["models"].as_array().expect("models array");
    assert_eq!(models.len(), 1);
    assert_eq!(models[0]["provider"], "provider");
    assert_eq!(models[0]["model"], "model");
    assert_eq!(models[0]["llm_calls"], 1);
    assert_eq!(models[0]["tokens_input"], 100);
    assert_eq!(models[0]["tokens_output"], 20);
    assert_eq!(models[0]["cost_microusd"], 42);
    assert!(models[0]["base_input_rate"].is_null());
    assert_eq!(value["total_cost_microusd"], 42);

    let plain = costs(&runs, false);
    assert!(plain.get("models").is_none());

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn by_model_text_header_names_the_contract_base_rates() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-text-{}", uuid::Uuid::now_v7()));
    let runs = write_cost_run(
        &root,
        "cost-run",
        42,
        &service::DIRECT_FIXTURE,
        false,
        false,
    );

    let output = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .args(["runs", "costs", "--runs-dir"])
        .arg(&runs)
        .arg("--by-model")
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout.contains("base(contract input/read/write/output USD per 1M)"),
        "base-rate header missing: {stdout}"
    );
    assert!(
        stdout.contains("model\tprovider\t100/20/0/0\t1\tn/a"),
        "by-model row missing: {stdout}"
    );

    let plain = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .args(["runs", "costs", "--runs-dir"])
        .arg(&runs)
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .output()
        .unwrap();
    assert!(
        plain.status.success(),
        "{}",
        String::from_utf8_lossy(&plain.stderr)
    );
    let plain = String::from_utf8(plain.stdout).unwrap();
    assert!(
        !plain.contains("base(contract"),
        "base-rate header must require --by-model: {plain}"
    );

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn unpriced_is_flagged_without_by_model() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-unpriced-{}", uuid::Uuid::now_v7()));
    let runs = write_cost_run(
        &root,
        "unpriced-run",
        0,
        &service::DIRECT_FIXTURE,
        false,
        false,
    );

    let plain = costs(&runs, false);
    assert_eq!(plain["runs"][0]["unpriced"], true);
    assert_eq!(plain["runs"][0]["cost_microusd"], 0);

    let with_models = costs(&runs, true);
    assert_eq!(with_models["runs"][0]["unpriced"], true);
    assert_eq!(with_models["models"][0]["unpriced_calls"], 1);

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn aggregate_costs_label_known_subtotal_when_any_run_is_unpriced() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!(
            "runs-costs-aggregate-unpriced-{}",
            uuid::Uuid::now_v7()
        ));
    let runs = write_cost_run(
        &root,
        "priced-run",
        42,
        &service::DIRECT_FIXTURE,
        false,
        false,
    );
    write_unreported_failed_route_run(&root, "unpriced-run");

    let plain = costs(&runs, false);
    assert_eq!(plain["total_cost_microusd"], 42);
    assert_eq!(plain["succeeded_runs"], 1);
    assert_eq!(plain["cost_per_succeeded_run_usd"], 0.000042);
    assert_eq!(plain["unpriced_runs"], 1);
    let with_models = costs(&runs, true);
    assert_eq!(with_models["unpriced_runs"], 1);

    let text = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .args(["runs", "costs", "--runs-dir"])
        .arg(&runs)
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .output()
        .unwrap();
    assert!(text.status.success());
    let stdout = String::from_utf8(text.stdout).unwrap();
    assert!(
        stdout.contains("known subtotal (unpriced run count: 1)"),
        "aggregate must identify the priced amount as incomplete: {stdout}"
    );
    assert!(
        stdout.contains("per succeeded run (based on known subtotal)"),
        "per-success amount must be tied to the known subtotal: {stdout}"
    );
    assert!(
        stdout.contains("42 microUSD"),
        "do not invent a charge: {stdout}"
    );

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn canceled_and_interrupted_runs_keep_journaled_charges_without_terminal_metrics() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!(
            "runs-costs-terminal-without-metrics-{}",
            uuid::Uuid::now_v7()
        ));
    let runs = write_terminal_cost_run(&root, "canceled-run", "run_canceled");
    write_terminal_cost_run(&root, "interrupted-run", "run_interrupted");
    for run in ["canceled-run", "interrupted-run"] {
        assert!(
            service::read_run_metrics(&runs.join(run))
                .unwrap()
                .is_none()
        );
    }

    let value = costs(&runs, true);
    let items = value["runs"].as_array().expect("runs array");
    assert_eq!(items.len(), 2);
    for run in items {
        assert!(matches!(
            run["state"].as_str(),
            Some("canceled" | "interrupted")
        ));
        assert_eq!(run["cost_microusd"], 42);
        assert!(run["tokens_input"].is_null(), "{run}");
        assert!(run["llm_calls"].is_null());
        assert!(run["duration_ms"].is_null());
        assert_eq!(run["unpriced"], true);
    }
    assert_eq!(value["total_cost_microusd"], 84);
    assert_eq!(value["succeeded_runs"], 0);
    assert!(value["cost_per_succeeded_run_usd"].is_null());
    assert_eq!(value["unpriced_runs"], 2);
    let models = value["models"].as_array().expect("model breakdown");
    assert_eq!(models.len(), 1);
    assert_eq!(models[0]["llm_calls"], 2);
    assert_eq!(models[0]["cost_microusd"], 84);

    let text = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .args(["runs", "costs", "--runs-dir"])
        .arg(&runs)
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .output()
        .unwrap();
    assert!(text.status.success());
    let stdout = String::from_utf8(text.stdout).unwrap();
    assert!(
        stdout.contains("n/a/n/a/n/a/n/a"),
        "missing metrics need a visible marker: {stdout}"
    );
    assert!(
        stdout.contains("known subtotal (unpriced run count: 2)"),
        "missing metrics must qualify totals: {stdout}"
    );
    assert!(
        stdout.contains("84 microUSD"),
        "journaled charges must remain in the total: {stdout}"
    );

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn resumed_active_run_uses_live_metrics_and_hides_stale_finish_time() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-resumed-{}", uuid::Uuid::now_v7()));
    let runs = write_terminal_cost_run(&root, "resumed-run", "run_interrupted");
    let terminal = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .args(["runs", "show", "resumed-run", "--runs-dir"])
        .arg(&runs)
        .arg("--json")
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .output()
        .unwrap();
    assert!(terminal.status.success());
    let terminal: Value = serde_json::from_slice(&terminal.stdout).unwrap();
    assert_eq!(terminal["status"], "interrupted");
    assert!(terminal["finished_at"].is_string());

    let meta = runs.join("resumed-run").join("meta");
    let journal =
        engine::JournalWriter::create(&meta.join("journal.jsonl"), "resumed-run", false, None)
            .unwrap();
    journal
        .event(
            "run_resumed",
            json!({"step_budget_baseline": api::StepBudgetBaseline::INITIAL}),
        )
        .unwrap();
    journal
        .event(
            "llm_call",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "seed": 2_u64, "max_tokens": 16,
                "tokens": {"input": 100, "output": 20, "cached_input": 0},
                "cost_microusd": 30_u64}),
        )
        .unwrap();
    drop(journal);

    let shown = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .args(["runs", "show", "resumed-run", "--runs-dir"])
        .arg(&runs)
        .arg("--json")
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .output()
        .unwrap();
    assert!(shown.status.success());
    let shown: Value = serde_json::from_slice(&shown.stdout).unwrap();
    assert_eq!(shown["status"], "running");
    assert!(shown["finished_at"].is_null());

    let value = costs(&runs, false);
    let run = &value["runs"][0];
    assert_eq!(run["state"], "running");
    assert_eq!(run["cost_microusd"], 72);
    assert_eq!(run["tokens_input"], 200);
    assert_eq!(run["tokens_output"], 40);
    assert_eq!(run["llm_calls"], 2);
    assert_eq!(run["unpriced"], false);

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn by_model_rates_require_one_base_row() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-mixed-{}", uuid::Uuid::now_v7()));
    let contract_a = write_contract(&root.join("contract-a"), 2.0, 10.0);
    let contract_b = write_contract(&root.join("contract-b"), 5.0, 20.0);
    write_cost_run(&root, "run-a", 10, &contract_a, false, false);
    let runs = write_cost_run(&root, "run-b", 20, &contract_b, false, false);

    let mixed = costs(&runs, true);
    let models = mixed["models"].as_array().unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0]["tokens_input"], 200);
    assert_eq!(models[0]["cost_microusd"], 30);
    assert!(models[0]["base_input_rate"].is_null());
    assert!(models[0]["base_output_rate"].is_null());

    let single_root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-single-{}", uuid::Uuid::now_v7()));
    let contract = write_contract(&single_root.join("contract"), 2.0, 10.0);
    let single_runs = write_cost_run(&single_root, "run", 10, &contract, false, false);
    let single = costs(&single_runs, true);
    assert_eq!(single["models"][0]["base_input_rate"], 2.0);
    assert_eq!(single["models"][0]["base_output_rate"], 10.0);

    std::fs::remove_dir_all(root).unwrap();
    std::fs::remove_dir_all(single_root).unwrap();
}

#[test]
fn unmetered_search_is_flagged_in_both_modes() {
    for (search, route_failed) in [(true, false), (false, true)] {
        let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!(
                "runs-costs-search-{}-{}",
                search,
                uuid::Uuid::now_v7()
            ));
        let runs = write_cost_run(
            &root,
            "run",
            42,
            &service::DIRECT_FIXTURE,
            search,
            route_failed,
        );

        let plain = costs(&runs, false);
        assert_eq!(
            plain["runs"][0]["unpriced"], true,
            "search={search}, route_failed={route_failed}"
        );

        let with_models = costs(&runs, true);
        assert_eq!(with_models["runs"][0]["unpriced"], true);
        if search {
            assert_eq!(with_models["models"][0]["unpriced_calls"], 1);
        }

        std::fs::remove_dir_all(root).unwrap();
    }
}

fn write_failed_charge_run(root: &Utf8PathBuf, name: &str) -> Utf8PathBuf {
    let runs = root.join("runs");
    let meta = runs.join(name).join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    let journal =
        engine::JournalWriter::create(&meta.join("journal.jsonl"), name, false, None).unwrap();
    journal
        .event(
            "run_started",
            json!({"generator": "demo@1.0.0", "generator_path": service::DIRECT_FIXTURE.root,
                "contract_sha256": service::DIRECT_FIXTURE.sha256, "inputs": {}, "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": "wall_clock", "retention_days": 10}),
        )
        .unwrap();
    journal
        .event(
            "llm_call",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "seed": 1_u64, "max_tokens": 16,
                "tokens": {"input": 100, "output": 20, "cached_input": 0},
                "failed_retry_tokens": {"input": 2, "output": 1, "cached_input": 0},
                "failed_retry_cost_microusd": 5_u64,
                "cost_microusd": 42_u64}),
        )
        .unwrap();
    // Usage-bearing failure settles durably, exactly like the gateway now
    // journals it: known tokens with the tier-priced charge.
    journal
        .durable_event(
            "llm_route_failed",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "attempt": 1, "fallback_index": 0, "routes_total": 2,
                "kind": "network", "retry_decisions": [], "fallback_taken": true,
                "tokens": {"input": 10, "output": 5, "cached_input": 0},
                "cost_microusd": 8_u64}),
        )
        .unwrap();
    journal
        .event("run_finished", json!({"status": "success"}))
        .unwrap();
    drop(journal);
    runs
}

fn write_unresolved_failed_run(root: &Utf8PathBuf, name: &str) -> Utf8PathBuf {
    let runs = root.join("runs");
    let meta = runs.join(name).join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    let journal =
        engine::JournalWriter::create(&meta.join("journal.jsonl"), name, false, None).unwrap();
    journal
        .event(
            "run_started",
            json!({"generator": "demo@1.0.0", "generator_path": service::DIRECT_FIXTURE.root,
                "contract_sha256": service::DIRECT_FIXTURE.sha256, "inputs": {}, "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": "wall_clock", "retention_days": 10}),
        )
        .unwrap();
    journal
        .event(
            "llm_call",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "seed": 1_u64, "max_tokens": 16,
                "tokens": {"input": 100, "output": 20, "cached_input": 0},
                "failed_retry_tokens": {"input": 2, "output": 1, "cached_input": 0},
                "cost_microusd": 42_u64}),
        )
        .unwrap();
    // Known usage without a journaled charge stays unpriced, never silently
    // dropped: tokens join the breakdown while the run is flagged.
    journal
        .durable_event(
            "llm_route_failed",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "attempt": 1, "fallback_index": 0, "routes_total": 2,
                "kind": "network", "retry_decisions": [], "fallback_taken": true,
                "tokens": {"input": 10, "output": 5, "cached_input": 0}}),
        )
        .unwrap();
    journal
        .event("run_finished", json!({"status": "success"}))
        .unwrap();
    drop(journal);
    runs
}

#[test]
fn retry_and_failed_attempt_charges_join_totals_exactly_once() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-failed-{}", uuid::Uuid::now_v7()));
    let runs = write_failed_charge_run(&root, "failed-run");

    let value = costs(&runs, true);
    assert_eq!(value["total_cost_microusd"], 55);
    assert_eq!(value["runs"][0]["cost_microusd"], 55);
    assert_eq!(value["runs"][0]["tokens_input"], 112);
    assert_eq!(value["runs"][0]["tokens_output"], 26);
    assert_eq!(value["runs"][0]["unpriced"], false);
    let models = value["models"].as_array().unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0]["llm_calls"], 2);
    assert_eq!(models[0]["tokens_input"], 112);
    assert_eq!(models[0]["tokens_output"], 26);
    assert_eq!(models[0]["cost_microusd"], 55);
    assert_eq!(models[0]["unpriced_calls"], 0);

    let text = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .args(["runs", "costs", "--runs-dir"])
        .arg(&runs)
        .arg("--by-model")
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .output()
        .unwrap();
    assert!(text.status.success());
    let stdout = String::from_utf8(text.stdout).unwrap();
    assert!(
        stdout.contains("55 microUSD"),
        "totals must include retry and failed-attempt charges: {stdout}"
    );

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn failed_attempt_without_charge_is_flagged_unpriced_not_dropped() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-unresolved-{}", uuid::Uuid::now_v7()));
    let runs = write_unresolved_failed_run(&root, "unresolved-run");

    let value = costs(&runs, true);
    assert_eq!(value["total_cost_microusd"], 42);
    assert_eq!(value["runs"][0]["unpriced"], true);
    let models = value["models"].as_array().unwrap();
    assert_eq!(models[0]["tokens_input"], 112);
    assert_eq!(models[0]["tokens_output"], 26);
    assert_eq!(models[0]["cost_microusd"], 42);
    assert_eq!(models[0]["unpriced_calls"], 2);

    std::fs::remove_dir_all(root).unwrap();
}

fn write_unreported_failed_route_run(root: &Utf8PathBuf, name: &str) -> Utf8PathBuf {
    let runs = root.join("runs");
    let meta = runs.join(name).join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    let journal =
        engine::JournalWriter::create(&meta.join("journal.jsonl"), name, false, None).unwrap();
    journal
        .event(
            "run_started",
            json!({"generator": "demo@1.0.0", "generator_path": service::DIRECT_FIXTURE.root,
                "contract_sha256": service::DIRECT_FIXTURE.sha256, "inputs": {}, "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": "wall_clock", "retention_days": 10}),
        )
        .unwrap();
    // Dispatch was observed, but the provider returned no valid usage. Keep
    // the event durable and flag the report without inventing tokens or cost.
    journal
        .durable_event(
            "llm_route_failed",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "attempt": 1, "kind": "network", "retry_decisions": [],
                "inference": {"operation": "chat", "started_at": "2026-11-02T00:00:00Z", "duration_ns": 3},
                "cost_estimated": true}),
        )
        .unwrap();
    journal
        .event("run_finished", json!({"status": "failed"}))
        .unwrap();
    drop(journal);
    runs
}

#[test]
fn dispatched_failed_route_without_usage_is_unpriced_in_both_modes() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-unreported-{}", uuid::Uuid::now_v7()));
    let runs = write_unreported_failed_route_run(&root, "unreported-run");

    let plain = costs(&runs, false);
    assert_eq!(plain["total_cost_microusd"], 0);
    assert_eq!(plain["runs"][0]["unpriced"], true);

    let with_models = costs(&runs, true);
    assert_eq!(with_models["runs"][0]["unpriced"], true);
    assert_eq!(with_models["models"].as_array().unwrap().len(), 1);
    assert_eq!(with_models["models"][0]["llm_calls"], 1);
    assert_eq!(with_models["models"][0]["tokens_input"], 0);
    assert_eq!(with_models["models"][0]["cost_microusd"], 0);
    assert_eq!(with_models["models"][0]["unpriced_calls"], 1);

    std::fs::remove_dir_all(root).unwrap();
}

fn write_omitted_split_run(root: &Utf8PathBuf, name: &str, estimated: bool) -> Utf8PathBuf {
    let runs = root.join("runs");
    let meta = runs.join(name).join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    let journal =
        engine::JournalWriter::create(&meta.join("journal.jsonl"), name, false, None).unwrap();
    journal
        .event(
            "run_started",
            json!({"generator": "demo@1.0.0", "generator_path": service::DIRECT_FIXTURE.root,
                "contract_sha256": service::DIRECT_FIXTURE.sha256, "inputs": {}, "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": "wall_clock", "retention_days": 10}),
        )
        .unwrap();
    // Auditor shape settled conservatively: 100 inclusive input with the
    // creation split omitted prices the residual at the dearest candidate
    // (2.0), settling 200 with the estimate marker. The explicit-zero twin
    // settles the same counters at the ordinary rate (1.0) with no marker.
    let mut call = json!({"node": "generate", "provider": "provider", "model": "model",
        "seed": 1_u64, "max_tokens": 16,
        "tokens": {"input": 100, "output": 0, "cached_input": 0, "cache_creation_input": 0},
        "cost_microusd": if estimated { 200_u64 } else { 100_u64 }});
    if estimated {
        call["tokens"]["cache_creation_input_omitted"] = json!(true);
        call["cost_estimated"] = json!(true);
    }
    journal.event("llm_call", call).unwrap();
    journal
        .event("run_finished", json!({"status": "success"}))
        .unwrap();
    drop(journal);
    runs
}

#[test]
fn omitted_split_settlement_is_flagged_not_exact() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-omitted-{}", uuid::Uuid::now_v7()));
    let runs = write_omitted_split_run(&root, "omitted-run", true);

    let value = costs(&runs, true);
    assert_eq!(value["total_cost_microusd"], 200);
    assert_eq!(value["runs"][0]["cost_microusd"], 200);
    assert_eq!(value["runs"][0]["tokens_input"], 100);
    assert_eq!(value["runs"][0]["unpriced"], true);
    let models = value["models"].as_array().unwrap();
    assert_eq!(models[0]["cost_microusd"], 200);
    assert_eq!(models[0]["unpriced_calls"], 1);

    let plain = costs(&runs, false);
    assert_eq!(plain["runs"][0]["unpriced"], true);

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn cheaper_estimated_settlement_is_still_flagged() {
    // Cheaper direction: the settlement (100 at the ordinary rate) is
    // numerically identical to the exact twin, so only the estimate marker
    // distinguishes it. `runs costs` must still flag it via the flag.
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!(
            "runs-costs-cheap-estimated-{}",
            uuid::Uuid::now_v7()
        ));
    let runs = root.join("runs");
    let meta = runs.join("cheap-run").join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    let journal =
        engine::JournalWriter::create(&meta.join("journal.jsonl"), "cheap-run", false, None)
            .unwrap();
    journal
        .event(
            "run_started",
            json!({"generator": "demo@1.0.0", "generator_path": service::DIRECT_FIXTURE.root,
                "contract_sha256": service::DIRECT_FIXTURE.sha256, "inputs": {}, "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": "wall_clock", "retention_days": 10}),
        )
        .unwrap();
    journal
        .event(
            "llm_call",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "seed": 1_u64, "max_tokens": 16,
                "tokens": {"input": 100, "output": 0, "cached_input": 0,
                    "cache_creation_input": 0,
                    "cache_creation_input_omitted": true},
                "cost_microusd": 100_u64, "cost_estimated": true}),
        )
        .unwrap();
    journal
        .event("run_finished", json!({"status": "success"}))
        .unwrap();
    drop(journal);

    let value = costs(&runs, true);
    assert_eq!(value["total_cost_microusd"], 100);
    assert_eq!(value["runs"][0]["cost_microusd"], 100);
    assert_eq!(value["runs"][0]["unpriced"], true);
    let models = value["models"].as_array().unwrap();
    assert_eq!(models[0]["cost_microusd"], 100);
    assert_eq!(models[0]["unpriced_calls"], 1);

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn explicit_zero_split_settlement_stays_exact() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-explicit-{}", uuid::Uuid::now_v7()));
    let runs = write_omitted_split_run(&root, "explicit-run", false);

    let value = costs(&runs, true);
    assert_eq!(value["total_cost_microusd"], 100);
    assert_eq!(value["runs"][0]["cost_microusd"], 100);
    assert_eq!(value["runs"][0]["unpriced"], false);
    let models = value["models"].as_array().unwrap();
    assert_eq!(models[0]["cost_microusd"], 100);
    assert_eq!(models[0]["unpriced_calls"], 0);

    std::fs::remove_dir_all(root).unwrap();
}

fn write_liability_two_record_run(root: &Utf8PathBuf, name: &str) -> Utf8PathBuf {
    let runs = root.join("runs");
    let meta = runs.join(name).join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    let journal =
        engine::JournalWriter::create(&meta.join("journal.jsonl"), name, false, None).unwrap();
    journal
        .event(
            "run_started",
            json!({"generator": "demo@1.0.0", "generator_path": service::DIRECT_FIXTURE.root,
                "contract_sha256": service::DIRECT_FIXTURE.sha256, "inputs": {}, "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": "wall_clock", "retention_days": 10}),
        )
        .unwrap();
    journal
        .event(
            "llm_call",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "seed": 1_u64, "max_tokens": 16,
                "tokens": {"input": 100, "output": 20, "cached_input": 0},
                "cost_microusd": 42_u64}),
        )
        .unwrap();
    // Engine seq939 shape for an unrepresentable failed charge: the
    // liability settles the known tokens FIRST (durable, unknown dollars),
    // then the token-less audit record carries the failure detail.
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
            "llm_route_failed",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "attempt": 2, "fallback_index": 0, "routes_total": 2,
                "kind": "network", "retry_decisions": [], "fallback_taken": false}),
        )
        .unwrap();
    journal
        .event("run_finished", json!({"status": "success"}))
        .unwrap();
    drop(journal);
    runs
}

fn write_liability_prefix_run(root: &Utf8PathBuf, name: &str) -> Utf8PathBuf {
    let runs = root.join("runs");
    let meta = runs.join(name).join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    let journal =
        engine::JournalWriter::create(&meta.join("journal.jsonl"), name, false, None).unwrap();
    journal
        .event(
            "run_started",
            json!({"generator": "demo@1.0.0", "generator_path": service::DIRECT_FIXTURE.root,
                "contract_sha256": service::DIRECT_FIXTURE.sha256, "inputs": {}, "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": "wall_clock", "retention_days": 10}),
        )
        .unwrap();
    journal
        .event(
            "llm_call",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "seed": 1_u64, "max_tokens": 16,
                "tokens": {"input": 100, "output": 20, "cached_input": 0},
                "cost_microusd": 42_u64}),
        )
        .unwrap();
    // Crash prefix: the journal ends after the durable liability, before
    // the token-less audit record is appended. Replay still refuses spend
    // from the liability alone, so costs must flag it the same way.
    journal
        .event(
            "llm_cost_unresolved",
            json!({"node": "generate", "provider": "provider", "model": "model",
                "tokens": {"input": 10, "output": 5, "cached_input": 0},
                "liability": "actual_cost_unrepresentable"}),
        )
        .unwrap();
    drop(journal);
    runs
}

#[test]
fn unresolved_liability_keeps_report_from_reading_fully_priced() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("runs-costs-liability-{}", uuid::Uuid::now_v7()));
    let runs = write_liability_two_record_run(&root, "liability-run");

    let plain = costs(&runs, false);
    assert_eq!(plain["total_cost_microusd"], 42);
    assert_eq!(plain["runs"][0]["cost_microusd"], 42);
    assert_eq!(plain["runs"][0]["unpriced"], true);

    let value = costs(&runs, true);
    assert_eq!(value["total_cost_microusd"], 42);
    assert_eq!(value["runs"][0]["cost_microusd"], 42);
    assert_eq!(value["runs"][0]["tokens_input"], 110);
    assert_eq!(value["runs"][0]["tokens_output"], 25);
    assert_eq!(value["runs"][0]["llm_calls"], 2);
    assert_eq!(value["runs"][0]["unpriced"], true);
    let models = value["models"].as_array().unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0]["provider"], "provider");
    assert_eq!(models[0]["model"], "model");
    assert_eq!(models[0]["llm_calls"], 2);
    assert_eq!(models[0]["tokens_input"], 110);
    assert_eq!(models[0]["tokens_output"], 25);
    assert_eq!(models[0]["cost_microusd"], 42);
    assert_eq!(models[0]["unpriced_calls"], 1);

    let text = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .args(["runs", "costs", "--runs-dir"])
        .arg(&runs)
        .arg("--by-model")
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .output()
        .unwrap();
    assert!(text.status.success());
    let stdout = String::from_utf8(text.stdout).unwrap();
    assert!(
        stdout.contains("42 microUSD"),
        "totals must stay at the priced charge: {stdout}"
    );
    assert!(
        stdout.contains("	yes"),
        "text must flag the liability run as unpriced: {stdout}"
    );

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn liability_prefix_without_audit_record_is_flagged_the_same_way() {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!(
            "runs-costs-liability-prefix-{}",
            uuid::Uuid::now_v7()
        ));
    let runs = write_liability_prefix_run(&root, "liability-prefix-run");

    let plain = costs(&runs, false);
    assert_eq!(plain["total_cost_microusd"], 42);
    assert_eq!(plain["runs"][0]["cost_microusd"], 42);
    assert_eq!(plain["runs"][0]["unpriced"], true);

    let value = costs(&runs, true);
    assert_eq!(value["total_cost_microusd"], 42);
    assert_eq!(value["runs"][0]["tokens_input"], 110);
    assert_eq!(value["runs"][0]["tokens_output"], 25);
    assert_eq!(value["runs"][0]["unpriced"], true);
    let models = value["models"].as_array().unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0]["tokens_input"], 110);
    assert_eq!(models[0]["tokens_output"], 25);
    assert_eq!(models[0]["cost_microusd"], 42);
    assert_eq!(models[0]["unpriced_calls"], 1);

    std::fs::remove_dir_all(root).unwrap();
}
