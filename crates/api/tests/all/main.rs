mod run_event_reference;
mod schema_components;

#[test]
fn run_entries_require_a_supported_step_budget_baseline() {
    let identity = serde_json::json!({
        "generator": "g@1", "generator_path": "g", "contract_sha256": "abc", "inputs": {},
        "schema_version": api::JOURNAL_SCHEMA_VERSION, "elapsed_budget_mode": "wall_clock"
    });
    api::RunEventData::parse("run_queued", identity.clone()).unwrap();
    for (kind, mut data) in [
        ("run_started", identity),
        ("run_resumed", serde_json::json!({})),
    ] {
        let error = api::RunEventData::parse(kind, data.clone()).unwrap_err();
        assert!(error.contains("step_budget_baseline"), "{error}");
        data["step_budget_baseline"] = serde_json::json!(api::StepBudgetBaseline::INITIAL);
        api::RunEventData::parse(kind, data.clone()).unwrap();
        data["step_budget_baseline"]["version"] = serde_json::json!(2);
        assert!(api::RunEventData::parse(kind, data).is_err());
    }
}
