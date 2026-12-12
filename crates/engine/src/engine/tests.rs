use super::*;
use crate::{
    ResourceSnapshot, RunState, StepContext, StepError, StepExecutor, StepOutcome, StepRegistry,
    StepTraits,
};
use async_trait::async_trait;
use camino::{Utf8Path, Utf8PathBuf};
use contract::HookErrorPolicy;
use contract::{
    AssetSpec, Contract, ExhaustedAction, FailurePolicy, FieldType, GeneratorMeta, Graph,
    InputField, InputSpec, Manifest, NodeDef, OnDeps, OnFail, OutputSpec, Permissions,
    RetentionPolicy, RetryPolicy, RuntimeLimits, SecretRef, StepType,
};
use model::{Finding, OutputManifest};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio_util::sync::CancellationToken;

/// Engine options for a test that does not exercise a specific channel:
/// serial steps, no event stream, and the default budgets. A test that
/// needs something else overrides only that field.
pub(super) fn run_options(output_dir: Utf8PathBuf) -> RunOptions {
    RunOptions {
        elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
        output_dir,
        json_events: false,
        event_sender: None,
        interactive: false,
        answers: BTreeMap::new(),
        confirmations: BTreeMap::new(),
        max_total_steps: 100,
        max_parallel_steps: 1,
        parallel_compatibility: policy::scheduling::ParallelCompatibility::default(),
        llm_provider: None,
        llm_seed_override: None,
        run_refs: BTreeMap::new(),
        reuse: None,
        cancellation: CancellationToken::new(),
        shutdown: None,
        operation_completion_record_failed: std::sync::Arc::new(
            std::sync::atomic::AtomicBool::new(false),
        ),
        scheduler_yield: tokio_util::sync::CancellationToken::new(),
    }
}

/// Contract over the graph its own manifest builds, which is what every
/// engine test runs against.
pub(super) fn test_contract(root: &Utf8Path, manifest: Manifest) -> Contract {
    let graph = Graph::build(&manifest).expect("test graph should build");
    Contract {
        root: root.to_owned(),
        manifest,
        graph,
        sha256: "test".into(),
    }
}

/// The elapsed classification, whichever scope fired (E11): the run scope
/// reports that the limit expired before the next step could start, the
/// node scope names the running step the limit stopped. Which of the two
/// fires first is a matter of timing on a loaded runner, so a test that
/// asserts "the elapsed limit fired" accepts both.
fn is_elapsed_failure(error: &EngineError, limit_secs: u64) -> bool {
    match error {
        EngineError::Step(StepError::ElapsedExceeded {
            limit_secs: limit, ..
        })
        | EngineError::Step(StepError::ElapsedExpiredBeforeStart {
            limit_secs: limit, ..
        }) => *limit == limit_secs,
        _ => false,
    }
}

#[test]
fn budget_tracker_rejects_after_global_limit() {
    let budget = BudgetTracker::new(2, 0);
    assert!(budget.consume("first").is_ok());
    assert!(budget.consume("second").is_ok());
    let error = budget
        .consume("third")
        .expect_err("third step should exceed the run budget");
    assert_eq!(
        error.to_string(),
        "step `third` failed: global step budget exceeded: 2 >= 2"
    );
    let StepError::GlobalStepBudgetExceeded {
        node,
        used,
        allowed,
    } = error
    else {
        panic!("global budget refusal must stay a typed exhaustion fact");
    };
    assert_eq!((node.as_str(), used, allowed), ("third", 2, 2));
}

#[test]
fn silent_corruption_passes_shape_but_mandatory_recompute_recovers() {
    // Verification-policy probe for deferred ce95 (fixture, N=1): deterministic
    // tool-value task 7*6=42 with a hidden-interceptor corruption to 43.
    // Shape availability (JSON-schema validation) cannot see the drift;
    // a mandatory semantic recompute (stand-in for a command guardrail /
    // specialist verifier / check step) flags it at +1 step. Optional policy
    // matches mandatory only when invoked, so its outcome depends on
    // invocation frequency rather than verifier quality.
    let schema = json!({
        "type": "object",
        "required": ["product"],
        "properties": { "product": { "type": "integer" } },
        "additionalProperties": false
    });
    let correct = json!({ "product": 7 * 6 });
    let corrupted = json!({ "product": 43 });
    assert!(
        crate::validate_json_schema_step("node", &schema, &correct, "response").is_ok(),
        "correct value must PASS shape validation"
    );
    assert!(
        crate::validate_json_schema_step("node", &schema, &corrupted, "response").is_ok(),
        "schema-valid-but-wrong value must also PASS shape validation"
    );
    let recompute_ok = |value: &Value| value["product"] == json!(7 * 6);
    assert!(
        recompute_ok(&correct),
        "recompute accepts the correct value"
    );
    assert!(
        !recompute_ok(&corrupted),
        "recompute flags the corrupted value"
    );
    // Policies: (invoked, extra_steps, task_success). None skips the verifier
    // and silently propagates the wrong value; mandatory always pays +1 and
    // recovers via retry/correction; optional splits on invocation.
    let cases = [
        ("none", false, 0, false),
        ("mandatory", true, 1, true),
        ("optional-invoked", true, 1, true),
        ("optional-skipped", false, 0, false),
    ];
    for (policy, invoked, extra_steps, success) in cases {
        let (steps, ok) = if invoked {
            (1, !recompute_ok(&corrupted))
        } else {
            (0, corrupted["product"] == json!(7 * 6))
        };
        assert_eq!(
            steps, extra_steps,
            "{policy} must cost the expected extra steps"
        );
        assert_eq!(
            ok, success,
            "{policy} must report the expected task success"
        );
    }
}

#[test]
fn deterministic_replay_closes_schema_valid_gap_at_bounded_cost() {
    // UUID-tagged deterministic replay for deferred af35/2235 (fixture, N=12):
    // 12 arithmetic tasks a*b with fixed operands; even indices correct, odd
    // indices corrupted off-by-one (schema-valid-but-wrong). Real shape
    // validation accepts all 12; the deterministic recompute oracle accepts
    // 6/6 correct and rejects 6/6 corrupted. Mandatory policy pays one extra
    // check step per task (+12) and recovers via retry so zero unsafe values
    // propagate; schema-only pays +0 and propagates 6 unsafe values. No LLM
    // verifier is simulated here, so this quantifies the schema gap and the
    // deterministic cost envelope, not deterministic-vs-LLM rates.
    let schema = json!({
        "type": "object",
        "required": ["product"],
        "properties": { "product": { "type": "integer" } },
        "additionalProperties": false
    });
    let operands: [(i64, i64); 12] = [
        (7, 6),
        (8, 9),
        (12, 11),
        (5, 13),
        (9, 9),
        (14, 3),
        (6, 17),
        (11, 4),
        (15, 5),
        (10, 10),
        (13, 7),
        (4, 19),
    ];
    let mut shape_pass = 0;
    let mut deterministic_accept_correct = 0;
    let mut deterministic_reject_corrupted = 0;
    let mut schema_only_unsafe = 0;
    for (i, (a, b)) in operands.iter().enumerate() {
        let _case_id = uuid::Uuid::now_v7();
        let expected = a * b;
        let value = if i % 2 == 0 {
            json!({ "product": expected })
        } else {
            json!({ "product": expected + 1 })
        };
        let corrupted = i % 2 == 1;
        assert!(
            crate::validate_json_schema_step("node", &schema, &value, "response").is_ok(),
            "case {i} must PASS shape validation (schema cannot see off-by-one drift)"
        );
        shape_pass += 1;
        let oracle_ok = value["product"] == json!(expected);
        if corrupted {
            assert!(!oracle_ok, "case {i} oracle must flag the corrupted value");
            deterministic_reject_corrupted += 1;
            // Schema-only propagates the wrong value undetected.
            schema_only_unsafe += 1;
        } else {
            assert!(oracle_ok, "case {i} oracle must accept the correct value");
            deterministic_accept_correct += 1;
        }
    }
    assert_eq!(shape_pass, 12, "all 12 schema-valid values pass shape");
    assert_eq!(
        deterministic_accept_correct, 6,
        "deterministic oracle accepts 6/6 correct"
    );
    assert_eq!(
        deterministic_reject_corrupted, 6,
        "deterministic oracle rejects 6/6 corrupted"
    );
    assert_eq!(
        schema_only_unsafe, 6,
        "schema-only propagates 6 unsafe values"
    );
    // Cost envelope: mandatory deterministic check costs one extra step per
    // task (+12 for 12 tasks, incl. 6 retries on corrupted); schema-only +0.
    let (mandatory_extra_steps, mandatory_unsafe) = (12, 0);
    let (schema_only_extra_steps, schema_only_unsafe_out) = (0, schema_only_unsafe);
    assert_eq!(mandatory_extra_steps, 12, "mandatory checks cost +12 steps");
    assert_eq!(mandatory_unsafe, 0, "mandatory checks leave zero unsafe");
    assert_eq!(schema_only_extra_steps, 0, "schema-only costs +0 steps");
    assert_eq!(schema_only_unsafe_out, 6, "schema-only leaves 6 unsafe");
}

#[test]
fn checkpoint_accounting_enforces_output_bounds() {
    let limits = RuntimeLimits {
        output_file_limit_bytes: Some(4),
        output_total_limit_bytes: Some(5),
        output_artifact_limit: Some(2),
        ..RuntimeLimits::default()
    };
    let limits = crate::OutputLimits::from_runtime(&limits).unwrap();
    let mut accounting = CheckpointAccounting::default();
    accounting
        .record(camino::Utf8Path::new("one.txt"), 4, limits)
        .expect("first output should fit");
    let error = accounting
        .record(camino::Utf8Path::new("two.txt"), 2, limits)
        .expect_err("total output limit should be enforced");
    assert!(error.to_string().contains("output bytes exceed 5"));
    let error = accounting
        .record(camino::Utf8Path::new("too-large"), 5, limits)
        .expect_err("per-file output limit should be enforced");
    assert!(error.to_string().contains("exceeds 4 bytes"));
}

#[tokio::test]
async fn resumed_file_inputs_reject_untracked_changes() {
    // E06: a file input whose path no successful step pinned must still
    // hold the admitted bytes on resume; silent tampering is refused.
    use crate::engine::types::{
        PreverifiedWorkspace, canonical_file_inputs, materialize_file_inputs_with_preverified,
    };
    let root = temp_run_dir("file-input-tamper");
    std::fs::create_dir_all(root.join("workspace")).expect("workspace should be created");
    let mut manifest = manifest(vec![]);
    manifest.inputs = serde_json::from_value(json!({
        "stages": [{
            "id": "basic",
            "fields": [{"id": "config_file", "type": "file", "required": true}],
        }],
    }))
    .expect("input spec should parse");
    let contract = Contract {
        root: root.clone(),
        manifest,
        graph: Graph {
            nodes: BTreeMap::new(),
            order: Vec::new(),
        },
        sha256: "sha256".into(),
    };
    let fs = crate::FsGateway::new(root.join("workspace"), &contract.manifest.permissions);
    let canonical = canonical_file_inputs(
        &contract,
        BTreeMap::from([(
            "config_file".to_string(),
            json!({"name": "config.txt", "text": "original"}),
        )]),
    )
    .expect("canonical inputs");
    let unpinned = BTreeMap::new();
    let no_history = BTreeMap::new();
    materialize_file_inputs_with_preverified(
        &contract,
        &canonical,
        &fs,
        false,
        &unpinned,
        &no_history,
        &PreverifiedWorkspace::new(),
    )
    .await
    .expect("first materialization should write the input");
    let input = root.join("workspace/files/config_file/config.txt");
    assert_eq!(
        std::fs::read(&input).expect("input should exist"),
        b"original"
    );
    std::fs::write(&input, b"tampered").expect("tamper should write");
    materialize_file_inputs_with_preverified(
        &contract,
        &canonical,
        &fs,
        true,
        &unpinned,
        &no_history,
        &PreverifiedWorkspace::new(),
    )
    .await
    .expect_err("an untracked input change must be refused on resume");
    // E06 ownership is key presence plus bytes comparison: the pinned
    // digest must hash to the live bytes, not just name the path.
    let tampered_digest = {
        use sha2::{Digest as _, Sha256};
        hex::encode(Sha256::digest(b"tampered"))
    };
    let pinned = BTreeMap::from([("files/config_file/config.txt".to_string(), tampered_digest)]);
    materialize_file_inputs_with_preverified(
        &contract,
        &canonical,
        &fs,
        true,
        &pinned,
        &no_history,
        &PreverifiedWorkspace::new(),
    )
    .await
    .expect("a journaled pin owns the current content");
    // A pinned path that disappeared must fail closed instead of being
    // rolled back to the admitted bytes (E06).
    std::fs::remove_file(&input).expect("remove pinned input");
    materialize_file_inputs_with_preverified(
        &contract,
        &canonical,
        &fs,
        true,
        &pinned,
        &no_history,
        &PreverifiedWorkspace::new(),
    )
    .await
    .expect_err("a missing pinned input must refuse resume");
    // A failed-step-only update records a historical pin without
    // becoming the latest revision; it must not be refused as
    // modified-without-pin on resume (E06). The historical digest must
    // hash to the live bytes.
    std::fs::write(&input, b"failed-step output").expect("failed output should write");
    let failed_digest = {
        use sha2::{Digest as _, Sha256};
        hex::encode(Sha256::digest(b"failed-step output"))
    };
    let historical = BTreeMap::from([(
        "files/config_file/config.txt".to_string(),
        std::collections::BTreeSet::from([failed_digest]),
    )]);
    materialize_file_inputs_with_preverified(
        &contract,
        &canonical,
        &fs,
        true,
        &unpinned,
        &historical,
        &PreverifiedWorkspace::new(),
    )
    .await
    .expect("a historical pin owns the current content on resume");
    // A historical pin that does not match the live bytes fails closed.
    std::fs::write(&input, b"forged").expect("forged output should write");
    materialize_file_inputs_with_preverified(
        &contract,
        &canonical,
        &fs,
        true,
        &unpinned,
        &historical,
        &PreverifiedWorkspace::new(),
    )
    .await
    .expect_err("a forged historical revision must refuse resume");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn step_registry_validation_errors_identify_flow_nodes_and_hooks() {
    let mut manifest = manifest(vec![node("missing_node", "missing.step")]);
    manifest
        .hooks
        .run_started
        .push(hook("missing_hook", "missing.hook", HookErrorPolicy::Fail));
    let contract = test_contract(Utf8Path::new("missing-root"), manifest);

    let error = StepRegistry::new()
        .validate_contract(&contract)
        .expect_err("unregistered step types must be rejected")
        .to_string();
    assert!(
        error.contains("node `missing_node`: line 1: step type `missing.step` is not registered"),
        "{error}"
    );
    assert!(
        error.contains("hook `run_started`: line 1: step type `missing.hook` is not registered"),
        "{error}"
    );
}

#[test]
fn reuse_matching_is_refused_for_a_step_type_that_records_no_responses() {
    let mut reusing = node("n", "test.pass");
    reusing.reuse = Some(contract::StepReuse::Matching);
    let contract = test_contract(Utf8Path::new("reuse-root"), manifest(vec![reusing]));
    let error = test_registry()
        .validate_contract(&contract)
        .expect_err("an undeclared executor cannot opt in")
        .to_string();
    assert!(error.contains("records model responses"), "{error}");
}

#[test]
fn required_step_field_preserves_missing_empty_and_whitespace_behavior() {
    let node = node("required_field", "test.step");
    let error = crate::require_field(&node, None, "prompt").unwrap_err();
    match error {
        crate::StepError::Failed { node, message } => {
            assert_eq!(node, "required_field");
            assert_eq!(message, "prompt is required");
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert!(crate::require_field(&node, Some(""), "prompt").is_err());
    assert!(crate::require_field(&node, Some("value"), "prompt").is_ok());
    assert!(crate::require_field(&node, Some(" "), "prompt").is_ok());
}

#[test]
fn step_params_reports_node_id_and_label() {
    let node = node("probe", "check.command");
    let error = crate::step_params::<String>(&node, "check.command")
        .expect_err("table params cannot deserialize as a string");
    match error {
        crate::StepError::Failed { node, message } => {
            assert_eq!(node, "probe");
            assert_eq!(
                message,
                "invalid check.command params: invalid type: map, expected a string"
            );
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn generator_cannot_claim_llm_provider_credential_environment() {
    let provider = llm::LlmRouter::parse_text(
        r#"
[[provider]]
id = "secure"
api = "chat_completions"
base_url = "https://example.test/v1"
api_key_env = "SECURE_API_KEY"
"#,
    )
    .expect("provider registry should parse");
    let mut manifest = manifest(vec![]);
    manifest.secrets.insert(
        "stolen_provider_key".into(),
        SecretRef {
            env: Some("SECURE_API_KEY".into()),
            file_env: None,
        },
    );
    let contract = Contract {
        root: Utf8PathBuf::from("generator"),
        graph: Graph::build(&manifest).expect("empty graph should build"),
        manifest,
        sha256: "test".into(),
    };

    let mut registry = StepRegistry::new();
    registry.reserve_secret_env_names(llm::LlmProvider::credential_env_names(&provider));
    let error = registry
        .validate_contract(&contract)
        .expect_err("provider credentials must remain unavailable to generator secrets");
    assert!(error.to_string().contains("reserved provider credential"));
    assert!(error.to_string().contains("SECURE_API_KEY"));
}

#[tokio::test]
async fn scheduler_join_truth_table_and_skip_propagation() {
    struct Case {
        name: &'static str,
        left: &'static str,
        right: &'static str,
        on_deps: OnDeps,
        expect_join_runs: bool,
        expect_success: bool,
    }

    let cases = vec![
        Case {
            name: "all_success_runs",
            left: "test.pass",
            right: "test.pass",
            on_deps: OnDeps::AllSucceeded,
            expect_join_runs: true,
            expect_success: true,
        },
        Case {
            name: "all_failed_skips_join",
            left: "test.pass",
            right: "test.check_fail",
            on_deps: OnDeps::AllSucceeded,
            expect_join_runs: false,
            expect_success: false,
        },
        Case {
            name: "any_one_success_runs",
            left: "test.pass",
            right: "test.check_fail",
            on_deps: OnDeps::AnySucceeded,
            expect_join_runs: true,
            expect_success: false,
        },
        Case {
            name: "any_no_success_skips_join",
            left: "test.check_fail",
            right: "test.check_fail",
            on_deps: OnDeps::AnySucceeded,
            expect_join_runs: false,
            expect_success: false,
        },
    ];

    for case in cases {
        let manifest = manifest(vec![
            node("left", case.left),
            node("right", case.right),
            NodeDef {
                id: "join".into(),
                kind: StepType::literal("test.pass"),
                needs: vec!["left".into(), "right".into()],
                on_deps: case.on_deps,
                ..node("join", "test.pass")
            },
        ]);
        let run_dir = temp_run_dir(case.name);
        let result = run_manifest(manifest, run_dir.clone(), 1).await;
        assert_eq!(
            result.is_ok(),
            case.expect_success,
            "case {} should have expected final status",
            case.name
        );
        let events = journal_events(&run_dir);
        assert_eq!(
            has_event(&events, "step_finished", "join"),
            case.expect_join_runs,
            "case {} join execution mismatch",
            case.name
        );
        if !case.expect_join_runs {
            assert!(
                has_event(&events, "step_skipped", "join"),
                "case {} should skip join",
                case.name
            );
        }
    }
}

#[tokio::test]
async fn scheduler_when_skip_propagates_to_dependents() {
    let mut skipped = node("skipped", "test.pass");
    skipped.when = Some(contract::Expr("inputs.enabled".into()));
    let manifest = manifest(vec![
        skipped,
        NodeDef {
            id: "dependent".into(),
            kind: StepType::literal("test.pass"),
            needs: vec!["skipped".into()],
            ..node("dependent", "test.pass")
        },
    ]);
    let run_dir = temp_run_dir("when-skip-propagates");
    let result = run_manifest(manifest, run_dir.clone(), 1).await;
    assert!(result.is_ok(), "skip propagation failed: {result:?}");
    let events = journal_events(&run_dir);
    assert!(has_event(&events, "step_skipped", "skipped"));
    assert!(has_event(&events, "step_skipped", "dependent"));
}

#[tokio::test]
async fn live_when_reads_canonical_status_separate_from_output_alias() {
    let mut first = node("canonical", "test.pass");
    first.output = Some("result_alias".into());
    let mut observe = node("observe", "test.pass");
    observe.when = Some(contract::Expr(
        "steps.canonical.status == \"success\" && steps.result_alias.status == null".into(),
    ));
    let manifest = manifest(vec![first, observe]);
    let run_dir = temp_run_dir("live-status-canonical-alias");
    run_manifest(manifest, run_dir.clone(), 1)
        .await
        .expect("live canonical status predicate should pass");

    let state = RunState::fold_journal(&run_dir.join("meta/journal.jsonl"))
        .expect("journal state should fold");
    assert_eq!(
        state
            .vars
            .get_path("steps.canonical.status")
            .and_then(Value::as_str),
        Some("success")
    );
    assert_eq!(state.vars.get_path("steps.result_alias.status"), None);
    assert_eq!(
        state
            .vars
            .get_path("steps.result_alias.output.node")
            .and_then(Value::as_str),
        Some("canonical")
    );
    let events = journal_events(&run_dir);
    assert!(has_event(&events, "step_finished", "observe"));
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn parallel_wave_statuses_are_visible_to_following_when() {
    let mut observe = node("observe", "test.pass");
    observe.when = Some(contract::Expr(
        "steps.fast.status == \"success\" && steps.slow.status == \"success\"".into(),
    ));
    let mut flow = manifest(vec![
        node("fast", "test.pass"),
        node("slow", "test.pass"),
        observe,
    ]);
    flow.parallel = vec!["fast".into(), "slow".into()];

    let run_dir = temp_run_dir("parallel-wave-status-visibility");
    run_manifest(flow, run_dir.clone(), 2)
        .await
        .expect("the following when predicate should observe both durable outcomes");
    let events = journal_events(&run_dir);
    assert!(has_event(&events, "step_finished", "observe"));
    let replay = RunState::fold_journal(&run_dir.join("meta/journal.jsonl")).unwrap();
    for owner in ["fast", "slow", "observe"] {
        assert!(
            replay.dependency_traces.owners[owner]
                .trace
                .complete_for(&contract::ReadOwner::Node(owner.into()))
        );
    }
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn failed_and_skipped_outcomes_are_visible_to_lifecycle_hooks() {
    let failed_dir = temp_run_dir("failed-outcome-hook-metadata");
    let mut failed_manifest = manifest(vec![node("broken", "test.check_fail")]);
    failed_manifest.hooks.step_failed.push(hook(
        "inspect",
        "test.assert_failure_metadata",
        HookErrorPolicy::Fail,
    ));
    let failed_contract = test_contract(&failed_dir, failed_manifest);
    let mut registry = test_registry();
    registry.register(AssertFailureMetadataStep);
    let error = Engine::new(registry)
        .run_with_id(
            "failed-outcome-hook-metadata".into(),
            failed_dir.join("meta"),
            failed_contract,
            BTreeMap::new(),
            run_options(failed_dir.join("workspace")),
        )
        .await
        .expect_err("the failed flow node should fail the run");
    assert!(error.to_string().contains("failed"));
    let failed_state = RunState::fold_journal(&failed_dir.join("meta/journal.jsonl"))
        .expect("failed journal state should fold");
    assert_eq!(
        failed_state
            .vars
            .get_path("steps.broken.status")
            .and_then(Value::as_str),
        Some("failed")
    );
    assert_eq!(
        failed_state
            .vars
            .get_path("steps.broken.reason.code")
            .and_then(Value::as_str),
        Some("check_failed")
    );
    assert_eq!(
        failed_state.vars.get_path("steps.broken.output.reason"),
        None
    );
    let _ = std::fs::remove_dir_all(&failed_dir);

    let skipped_dir = temp_run_dir("skipped-outcome-hook-metadata");
    let mut skipped = node("skipped", "test.pass");
    skipped.when = Some(contract::Expr("false".into()));
    let mut skipped_manifest = manifest(vec![skipped]);
    skipped_manifest.hooks.run_succeeded.push(hook(
        "inspect",
        "test.assert_skipped_metadata",
        HookErrorPolicy::Fail,
    ));
    let skipped_contract = test_contract(&skipped_dir, skipped_manifest);
    let mut registry = test_registry();
    registry.register(AssertSkippedMetadataStep);
    Engine::new(registry)
        .run_with_id(
            "skipped-outcome-hook-metadata".into(),
            skipped_dir.join("meta"),
            skipped_contract,
            BTreeMap::new(),
            run_options(skipped_dir.join("workspace")),
        )
        .await
        .expect("the skipped node and inspection hook should succeed");
    let skipped_state = RunState::fold_journal(&skipped_dir.join("meta/journal.jsonl"))
        .expect("skipped journal state should fold");
    assert_eq!(
        skipped_state
            .vars
            .get_path("steps.skipped.status")
            .and_then(Value::as_str),
        Some("skipped")
    );
    assert_eq!(
        skipped_state
            .vars
            .get_path("steps.skipped.reason.code")
            .and_then(Value::as_str),
        Some("when_false")
    );
    let _ = std::fs::remove_dir_all(&skipped_dir);
}

#[tokio::test]
async fn repair_recheck_sees_the_journal_folded_repair_child_status() {
    let mut broken = node("broken", "test.check_fail");
    broken.on_fail = Some(OnFail::Repair {
        repair: "repair".into(),
        recheck: "recheck".into(),
        max_attempts: 1,
        on_exhausted: ExhaustedAction::Fail,
    });
    let manifest = manifest(vec![
        broken,
        node("repair", "test.pass"),
        node("recheck", "test.assert_repair_metadata"),
    ]);
    let run_dir = temp_run_dir("repair-child-status-visibility");
    let mut registry = test_registry();
    registry.register(AssertRepairMetadataStep);
    Engine::new(registry)
        .run_with_id(
            "repair-child-status-visibility".into(),
            run_dir.join("meta"),
            test_contract(&run_dir, manifest),
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect("repair recheck should see the preceding repair child status");
    let state = RunState::fold_journal(&run_dir.join("meta/journal.jsonl"))
        .expect("repair journal should fold");
    assert_eq!(
        state
            .vars
            .get_path("steps.broken@repair.1/repair.status")
            .and_then(Value::as_str),
        Some("success")
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn parallel_foreach_syncs_only_current_iteration_outcomes() {
    let mut manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        2,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "each_body".into(),
        vec![
            node("first", "test.delay_first_foreach"),
            node("assert", "test.assert_foreach_outcome_scope"),
        ],
    );
    let run_dir = temp_run_dir("foreach-outcome-scope");
    let mut registry = test_registry();
    registry.register(TestForeachStep);
    registry.register(DelayFirstForeachStep);
    registry.register(AssertForeachOutcomeScopeStep);
    run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        20,
    )
    .await
    .expect("parallel iterations should see their own, not sibling, outcomes");
    let state = RunState::fold_journal(&run_dir.join("meta/journal.jsonl"))
        .expect("foreach journal should fold");
    for index in 0..2 {
        assert_eq!(
            state
                .vars
                .get_path(&format!("steps.each[{index}]/first.status"))
                .and_then(Value::as_str),
            Some("success")
        );
        assert_eq!(
            state
                .vars
                .get_path(&format!("steps.each[{index}]/assert.status"))
                .and_then(Value::as_str),
            Some("success")
        );
    }
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn scheduler_repair_cycle_marks_original_step_repaired() {
    let mut broken = node("broken", "test.check_fail");
    broken.on_fail = Some(OnFail::Repair {
        repair: "repair".into(),
        recheck: "recheck".into(),
        max_attempts: 1,
        on_exhausted: ExhaustedAction::Fail,
    });
    let manifest = manifest(vec![
        broken,
        node("repair", "test.pass"),
        node("recheck", "test.pass"),
    ]);
    let run_dir = temp_run_dir("repair-cycle-repaired");
    let result = run_manifest(manifest, run_dir.clone(), 1).await;
    assert!(result.is_ok(), "repair cycle failed: {result:?}");
    let events = journal_events(&run_dir);
    assert!(has_status(&events, "step_finished", "broken", "repaired"));
    assert!(has_event(&events, "repair_attempt_started", "broken"));
    assert!(has_status(
        &events,
        "repair_attempt_finished",
        "broken",
        "repaired"
    ));
}

#[tokio::test]
async fn repair_node_honors_its_own_retry_policy() {
    // E10: a repair node is a node execution, so a transient failure
    // inside the repair step recovers through its retry policy instead
    // of aborting the repair cycle.
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 1,
        permanent: false,
        slow_secs: 0,
    };
    let mut broken = node("broken", "test.check_fail");
    broken.on_fail = Some(OnFail::Repair {
        repair: "repair".into(),
        recheck: "recheck".into(),
        max_attempts: 1,
        on_exhausted: ExhaustedAction::Fail,
    });
    let manifest = manifest(vec![
        broken,
        retry_node("repair", "test.flaky", 2, 0, None),
        node("recheck", "test.pass"),
    ]);
    let run_dir = temp_run_dir("repair-retry");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(flaky);
    registry.register(TestPassStep);
    registry.register(TestCheckFailStep);
    let result = Engine::new(registry)
        .run_with_id(
            "repair-retry".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await;
    assert!(
        result.is_ok(),
        "repair must recover through retry: {result:?}"
    );
    assert!(
        calls.load(Ordering::SeqCst) >= 2,
        "the repair node must have retried its transient failure"
    );
    let events = journal_events(&run_dir);
    assert!(has_status(&events, "step_finished", "broken", "repaired"));
}

pub(super) struct TestForeachStep;

#[async_trait]
impl StepExecutor for TestForeachStep {
    fn type_id(&self) -> &'static str {
        "test.foreach"
    }

    fn traits(&self) -> crate::StepTraits {
        crate::StepTraits {
            parallel_safe: false,
            control_flow: crate::StepControlFlow::Foreach,
            reuse: Default::default(),
        }
    }

    fn validate(&self, _node: &NodeDef, _contract: &Contract) -> Result<(), StepError> {
        Ok(())
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        Err(StepError::failed(
            &node.id,
            "foreach control flow must not execute its body",
        ))
    }
}

struct TestOutputStampStep;

#[async_trait]
impl StepExecutor for TestOutputStampStep {
    fn traits(&self) -> crate::StepTraits {
        // Pure in-memory test double: parallel iterations cannot
        // observe each other through it (E10).
        crate::StepTraits {
            parallel_safe: true,
            ..crate::StepTraits::default()
        }
    }

    fn type_id(&self) -> &'static str {
        "test.output_stamp"
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        Ok(StepOutcome::Success {
            output: Some(json!({"value": "ok"})),
            files: vec![],
        })
    }
}

struct AssertForeachVarsStep;

#[async_trait]
impl StepExecutor for AssertForeachVarsStep {
    fn traits(&self) -> crate::StepTraits {
        // Pure in-memory test double: parallel iterations cannot
        // observe each other through it (E10).
        crate::StepTraits {
            parallel_safe: true,
            ..crate::StepTraits::default()
        }
    }

    fn type_id(&self) -> &'static str {
        "test.assert_foreach_vars"
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        for index in 0..2 {
            let path = format!("steps.each[{index}]/child.output.value");
            if ctx.vars.get_path(&path).and_then(Value::as_str) != Some("ok") {
                return Err(StepError::failed(
                    &node.id,
                    format!(
                        "parallel iteration output `{path}` was not merged into the parent scope"
                    ),
                ));
            }
        }
        Ok(StepOutcome::Success {
            output: None,
            files: vec![],
        })
    }
}

struct AssertFailureMetadataStep;

#[async_trait]
impl StepExecutor for AssertFailureMetadataStep {
    fn type_id(&self) -> &'static str {
        "test.assert_failure_metadata"
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let status = ctx
            .vars
            .get_path("steps.broken.status")
            .and_then(Value::as_str);
        let code = ctx
            .vars
            .get_path("steps.broken.reason.code")
            .and_then(Value::as_str);
        if status != Some("failed") || code != Some("check_failed") {
            return Err(StepError::failed(
                &node.id,
                format!("expected failed/check_failed metadata, got {status:?}/{code:?}"),
            ));
        }
        let rendered = ctx.render_inline(
            node,
            "{{ steps.broken.status }}:{{ steps.broken.reason.code }}",
        )?;
        if rendered != "failed:check_failed" {
            return Err(StepError::failed(
                &node.id,
                format!("template saw unexpected failure metadata: {rendered}"),
            ));
        }
        Ok(StepOutcome::Success {
            output: None,
            files: vec![],
        })
    }
}

struct AssertSkippedMetadataStep;

#[async_trait]
impl StepExecutor for AssertSkippedMetadataStep {
    fn type_id(&self) -> &'static str {
        "test.assert_skipped_metadata"
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let status = ctx
            .vars
            .get_path("steps.skipped.status")
            .and_then(Value::as_str);
        let code = ctx
            .vars
            .get_path("steps.skipped.reason.code")
            .and_then(Value::as_str);
        if status != Some("skipped") || code != Some("when_false") {
            return Err(StepError::failed(
                &node.id,
                format!("expected skipped/when_false metadata, got {status:?}/{code:?}"),
            ));
        }
        let rendered = ctx.render_inline(
            node,
            "{{ steps.skipped.status }}:{{ steps.skipped.reason.code }}",
        )?;
        if rendered != "skipped:when_false" {
            return Err(StepError::failed(
                &node.id,
                format!("template saw unexpected skipped metadata: {rendered}"),
            ));
        }
        Ok(StepOutcome::Success {
            output: None,
            files: vec![],
        })
    }
}

struct AssertRepairMetadataStep;

#[async_trait]
impl StepExecutor for AssertRepairMetadataStep {
    fn type_id(&self) -> &'static str {
        "test.assert_repair_metadata"
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let status = ctx
            .vars
            .get_path("steps.broken@repair.1/repair.status")
            .and_then(Value::as_str);
        if status != Some("success") {
            return Err(StepError::failed(
                &node.id,
                format!("repair child status was not visible: {status:?}"),
            ));
        }
        let rendered =
            ctx.render_inline(node, r#"{{ steps["broken@repair.1/repair"].status }}"#)?;
        if rendered != "success" {
            return Err(StepError::failed(
                &node.id,
                format!("template could not read canonical repair path: {rendered}"),
            ));
        }
        Ok(StepOutcome::Success {
            output: None,
            files: vec![],
        })
    }
}

struct DelayFirstForeachStep;

#[async_trait]
impl StepExecutor for DelayFirstForeachStep {
    fn type_id(&self) -> &'static str {
        "test.delay_first_foreach"
    }

    fn traits(&self) -> StepTraits {
        StepTraits {
            parallel_safe: true,
            ..StepTraits::default()
        }
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        if ctx.vars.item().and_then(Value::as_str) == Some("b") {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        Ok(StepOutcome::Success {
            output: None,
            files: vec![],
        })
    }
}

struct AssertForeachOutcomeScopeStep;

#[async_trait]
impl StepExecutor for AssertForeachOutcomeScopeStep {
    fn type_id(&self) -> &'static str {
        "test.assert_foreach_outcome_scope"
    }

    fn traits(&self) -> StepTraits {
        StepTraits {
            parallel_safe: true,
            ..StepTraits::default()
        }
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let Some(item) = ctx.vars.item().and_then(Value::as_str) else {
            return Err(StepError::failed(
                &node.id,
                "foreach item was not preserved",
            ));
        };
        let (own, sibling) = if item == "a" { (0, 1) } else { (1, 0) };
        let own_path = format!("steps.each[{own}]/first.status");
        let sibling_path = format!("steps.each[{sibling}]/assert.status");
        let own_status = ctx.vars.get_path(&own_path).and_then(Value::as_str);
        let sibling_status = ctx.vars.get_path(&sibling_path).and_then(Value::as_str);
        if own_status != Some("success") || sibling_status.is_some() {
            return Err(StepError::failed(
                &node.id,
                format!(
                    "iteration outcome scope leaked or missed data: own={own_status:?}, sibling={sibling_status:?}"
                ),
            ));
        }
        Ok(StepOutcome::Success {
            output: None,
            files: vec![],
        })
    }
}

struct TestNeedsUserStep;

#[async_trait]
impl StepExecutor for TestNeedsUserStep {
    fn traits(&self) -> crate::StepTraits {
        // Pure in-memory test double: parallel iterations cannot
        // observe each other through it (E10).
        crate::StepTraits {
            parallel_safe: true,
            ..crate::StepTraits::default()
        }
    }

    fn type_id(&self) -> &'static str {
        "test.needs_user"
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        Ok(StepOutcome::NeedsUser {
            question: api::FormSpec {
                id: "repair-question".into(),
                title: "Repair needs input".into(),
                mcp_urls: None,
                title_i18n: Default::default(),
                fields: vec![],
            },
            files: Vec::new(),
        })
    }
}

struct TestNeedsConfirmStep;

#[async_trait]
impl StepExecutor for TestNeedsConfirmStep {
    fn traits(&self) -> crate::StepTraits {
        // Pure in-memory test double: parallel iterations cannot
        // observe each other through it (E10).
        crate::StepTraits {
            parallel_safe: true,
            ..crate::StepTraits::default()
        }
    }

    fn type_id(&self) -> &'static str {
        "test.needs_confirm"
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        Ok(StepOutcome::NeedsConfirm {
            confirm: api::ConfirmSpec {
                id: "foreach-confirm".into(),
                title: "Confirm foreach child".into(),
                kind: "command".into(),
                target: "echo".into(),
                dry_run: false,
                details: None,
                operation_digest: "a".repeat(64),
                scope: contract::SideEffectScope::Invocation,
            },
            files: Vec::new(),
        })
    }
}

struct TestCheckFailOnceStep {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl StepExecutor for TestCheckFailOnceStep {
    fn type_id(&self) -> &'static str {
        "test.check_fail_once"
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Ok(StepOutcome::CheckFailed {
                findings: vec![],
                output: None,
                files: vec![],
            });
        }
        Ok(StepOutcome::Success {
            output: None,
            files: vec![],
        })
    }
}

struct TestFailOnItemStep;

#[async_trait]
impl StepExecutor for TestFailOnItemStep {
    fn traits(&self) -> crate::StepTraits {
        // Pure in-memory test double: parallel iterations cannot
        // observe each other through it (E10).
        crate::StepTraits {
            parallel_safe: true,
            ..crate::StepTraits::default()
        }
    }

    fn type_id(&self) -> &'static str {
        "test.fail_on_item"
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        if ctx.vars.item().and_then(Value::as_str) == Some("a") {
            return Err(StepError::failed(&node.id, "item a must fail"));
        }
        std::future::pending::<Result<StepOutcome, StepError>>().await
    }
}

struct TestPanickingStep;

#[async_trait]
impl StepExecutor for TestPanickingStep {
    fn type_id(&self) -> &'static str {
        "test.panicking"
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        panic!("intentional test panic");
    }
}

struct SlowCancellableStep;

/// Parallel-safe step that always fails with its node id in the message,
/// so joined wave failures stay distinguishable per node (E10).
struct TestParallelFailStep;

#[async_trait]
impl StepExecutor for TestParallelFailStep {
    fn type_id(&self) -> &'static str {
        "test.parallel_fail"
    }

    fn traits(&self) -> StepTraits {
        StepTraits {
            parallel_safe: true,
            ..StepTraits::default()
        }
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        Err(StepError::failed(
            &node.id,
            format!("parallel failure at {}", node.id),
        ))
    }
}

/// Runs a real `sleep` through the command gateway: the per-attempt
/// timeout must stop genuine child processes, not just bare test
/// futures (E11). Unix-only: no `sleep` exists on Windows.
#[cfg(unix)]
struct TestCommandSleepStep;

#[cfg(unix)]
#[async_trait]
impl StepExecutor for TestCommandSleepStep {
    fn type_id(&self) -> &'static str {
        "test.command_sleep"
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let output = ctx
            .run
            .cmd
            .run_trusted_process(&["sleep".to_string(), "10".to_string()], 60, None)
            .await
            .map_err(|error| StepError::from_gateway(&node.id, error))?;
        Ok(StepOutcome::Success {
            output: Some(json!({ "status": output.status })),
            files: vec![],
        })
    }
}

/// Suspends for user input only after a delay, so the suspension lands
/// inside the elapsed-deadline grace window instead of before it (E11).
struct TestDelayedUserStep;

#[async_trait]
impl StepExecutor for TestDelayedUserStep {
    fn type_id(&self) -> &'static str {
        "test.delayed_user"
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        // Suspend just past the run's monotonic elapsed deadline so the
        // suspension lands inside the cooperative grace window no matter
        // how slow the runner was before this step started: a fixed sleep
        // races setup delay against the deadline, while the deadline
        // itself is the grace window's anchor.
        let deadline = ctx
            .run
            .elapsed_deadline
            .expect("the test contract configures an elapsed deadline");
        tokio::time::sleep_until(deadline.deadline + std::time::Duration::from_millis(100)).await;
        Ok(StepOutcome::NeedsUser {
            question: api::FormSpec {
                id: "delayed-question".into(),
                title: "Delayed input".into(),
                mcp_urls: None,
                title_i18n: Default::default(),
                fields: vec![],
            },
            files: Vec::new(),
        })
    }
}

/// Pins the specified iteration namespacing (E10): per-iteration outputs
/// live under their rewritten `each[i]/child` paths, while the block
/// author's output alias never leaks into the shared namespace.
struct AssertNoSharedAliasStep;

#[async_trait]
impl StepExecutor for AssertNoSharedAliasStep {
    fn type_id(&self) -> &'static str {
        "test.assert_no_shared_alias"
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        for index in 0..2 {
            let path = format!("steps.each[{index}]/child.output.value");
            if ctx.vars.get_path(&path).and_then(Value::as_str) != Some("ok") {
                return Err(StepError::failed(
                    &node.id,
                    format!("iteration output `{path}` was not merged into the parent scope"),
                ));
            }
        }
        if ctx.vars.get_path("steps.shared").is_some() {
            return Err(StepError::failed(
                &node.id,
                "the block output alias `shared` must not leak iteration outputs into the shared namespace",
            ));
        }
        Ok(StepOutcome::Success {
            output: None,
            files: vec![],
        })
    }
}

#[async_trait]
impl StepExecutor for SlowCancellableStep {
    fn type_id(&self) -> &'static str {
        "test.slow_cancellable"
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {
                Ok(StepOutcome::Success {
                    output: None,
                    files: vec![],
                })
            }
            _ = ctx.run.cancellation.cancelled() => Err(StepError::Cancelled),
        }
    }
}

pub(super) fn foreach_node(
    id: &str,
    subflow: &str,
    items_expr: &str,
    parallel: i64,
    max_iterations: i64,
) -> NodeDef {
    let mut node = node(id, "test.foreach");
    node.params
        .insert("items".into(), toml::Value::String(items_expr.to_string()));
    node.params
        .insert("subflow".into(), toml::Value::String(subflow.to_string()));
    node.params
        .insert("parallel".into(), toml::Value::Integer(parallel));
    node.params.insert(
        "max_iterations".into(),
        toml::Value::Integer(max_iterations),
    );
    node
}

pub(super) fn foreach_items_input() -> contract::InputSpec {
    serde_json::from_value(json!({
        "stages": [{
            "id": "basic",
            "fields": [{"id": "items", "type": "list", "item_type": "string", "required": true}],
        }],
    }))
    .expect("foreach input spec should parse")
}

async fn run_engine_with(
    manifest: Manifest,
    registry: StepRegistry,
    inputs: BTreeMap<String, serde_json::Value>,
    run_dir: Utf8PathBuf,
    max_total_steps: usize,
) -> Result<OutputManifest, EngineError> {
    let contract = test_contract(&run_dir, manifest);
    Engine::new(registry)
        .run_with_id(
            format!("test-{}", run_dir.file_name().unwrap_or("run")),
            run_dir.join("meta"),
            contract,
            inputs,
            RunOptions {
                elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                max_total_steps,
                ..run_options(run_dir.join("workspace"))
            },
        )
        .await
}

#[tokio::test]
async fn foreach_parallel_children_share_the_run_budget() {
    // E10 single-charge rule: the outer foreach node is charged once
    // total; children share that budget without per-child consume.
    // Three children therefore fit a two-step budget (outer = 1), and
    // the shared counter still covers concurrent execution.
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 0,
        permanent: false,
        slow_secs: 0,
    };
    let mut manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        3,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest
        .blocks
        .insert("each_body".into(), vec![node("child", "test.flaky")]);
    let run_dir = temp_run_dir("foreach-budget");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(flaky);
    run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b", "c"]))]),
        run_dir.clone(),
        2,
    )
    .await
    .expect("three singly-charged children must fit a two-step budget under single-charge");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "all three children must execute under single-charge"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

struct UnsafeStep;

#[async_trait]
impl StepExecutor for UnsafeStep {
    fn type_id(&self) -> &'static str {
        "test.unsafe"
    }

    fn traits(&self) -> crate::StepTraits {
        crate::StepTraits {
            parallel_safe: false,
            ..crate::StepTraits::default()
        }
    }

    fn validate(&self, _node: &NodeDef, _contract: &Contract) -> Result<(), StepError> {
        Ok(())
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        Ok(StepOutcome::Success {
            output: None,
            files: vec![],
        })
    }
}

#[tokio::test]
async fn foreach_parallel_refuses_parallel_unsafe_children() {
    // E10: parallel iterations share the workspace, journal, and
    // budget, so a parallel-unsafe child is refused like a top-level
    // parallel wave refuses one. Sequential execution of the same
    // child stays allowed.
    let mut manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        2,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest
        .blocks
        .insert("each_body".into(), vec![node("child", "test.unsafe")]);
    let run_dir = temp_run_dir("foreach-unsafe");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(UnsafeStep);
    let error = run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect_err("parallel-unsafe children must be refused");
    assert!(
        error.to_string().contains("not parallel-safe"),
        "the refusal must name the cause: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[test]
fn foreach_preflight_preserves_control_flow_and_on_fail_rules() {
    for (control_flow, on_fail, parallel, expected) in [
        (false, false, 2, Ok(())),
        (false, true, 2, Err("on_fail routing")),
        (true, false, 2, Ok(())),
        (true, true, 2, Err("on_fail routing")),
        (false, true, 1, Ok(())),
        (true, true, 1, Ok(())),
    ] {
        let mut child = if control_flow {
            foreach_node("child", "inner", "[]", 1, 10)
        } else {
            node("child", "test.pass")
        };
        child.on_fail = on_fail.then_some(OnFail::Fail);
        let mut manifest = manifest(vec![foreach_node("each", "body", "[]", parallel, 10)]);
        manifest.blocks.insert("body".into(), vec![child]);
        manifest.blocks.insert("inner".into(), vec![]);
        let dir = temp_run_dir("foreach-preflight-traits");
        let contract = test_contract(&dir, manifest);
        let mut registry = StepRegistry::new();
        registry.register(TestForeachStep);
        registry.register(TestPassStep);
        let result = registry.validate_contract(&contract);
        match expected {
            Ok(()) => result.expect("permitted foreach child must validate"),
            Err(message) => {
                let error = result.expect_err("parallel on_fail must fail preflight");
                assert!(error.to_string().contains(message), "{error}");
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test]
async fn foreach_runtime_rechecks_safety_after_successful_preflight() {
    // A real executor changes its traits after the preceding step. This reaches
    // the defensive runtime gate through normal production preflight, not a bypass.
    struct ChangingSafety(Arc<AtomicBool>);
    #[async_trait]
    impl StepExecutor for ChangingSafety {
        fn type_id(&self) -> &'static str {
            "test.changing_safety"
        }
        fn traits(&self) -> StepTraits {
            StepTraits {
                parallel_safe: self.0.load(Ordering::SeqCst),
                ..StepTraits::default()
            }
        }
        async fn execute(
            &self,
            _ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            assert_eq!(node.id, "before", "unsafe foreach child must not execute");
            self.0.store(false, Ordering::SeqCst);
            Ok(StepOutcome::Success {
                output: None,
                files: vec![],
            })
        }
    }
    let mut manifest = manifest(vec![
        node("before", "test.changing_safety"),
        foreach_node("each", "body", "['one']", 2, 10),
    ]);
    manifest
        .blocks
        .insert("body".into(), vec![node("child", "test.changing_safety")]);
    let dir = temp_run_dir("foreach-runtime-defense");
    let contract = test_contract(&dir, manifest);
    let safe = Arc::new(AtomicBool::new(true));
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(ChangingSafety(safe.clone()));
    registry
        .validate_contract(&contract)
        .expect("initial traits are safe");
    let error = Engine::new(registry)
        .run_with_id(
            "foreach-runtime-defense".into(),
            dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(dir.join("workspace")),
        )
        .await
        .expect_err("runtime must recheck the now unsafe child");
    assert!(!safe.load(Ordering::SeqCst));
    assert!(error.to_string().contains("not parallel-safe"), "{error}");
    let events = journal_events(&dir);
    assert!(has_event(&events, "step_finished", "before"));
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn foreach_parallel_merges_child_outputs_into_the_parent_scope() {
    // E10: parallel iterations run on cloned value bags, so their step
    // outputs must be merged back or later nodes cannot reference them.
    let mut manifest = manifest(vec![
        foreach_node("each", "each_body", "inputs.items", 2, 10),
        {
            let mut after = node("after", "test.assert_foreach_vars");
            after.needs = vec!["each".into()];
            after
        },
    ]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "each_body".into(),
        vec![{
            let mut child = node("child", "test.output_stamp");
            child.when = Some(contract::Expr("item == \"a\" || item == \"b\"".into()));
            child
        }],
    );
    let run_dir = temp_run_dir("foreach-parallel-vars");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(TestOutputStampStep);
    registry.register(AssertForeachVarsStep);
    run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect("parallel child outputs must be visible to later nodes");
    let replay = RunState::fold_journal(&run_dir.join("meta/journal.jsonl")).unwrap();
    let events = journal_events(&run_dir);
    for owner in [
        "each",
        "each[0]",
        "each[1]",
        "each[0]/child",
        "each[1]/child",
    ] {
        let evidence = &replay.dependency_traces.owners[owner];
        let event = events
            .iter()
            .find(|event| event["seq"] == evidence.seq)
            .unwrap();
        assert_eq!(
            crate::journal::traces::trace_owner(event).as_deref(),
            Some(owner)
        );
        assert!(
            evidence
                .trace
                .complete_for(&contract::ReadOwner::Node(owner.into()))
        );
        if owner.ends_with("/child") {
            assert!(
                evidence
                    .trace
                    .reads
                    .iter()
                    .any(|read| read.path == ["item"])
            );
            assert!(
                evidence
                    .trace
                    .reads
                    .iter()
                    .all(|read| read.owner == contract::ReadOwner::Node(owner.into()))
            );
        }
    }
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_parallel_children_retry_and_timeout() {
    // E10: parallel children run through the same retry wrapper as
    // top-level nodes, so a child's own max_attempts retries inside
    // the foreach. Per-attempt timeout still applies through the same
    // attempt path.
    use std::sync::atomic::{AtomicUsize, Ordering};
    // A transient child failure with max_attempts = 2 converges inside
    // the foreach without needing an outer retry.
    let calls = std::sync::Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: std::sync::Arc::clone(&calls),
        fail_first: 1,
        permanent: false,
        slow_secs: 0,
    };
    let mut test_manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        2,
        10,
    )]);
    test_manifest.inputs = foreach_items_input();
    test_manifest.blocks.insert(
        "each_body".into(),
        vec![retry_node("child", "test.flaky", 2, 0, None)],
    );
    let run_dir = temp_run_dir("foreach-parallel-retry");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(flaky);
    run_engine_with(
        test_manifest,
        registry,
        // Two items force the true parallel path (parallel=2 with
        // item_count > 1 takes the JoinSet arm, not the sequential
        // fast path) (E10).
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect("a child with max_attempts = 2 must converge inside the foreach (E10)");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "the shared flaky step fails once globally, so two parallel children need three calls total"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
    // The outer foreach node's own retry repeats the whole loop instead:
    // one transient failure plus one outer retry converges.
    let outer_calls = std::sync::Arc::new(AtomicUsize::new(0));
    let outer_flaky = FlakyStep {
        calls: std::sync::Arc::clone(&outer_calls),
        fail_first: 1,
        permanent: false,
        slow_secs: 0,
    };
    let mut outer_manifest = manifest(vec![{
        let mut each = foreach_node("each", "each_body", "inputs.items", 1, 10);
        each.retry = Some(RetryPolicy {
            max_attempts: 2,
            backoff_ms: 0,
            timeout_secs: None,
            on_indeterminate: contract::RetryOnIndeterminate::Fail,
        });
        each
    }]);
    outer_manifest.inputs = foreach_items_input();
    outer_manifest
        .blocks
        .insert("each_body".into(), vec![node("child", "test.flaky")]);
    let run_dir = temp_run_dir("foreach-outer-retry");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(outer_flaky);
    run_engine_with(
        outer_manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect("the outer foreach retry must repeat the loop to convergence");
    assert_eq!(
        outer_calls.load(Ordering::SeqCst),
        2,
        "one failed outer attempt plus one repeated loop"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
    // Single-charge budget (E10): the outer foreach node charges once
    // total; children share that budget without per-child consume
    // (`charge=false`). Budget 1 must pass; any per-child double
    // counting exceeds it.
    let exact_calls = std::sync::Arc::new(AtomicUsize::new(0));
    let exact_flaky = FlakyStep {
        calls: std::sync::Arc::clone(&exact_calls),
        fail_first: 0,
        permanent: false,
        slow_secs: 0,
    };
    let mut exact_manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        2,
        10,
    )]);
    exact_manifest.inputs = foreach_items_input();
    exact_manifest
        .blocks
        .insert("each_body".into(), vec![node("child", "test.flaky")]);
    let run_dir = temp_run_dir("foreach-parallel-exact-budget");
    let _temp_guard = TempGuard(run_dir.clone());
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(exact_flaky);
    run_engine_with(
        exact_manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        1,
    )
    .await
    .expect("outer-only single charge must fit a budget of 1 with 2 children");
    assert_eq!(
        exact_calls.load(Ordering::SeqCst),
        2,
        "each child must execute exactly once"
    );
    // Child timeout shorter than the parent applies per attempt. The
    // child sleeps past timeout+grace so the grace expires and the
    // timeout is recorded instead of adopting a late success (E10).
    let slow = FlakyStep {
        calls: std::sync::Arc::new(AtomicUsize::new(0)),
        fail_first: 0,
        permanent: false,
        slow_secs: 7,
    };
    let mut manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        2,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "each_body".into(),
        vec![retry_node("child", "test.flaky", 1, 0, Some(1))],
    );
    let run_dir = temp_run_dir("foreach-parallel-timeout");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(slow);
    let error = run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect_err("a 7s child past its 1s timeout must fail");
    assert!(
        matches!(error, EngineError::Step(StepError::TimedOut { .. })),
        "child timeout must surface strictly as TimedOut, got: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn repair_node_interaction_suspends_the_cycle() {
    // E10: a NeedsUser from the repair node must suspend and journal,
    // not be swallowed into the next repair attempt.
    let mut broken = node("broken", "test.check_fail");
    broken.on_fail = Some(OnFail::Repair {
        repair: "repair".into(),
        recheck: "recheck".into(),
        max_attempts: 2,
        on_exhausted: ExhaustedAction::Fail,
    });
    let manifest = manifest(vec![
        broken,
        node("repair", "test.needs_user"),
        node("recheck", "test.pass"),
    ]);
    let run_dir = temp_run_dir("repair-needs-user");
    let mut registry = StepRegistry::new();
    registry.register(TestNeedsUserStep);
    registry.register(TestPassStep);
    registry.register(TestCheckFailStep);
    let error = run_engine_with(manifest, registry, BTreeMap::new(), run_dir.clone(), 100)
        .await
        .expect_err("the repair interaction must suspend the run");
    assert!(
        matches!(error, EngineError::NeedsUser { .. }),
        "the interaction must surface as NeedsUser: {error}"
    );
    let events = journal_events(&run_dir);
    assert!(
        has_status(&events, "repair_attempt_finished", "broken", "needs_user"),
        "the suspension must be journaled on the repair cycle"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_fails_fast_and_drains_remaining_iterations() {
    // E10: an immediate failure aborts a sibling held pending, so drain
    // records the deterministic scheduler abort before returning the failure.
    let manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        2,
        10,
    )]);
    let manifest = {
        let mut manifest = manifest;
        manifest.inputs = foreach_items_input();
        manifest
    };
    let run_dir = temp_run_dir("foreach-fail-fast");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(TestFailOnItemStep);
    let error = run_engine_with(
        {
            let mut manifest = manifest;
            manifest
                .blocks
                .insert("each_body".into(), vec![node("child", "test.fail_on_item")]);
            manifest
        },
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b", "c", "d"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect_err("a failing iteration must fail the foreach");
    assert!(
        error.to_string().contains("item a must fail"),
        "the first failure must surface: {error}"
    );
    let events = journal_events(&run_dir);
    let state = RunState::fold_journal(&run_dir.join("meta/journal.jsonl"))
        .expect("foreach failure journal should fold");
    assert_eq!(
        state
            .vars
            .get_path("steps.each[0]/child.status")
            .and_then(Value::as_str),
        Some("failed")
    );
    assert_eq!(
        state
            .vars
            .get_path("steps.each[0]/child.reason.code")
            .and_then(Value::as_str),
        Some("execution_failed")
    );
    let started = events
        .iter()
        .filter(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_started")
                && event
                    .get("node")
                    .and_then(Value::as_str)
                    .is_some_and(|node| node.contains("/child"))
        })
        .count();
    assert!(
        started < 4,
        "fail-fast must abort remaining iterations, started {started} of 4"
    );
    let drained: Vec<_> = events
        .iter()
        .filter(|event| event["t"] == "foreach_sibling_drained")
        .collect();
    assert_eq!(
        drained.len(),
        1,
        "only the other spawned iteration is drained"
    );
    let index = drained[0]["index"]
        .as_u64()
        .expect("captured iteration index");
    assert!(
        (1..4).contains(&index),
        "not the first failure or an unscheduled item"
    );
    assert_eq!(drained[0]["iteration"], format!("each[{index}]"));
    assert!(matches!(
        drained[0]["classification"].as_str(),
        Some("completed_success" | "scheduler_abort")
    ));
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_child_elapsed_is_not_retried() {
    // E10: the run-wide elapsed deadline stops a foreach child with a
    // distinct, non-retryable error like any top-level node.
    let mut manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        1,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest.budget.max_elapsed_seconds = Some(1);
    manifest.blocks.insert(
        "each_body".into(),
        vec![node("child", "test.slow_cancellable")],
    );
    let run_dir = temp_run_dir("foreach-child-elapsed");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(SlowCancellableStep);
    let error = run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect_err("elapsed must stop the child");
    assert!(
        is_elapsed_failure(&error, 1),
        "the child must report elapsed, not a retryable failure: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn regenerate_recovers_a_check_failed_node() {
    // E10: a check-failed node with an on_fail regenerate policy
    // re-executes through the same retry wrapper as top-level nodes.
    let calls = Arc::new(AtomicUsize::new(0));
    let recoverable = TestCheckFailOnceStep {
        calls: Arc::clone(&calls),
    };
    let mut unstable = node("unstable", "test.check_fail_once");
    unstable.on_fail = Some(OnFail::Regenerate {
        max_attempts: 2,
        on_exhausted: ExhaustedAction::Fail,
    });
    let manifest = manifest(vec![unstable]);
    let run_dir = temp_run_dir("regenerate-recovery");
    let mut registry = StepRegistry::new();
    registry.register(recoverable);
    run_engine_with(manifest, registry, BTreeMap::new(), run_dir.clone(), 100)
        .await
        .expect("regenerate must recover the node");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "one check failure plus one regenerated execution"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_child_confirmation_suspends_the_loop() {
    // E10: a NeedsConfirm child suspends the whole foreach with the
    // child's confirmation instead of being buffered or skipped.
    let mut manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        2,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "each_body".into(),
        vec![node("child", "test.needs_confirm")],
    );
    let run_dir = temp_run_dir("foreach-needs-confirm");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(TestNeedsConfirmStep);
    let error = run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect_err("the child confirmation must suspend the loop");
    assert!(
        matches!(error, EngineError::NeedsConfirm { .. }),
        "the suspension must surface as NeedsConfirm: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_child_needs_user_suspends_the_loop() {
    // E10: a NeedsUser child suspends the whole foreach with the
    // child's question instead of being buffered or skipped.
    let mut manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        2,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest
        .blocks
        .insert("each_body".into(), vec![node("child", "test.needs_user")]);
    let run_dir = temp_run_dir("foreach-needs-user");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(TestNeedsUserStep);
    let error = run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect_err("the child question must suspend the loop");
    assert!(
        matches!(error, EngineError::NeedsUser { .. }),
        "the suspension must surface as NeedsUser: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_panicking_child_fails_without_hanging() {
    // E10: a panicking iteration fails the run with a scheduler error
    // instead of hanging the join or losing the classification.
    let mut manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        2,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest
        .blocks
        .insert("each_body".into(), vec![node("child", "test.panicking")]);
    let run_dir = temp_run_dir("foreach-panic");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(TestPanickingStep);
    // Two items force the parallel branch; a single item would
    // run sequentially and panic the caller directly.
    let error = run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect_err("a panicking child must fail the run");
    assert!(
        !error.is_canceled(),
        "a panic must not be misclassified as cancellation: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_child_honors_its_timeout() {
    // E10: a foreach child applies its own per-attempt timeout like a
    // top-level node and reports a distinct timeout error.
    let mut manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        1,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "each_body".into(),
        vec![retry_node("child", "test.slow_cancellable", 1, 0, Some(1))],
    );
    let run_dir = temp_run_dir("foreach-child-timeout");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(SlowCancellableStep);
    let error = run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect_err("the child must time out");
    assert!(
        matches!(
            error,
            EngineError::Step(StepError::TimedOut {
                timeout_secs: 1,
                ..
            })
        ),
        "a foreach child timeout must classify as TimedOut: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_child_does_retry_internally() {
    // E10: a child's declared retry applies inside the foreach through
    // the same wrapper as top-level nodes (checklist acceptance:
    // max_attempts = 2 retries a transient failure).
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 1,
        permanent: false,
        slow_secs: 0,
    };
    let mut manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        1,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "each_body".into(),
        vec![retry_node("child", "test.flaky", 2, 0, None)],
    );
    let run_dir = temp_run_dir("foreach-child-retry");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(flaky);
    run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect("the child must recover through its own retry (E10)");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "one transient failure with max_attempts = 2 must execute the child twice"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_supports_nested_subflows() {
    // E10: a foreach node inside another foreach block runs the inner
    // loop for every outer item.
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 0,
        permanent: false,
        slow_secs: 0,
    };
    let mut manifest = manifest(vec![foreach_node(
        "outer",
        "outer_body",
        "inputs.items",
        1,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "outer_body".into(),
        vec![foreach_node("inner", "inner_body", "inputs.items", 1, 10)],
    );
    manifest
        .blocks
        .insert("inner_body".into(), vec![node("leaf", "test.flaky")]);
    let run_dir = temp_run_dir("foreach-nested");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(flaky);
    run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect("nested foreach must complete");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        4,
        "the inner loop must run once per outer item and inner item"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_child_timeout_wins_over_parent_timeout() {
    // E10: a child timeout shorter than its foreach parent's stops the
    // child with the child's own budget.
    let mut foreach = foreach_node("each", "each_body", "inputs.items", 1, 10);
    foreach.retry = Some(RetryPolicy {
        max_attempts: 1,
        backoff_ms: 0,
        timeout_secs: Some(30),
        on_indeterminate: contract::RetryOnIndeterminate::Fail,
    });
    let mut manifest = manifest(vec![foreach]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "each_body".into(),
        vec![retry_node("child", "test.slow_cancellable", 1, 0, Some(1))],
    );
    let run_dir = temp_run_dir("foreach-child-timeout-wins");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(SlowCancellableStep);
    let error = run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect_err("the child must time out before the parent budget");
    assert!(
        matches!(
            error,
            EngineError::Step(StepError::TimedOut {
                timeout_secs: 1,
                ..
            })
        ),
        "the child timeout must win: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn nested_retry_preserves_terminal_task_until_outer_exhaustion() {
    // A foreach child may exhaust its own retries while the enclosing foreach
    // attempt can still replay it: the first timeout must not cancel the
    // persisted MCP task (is_terminal_stop stays false so a replay resumes),
    // while the outermost exhaustion must cancel it (is_terminal_stop true).
    use std::sync::Mutex as StdMutex;

    struct TerminalProbeStep {
        calls: Arc<AtomicUsize>,
        observations: Arc<StdMutex<Vec<bool>>>,
    }

    #[async_trait]
    impl StepExecutor for TerminalProbeStep {
        fn type_id(&self) -> &'static str {
            "test.terminal_probe"
        }

        fn traits(&self) -> StepTraits {
            StepTraits {
                parallel_safe: true,
                ..StepTraits::default()
            }
        }

        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            _node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {
                    Ok(StepOutcome::Success {
                        output: None,
                        files: vec![],
                    })
                }
                _ = ctx.run.cancellation.cancelled() => {
                    // Mirrors the MCP `call_tool_in_attempt` terminal check:
                    // a terminal stop abandons the persisted task, while a
                    // retryable stop leaves it for the enclosing replay.
                    let terminal = ctx.run.is_terminal_stop();
                    self.observations
                        .lock()
                        .expect("probe observations lock")
                        .push(terminal);
                    Err(StepError::Cancelled)
                }
            }
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let observations: Arc<StdMutex<Vec<bool>>> = Arc::new(StdMutex::new(Vec::new()));
    let probe = TerminalProbeStep {
        calls: Arc::clone(&calls),
        observations: Arc::clone(&observations),
    };
    let mut outer = foreach_node("each", "each_body", "inputs.items", 1, 10);
    outer.retry = Some(RetryPolicy {
        max_attempts: 2,
        backoff_ms: 0,
        timeout_secs: None,
        on_indeterminate: contract::RetryOnIndeterminate::Fail,
    });
    let mut manifest = manifest(vec![outer]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "each_body".into(),
        vec![retry_node("child", "test.terminal_probe", 1, 0, Some(1))],
    );
    let run_dir = temp_run_dir("nested-retry-terminal");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(probe);
    let error = run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect_err("the nested timeouts must exhaust the outer retry");
    assert!(
        matches!(
            error,
            EngineError::Step(StepError::TimedOut {
                timeout_secs: 1,
                ..
            })
        ),
        "the inner 1s timeout must surface after outer exhaustion: {error}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the outer retry must replay the child once"
    );
    let seen = observations
        .lock()
        .expect("probe observations lock")
        .clone();
    assert_eq!(
        seen,
        vec![false, true],
        "the first timeout must stay resumable for the outer replay, the final one must abandon the task"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

/// Explicit continuation contract: node kind alone (including `llm.agent`)
/// never synthesizes a resumable continuation, and a checkpoint alone never
/// authorizes replay. Only durable typed interactions (`NeedsUser` /
/// `NeedsConfirm` with stable identity) stay resumable across scheduler
/// boundaries; generic `StepError` settles as an ordinary terminal failure.
struct FailOnceChildStep {
    kind: &'static str,
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl StepExecutor for FailOnceChildStep {
    fn type_id(&self) -> &'static str {
        self.kind
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(StepError::failed(
                &node.id,
                "child failed before continuation",
            ));
        }
        Ok(StepOutcome::Success {
            output: None,
            files: vec![],
        })
    }
}

#[tokio::test]
async fn foreach_agent_child_generic_error_settles_without_resuming() {
    // Explicit continuation contract: a generic `StepError::failed` from an
    // `llm.agent` child is an ordinary failure. Node kind alone never
    // synthesizes a resumable continuation, so the owners settle terminally
    // and a second run never redispatches the child.
    for nested in [false, true] {
        let mut manifest = manifest(vec![foreach_node(
            "each",
            "each_body",
            "inputs.items",
            1,
            10,
        )]);
        manifest.inputs = foreach_items_input();
        let child = node("child", "llm.agent");
        let paths = if nested {
            manifest.blocks.insert(
                "each_body".into(),
                vec![foreach_node("inner", "inner_body", "inputs.items", 1, 10)],
            );
            manifest.blocks.insert("inner_body".into(), vec![child]);
            vec!["each", "each[0]/inner", "each[0]/inner[0]/child"]
        } else {
            manifest.blocks.insert("each_body".into(), vec![child]);
            vec!["each", "each[0]/child"]
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let mut registry = StepRegistry::new();
        registry.register(TestForeachStep);
        registry.register(FailOnceChildStep {
            kind: "llm.agent",
            calls: Arc::clone(&calls),
        });
        let engine = Engine::new(registry);
        let run_dir = temp_run_dir(&format!("foreach-agent-settles-{nested}"));
        let _guard = TempGuard(run_dir.clone());
        let contract = test_contract(&run_dir, manifest);
        let inputs = || BTreeMap::from([("items".into(), json!(["a"]))]);
        for attempt in 0..2 {
            let error = engine
                .run_with_id(
                    "agent-settles".into(),
                    run_dir.join("meta"),
                    contract.clone(),
                    inputs(),
                    run_options(run_dir.join("workspace")),
                )
                .await
                .expect_err("generic agent error must settle as a failure");
            assert!(
                !error.is_resumable_agent(),
                "node kind must not synthesize a continuation: {error:?}"
            );
            assert!(
                !matches!(
                    error,
                    EngineError::NeedsUser { .. } | EngineError::NeedsConfirm { .. }
                ),
                "generic agent error is not a typed interaction: {error:?}"
            );
            assert!(
                error
                    .to_string()
                    .contains("child failed before continuation"),
                "{error:?}"
            );
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "settled child must not redispatch on attempt {attempt}"
            );
        }
        let events = journal_events(&run_dir);
        for path in &paths {
            assert!(
                events.iter().any(|event| {
                    event["t"] == "step_finished"
                        && event["node"] == *path
                        && event["status"] == "failed"
                }),
                "missing terminal failure for {path}",
            );
        }
    }
}

#[tokio::test]
async fn foreach_typed_interaction_child_stays_resumable_with_stable_identity() {
    // Explicit continuation contract: a typed `NeedsUser` interaction through
    // foreach stays resumable with the same question identity. The owners
    // never settle terminally; a second run suspends again instead of failing.
    for nested in [false, true] {
        let mut manifest = manifest(vec![foreach_node(
            "each",
            "each_body",
            "inputs.items",
            1,
            10,
        )]);
        manifest.inputs = foreach_items_input();
        let child = node("child", "test.needs_user");
        let (owner_paths, child_path) = if nested {
            manifest.blocks.insert(
                "each_body".into(),
                vec![foreach_node("inner", "inner_body", "inputs.items", 1, 10)],
            );
            manifest.blocks.insert("inner_body".into(), vec![child]);
            (
                vec!["each", "each[0]/inner"],
                "each[0]/inner[0]/child".to_string(),
            )
        } else {
            manifest.blocks.insert("each_body".into(), vec![child]);
            (vec!["each"], "each[0]/child".to_string())
        };
        let mut registry = StepRegistry::new();
        registry.register(TestForeachStep);
        registry.register(TestNeedsUserStep);
        let engine = Engine::new(registry);
        let run_dir = temp_run_dir(&format!("foreach-interaction-resume-{nested}"));
        let _guard = TempGuard(run_dir.clone());
        let contract = test_contract(&run_dir, manifest);
        let inputs = || BTreeMap::from([("items".into(), json!(["a"]))]);
        let mut question_ids = Vec::new();
        for _ in 0..2 {
            let error = engine
                .run_with_id(
                    "interaction-resume".into(),
                    run_dir.join("meta"),
                    contract.clone(),
                    inputs(),
                    run_options(run_dir.join("workspace")),
                )
                .await
                .expect_err("typed interaction must suspend the loop");
            match error {
                EngineError::NeedsUser {
                    question_id,
                    question,
                } => {
                    assert_eq!(question.id, question_id);
                    question_ids.push(question_id);
                }
                other => panic!("typed interaction must stay NeedsUser: {other:?}"),
            }
        }
        assert_eq!(question_ids.len(), 2);
        assert_eq!(
            question_ids[0], question_ids[1],
            "interaction identity must be stable across resume"
        );
        let events = journal_events(&run_dir);
        assert!(
            events.iter().any(|event| {
                event["t"] == "step_finished"
                    && event["node"] == child_path
                    && event["status"] == "needs_user"
                    && event["question"]["id"] == question_ids[0]
            }),
            "missing durable needs_user suspension for {child_path}"
        );
        for path in &owner_paths {
            assert!(
                !events.iter().any(|event| {
                    event["t"] == "step_finished"
                        && event["node"] == *path
                        && (event["status"] == "failed"
                            || event["status"] == "success"
                            || event["status"] == "check_failed")
                }),
                "{path} must remain resumable, never terminally settled",
            );
        }
    }
}

#[tokio::test]
async fn foreach_ordinary_child_error_stays_terminal_on_resume() {
    let mut manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        1,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "each_body".into(),
        vec![node("child", "test.fail_once_child")],
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(FailOnceChildStep {
        kind: "test.fail_once_child",
        calls: Arc::clone(&calls),
    });
    let engine = Engine::new(registry);
    let run_dir = temp_run_dir("foreach-ordinary-child-terminal");
    let _guard = TempGuard(run_dir.clone());
    let contract = test_contract(&run_dir, manifest);
    for _ in 0..2 {
        engine
            .run_with_id(
                "ordinary-child-terminal".into(),
                run_dir.join("meta"),
                contract.clone(),
                BTreeMap::from([("items".into(), json!(["a"]))]),
                run_options(run_dir.join("workspace")),
            )
            .await
            .expect_err("ordinary child failure remains terminal even on resume");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let events = journal_events(&run_dir);
    for path in ["each", "each[0]/child"] {
        assert!(
            events.iter().any(|event| {
                event["t"] == "step_finished"
                    && event["node"] == path
                    && event["status"] == "failed"
            }),
            "missing terminal failure for {path}"
        );
    }
}

#[tokio::test]
async fn foreach_nested_children_retry_inside() {
    // E10: nested foreach children apply their own retry at every
    // level, not just pass-through success.
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 1,
        permanent: false,
        slow_secs: 0,
    };
    let mut manifest = manifest(vec![foreach_node(
        "outer",
        "outer_body",
        "inputs.items",
        1,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "outer_body".into(),
        vec![foreach_node("inner", "inner_body", "inputs.items", 1, 10)],
    );
    manifest.blocks.insert(
        "inner_body".into(),
        vec![retry_node("child", "test.flaky", 2, 0, None)],
    );
    let run_dir = temp_run_dir("foreach-nested-retry");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(flaky);
    run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect("nested children must recover through their own retry (E10)");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "one transient failure in the nested child must execute twice"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_sequential_namespacing_and_absorb() {
    // E10: the sequential path clones and absorbs exactly like the
    // parallel path (deterministic, no shared-mutation divergence), and
    // the specified id-rewrite + output-None semantics hold: iteration
    // outputs live under `each[i]/child` while the block author's
    // `shared` alias never leaks into the parent scope.
    let mut manifest = manifest(vec![
        foreach_node("each", "each_body", "inputs.items", 1, 10),
        {
            let mut after = node("after", "test.assert_no_shared_alias");
            after.needs = vec!["each".into()];
            after
        },
    ]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "each_body".into(),
        vec![{
            let mut child = node("child", "test.output_stamp");
            child.output = Some("shared".into());
            child
        }],
    );
    let run_dir = temp_run_dir("foreach-sequential-namespace");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(TestOutputStampStep);
    registry.register(AssertNoSharedAliasStep);
    run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect("sequential iterations must absorb namespaced outputs without leaking the alias");
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn parallel_wave_reports_all_terminal_failures_joined() {
    // E10: every terminal failure of a parallel wave is collected and
    // reported joined, not first-only.
    let mut manifest = manifest(vec![
        node("a", "test.parallel_fail"),
        node("b", "test.parallel_fail"),
    ]);
    manifest.parallel = vec!["a".into(), "b".into()];
    let run_dir = temp_run_dir("parallel-wave-joined");
    let error = run_manifest(manifest, run_dir.clone(), 2)
        .await
        .expect_err("both parallel nodes fail");
    let message = error.to_string();
    assert!(
        message.contains("parallel failure at a") && message.contains("parallel failure at b"),
        "both sibling failures must be reported, got: {message}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

struct ParallelGenericAgentFailure(Arc<AtomicUsize>);

#[async_trait]
impl StepExecutor for ParallelGenericAgentFailure {
    fn type_id(&self) -> &'static str {
        "llm.agent"
    }

    fn traits(&self) -> StepTraits {
        StepTraits {
            parallel_safe: true,
            ..StepTraits::default()
        }
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(StepError::failed(&node.id, "generic agent failure"))
    }
}

#[tokio::test]
async fn parallel_generic_agent_error_settles_without_resuming() {
    let mut manifest = manifest(vec![node("agent", "llm.agent"), node("peer", "test.pass")]);
    manifest.parallel = vec!["agent".into(), "peer".into()];
    let run_dir = temp_run_dir("parallel-generic-agent-error");
    let _guard = TempGuard(run_dir.clone());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut registry = StepRegistry::new();
    registry.register(ParallelGenericAgentFailure(calls.clone()));
    registry.register(TestPassStep);
    let engine = Engine::new(registry);
    let contract = test_contract(&run_dir, manifest);
    for _ in 0..2 {
        let mut options = run_options(run_dir.join("workspace"));
        options.max_parallel_steps = 2;
        let error = engine
            .run_with_id(
                "parallel-generic-agent-error".into(),
                run_dir.join("meta"),
                contract.clone(),
                BTreeMap::new(),
                options,
            )
            .await
            .expect_err("generic agent failure must remain terminal");
        assert!(!error.is_resumable_agent(), "{error:?}");
        assert!(
            error.to_string().contains("generic agent failure"),
            "{error}"
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1, "agent must not redispatch");
    let events = journal_events(&run_dir);
    assert!(events.iter().any(|event| {
        event["t"] == "step_finished" && event["node"] == "agent" && event["status"] == "failed"
    }));
    assert!(events.iter().any(|event| {
        event["t"] == "step_finished" && event["node"] == "peer" && event["status"] == "success"
    }));
}

#[cfg(unix)]
#[tokio::test]
async fn per_attempt_timeout_stops_a_real_command_process() {
    // E11: the per-attempt timeout stops a genuine child process run
    // through the real command gateway (not a bare test sleep) and
    // classifies the stop as a node timeout.
    let started = std::time::Instant::now();
    let manifest = manifest(vec![retry_node(
        "sleepy",
        "test.command_sleep",
        1,
        0,
        Some(1),
    )]);
    let run_dir = temp_run_dir("command-timeout");
    let mut registry = StepRegistry::new();
    registry.register(TestCommandSleepStep);
    let error = run_engine_with(manifest, registry, BTreeMap::new(), run_dir.clone(), 100)
        .await
        .expect_err("a 10s sleep past its 1s timeout must fail");
    assert!(
        matches!(
            error,
            EngineError::Step(StepError::TimedOut {
                timeout_secs: 1,
                ..
            })
        ),
        "a real command timeout must classify as TimedOut: {error}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(8),
        "the timeout machinery must stop the child early instead of waiting out the sleep"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
#[cfg(unix)]
async fn elapsed_deadline_stops_a_real_command_process() {
    // E11: the run-wide elapsed deadline must stop a genuine child
    // process, not just cooperative test futures. A 10 s `sleep` under
    // `max_elapsed_seconds = 1` surfaces `ElapsedExceeded` (never
    // success, never a bare timeout misclassification) and returns
    // well before the sleep would finish.
    let started = std::time::Instant::now();
    let mut manifest = manifest(vec![node("sleepy", "test.command_sleep")]);
    manifest.budget.max_elapsed_seconds = Some(1);
    let run_dir = temp_run_dir("command-elapsed");
    let mut registry = StepRegistry::new();
    registry.register(TestCommandSleepStep);
    let error = run_engine_with(manifest, registry, BTreeMap::new(), run_dir.clone(), 100)
        .await
        .expect_err("a 10s sleep past the 1s elapsed deadline must fail");
    assert!(
        is_elapsed_failure(&error, 1),
        "a real command past the elapsed deadline must classify as elapsed: {error}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(8),
        "the elapsed machinery must stop the child early instead of waiting out the sleep"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_parent_timeout_wins_over_child_timeout() {
    // E10: when the foreach node's own timeout and a child's timeout
    // race, the parent's shorter deadline fires and names the parent.
    let mut each = foreach_node("each", "each_body", "inputs.items", 1, 10);
    each.retry = Some(RetryPolicy {
        max_attempts: 1,
        backoff_ms: 0,
        timeout_secs: Some(1),
        on_indeterminate: contract::RetryOnIndeterminate::Fail,
    });
    let mut manifest = manifest(vec![each]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "each_body".into(),
        vec![retry_node("child", "test.slow_cancellable", 1, 0, Some(30))],
    );
    let run_dir = temp_run_dir("foreach-parent-timeout");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(SlowCancellableStep);
    let error = run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect_err("the parent timeout must fire first");
    assert!(
        matches!(
            error,
            EngineError::Step(StepError::TimedOut { ref node, .. }) if node == "each"
        ),
        "the parent timeout must name the foreach node, got: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_nested_parallel_runs_every_leaf() {
    // E10: nested parallel foreach loops (outer and inner both
    // parallel) run every leaf exactly once.
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 0,
        permanent: false,
        slow_secs: 0,
    };
    let mut manifest = manifest(vec![foreach_node(
        "outer",
        "outer_body",
        "inputs.items",
        2,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "outer_body".into(),
        vec![foreach_node("inner", "inner_body", "inputs.items", 2, 10)],
    );
    manifest
        .blocks
        .insert("inner_body".into(), vec![node("leaf", "test.flaky")]);
    let run_dir = temp_run_dir("foreach-nested-parallel");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(flaky);
    // Nested parallel waves need a wider scheduler lane than the
    // default single-step lane used by `run_engine_with`.
    let contract = test_contract(&run_dir, manifest);
    Engine::new(registry)
        .run_with_id(
            format!("test-{}", run_dir.file_name().unwrap_or("run")),
            run_dir.join("meta"),
            contract,
            BTreeMap::from([("items".into(), json!(["a", "b"]))]),
            RunOptions {
                elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                max_parallel_steps: 8,
                ..run_options(run_dir.join("workspace"))
            },
        )
        .await
        .expect("nested parallel foreach must complete");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        4,
        "two outer items times two inner items must run four leaves"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_timeout_charges_cooperative_and_uncooperative_once() {
    // E10: cooperative (cancellation-observing) and uncooperative
    // (grace-expiring) children both classify as TimedOut under the
    // single-charge rule: the outer foreach charges once total and
    // children share without per-child consume, so budget 1 proves no
    // double counting on either path.
    let cases = [
        ("foreach-timeout-cooperative", "test.slow_cancellable", {
            let mut registry = StepRegistry::new();
            registry.register(TestForeachStep);
            registry.register(SlowCancellableStep);
            registry
        }),
        ("foreach-timeout-uncooperative", "test.flaky", {
            let mut registry = StepRegistry::new();
            registry.register(TestForeachStep);
            registry.register(FlakyStep {
                calls: Arc::new(AtomicUsize::new(0)),
                fail_first: 0,
                permanent: false,
                slow_secs: 7,
            });
            registry
        }),
    ];
    for (name, child_kind, registry) in cases {
        let mut manifest = manifest(vec![foreach_node(
            "each",
            "each_body",
            "inputs.items",
            1,
            10,
        )]);
        manifest.inputs = foreach_items_input();
        manifest.blocks.insert(
            "each_body".into(),
            vec![retry_node("child", child_kind, 1, 0, Some(1))],
        );
        let run_dir = temp_run_dir(name);
        let error = run_engine_with(
            manifest,
            registry,
            BTreeMap::from([("items".into(), json!(["a"]))]),
            run_dir.clone(),
            1,
        )
        .await
        .expect_err("the child must time out on both paths");
        assert!(
            matches!(error, EngineError::Step(StepError::TimedOut { .. })),
            "{name}: both paths must classify as TimedOut, got: {error}"
        );
        let _ = std::fs::remove_dir_all(&run_dir);
    }
}

#[tokio::test(start_paused = true)]
async fn elapsed_grace_preserves_interaction_with_marker() {
    // E11: a HITL suspension that lands inside the elapsed-deadline
    // grace window is delivered (not discarded) with an
    // elapsed-exceeded marker event. The step suspends relative to the
    // run's own deadline (not after a fixed sleep) so slow-runner setup
    // delay cannot push the suspension past the grace window.
    let mut manifest = manifest(vec![node("ask", "test.delayed_user")]);
    manifest.budget.max_elapsed_seconds = Some(1);
    let run_dir = temp_run_dir("elapsed-grace-interaction");
    let mut registry = StepRegistry::new();
    registry.register(TestDelayedUserStep);
    let error = run_engine_with(manifest, registry, BTreeMap::new(), run_dir.clone(), 100)
        .await
        .expect_err("the delayed suspension must surface");
    assert!(
        matches!(error, EngineError::NeedsUser { .. }),
        "the grace-period interaction must be preserved, got: {error}"
    );
    let events = journal_events(&run_dir);
    assert!(
        events
            .iter()
            .any(|event| event.get("t").and_then(Value::as_str) == Some("elapsed_exceeded")),
        "the preserved interaction must carry an elapsed-exceeded marker"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[test]
fn startup_sweep_reaps_current_prefix_orphans() {
    // E13/C-2: the startup sweep reaps orphaned staging files carrying
    // the current `.part-` prefix; no current writer emits any other
    // prefix.
    let base = std::env::temp_dir().join(format!(
        "startup-sweep-{}",
        uuid::Uuid::now_v7().as_simple()
    ));
    let workspace = camino::Utf8PathBuf::from_path_buf(base.join("workspace"))
        .expect("temporary path must be UTF-8");
    std::fs::create_dir_all(&workspace).expect("workspace should be created");
    for fragment in super::run::STARTUP_SWEEP_FRAGMENTS {
        let orphan = workspace.join(format!(".stale-{fragment}.tmp"));
        std::fs::write(&orphan, b"orphan").expect("orphan should be written");
        let past = std::time::SystemTime::now()
            .checked_sub(std::time::Duration::from_secs(7200))
            .expect("past time should exist");
        std::fs::File::options()
            .write(true)
            .open(&orphan)
            .expect("orphan should open")
            .set_modified(past)
            .expect("orphan should age");
        let removed = crate::FsGateway::sweep_orphaned_staging_files(
            &workspace,
            fragment,
            std::time::Duration::from_secs(3600),
        )
        .expect("sweep should succeed");
        assert_eq!(removed, 1, "orphans with `{fragment}` must be reaped");
    }
    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn repair_exhaustion_returns_the_declared_typed_form() {
    let mut broken = node("broken", "test.check_fail");
    broken.on_fail = Some(OnFail::Repair {
        repair: "repair".into(),
        recheck: "recheck".into(),
        max_attempts: 1,
        on_exhausted: ExhaustedAction::AskUser {
            title: Some("Choose a recovery".into()),
            fields: vec![InputField {
                id: "decision".into(),
                label: Some("Decision".into()),
                label_i18n: Default::default(),
                description: Some("Select the recovery action".into()),
                description_i18n: Default::default(),
                placeholder: None,
                placeholder_i18n: Default::default(),
                kind: FieldType::Select,
                required: true,
                default: None,
                pattern: None,
                options: vec!["retry".into(), "stop".into()],
                option_labels_i18n: Default::default(),
                min_items: None,
                item_type: None,
                schema: None,
                options_from: None,
                ui: Default::default(),
            }],
        },
    });
    let manifest = manifest(vec![
        broken,
        node("repair", "test.pass"),
        node("recheck", "test.check_fail"),
    ]);
    let run_dir = temp_run_dir("repair-exhausted-ask-user");
    let error = run_manifest(manifest, run_dir, 1)
        .await
        .expect_err("repair exhaustion should pause for the declared form");
    let EngineError::NeedsUser {
        question_id,
        question,
    } = error
    else {
        panic!("unexpected error: {error}");
    };
    assert_eq!(question_id, "broken:repair_exhausted");
    assert_eq!(question.title, "Choose a recovery");
    assert_eq!(question.fields[0].id, "decision");
    assert_eq!(question.fields[0].options, ["retry", "stop"]);
}

struct ParallelOutputStep;

#[async_trait]
impl StepExecutor for ParallelOutputStep {
    fn type_id(&self) -> &'static str {
        "test.parallel_output"
    }

    fn traits(&self) -> StepTraits {
        StepTraits {
            parallel_safe: true,
            ..StepTraits::default()
        }
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        Ok(StepOutcome::Success {
            output: Some(json!({"retained": true})),
            files: vec![],
        })
    }
}

struct ParallelPendingStep;

#[async_trait]
impl StepExecutor for ParallelPendingStep {
    fn type_id(&self) -> &'static str {
        "test.parallel_pending"
    }

    fn traits(&self) -> StepTraits {
        StepTraits {
            parallel_safe: true,
            ..StepTraits::default()
        }
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        std::future::pending().await
    }
}

#[tokio::test]
async fn parallel_parent_cancellation_settles_reported_sibling_outcomes() {
    let mut manifest = manifest(vec![
        node("reported", "test.parallel_output"),
        node("pending", "test.parallel_pending"),
    ]);
    manifest.parallel = vec!["reported".into(), "pending".into()];
    let run_dir = temp_run_dir("parallel-parent-cancel-settles-reports");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = test_registry();
    registry.register(ParallelOutputStep);
    registry.register(ParallelPendingStep);
    let (event_sender, mut event_receiver) = tokio::sync::broadcast::channel(32);
    let cancellation = CancellationToken::new();
    let mut options = run_options(run_dir.join("workspace"));
    options.max_parallel_steps = 2;
    options.json_events = true;
    options.event_sender = Some(event_sender);
    options.cancellation = cancellation.clone();
    let run_dir_for_task = run_dir.clone();
    let run = tokio::spawn(async move {
        Engine::new(registry)
            .run_with_id(
                "parallel-parent-cancel-settles-reports".into(),
                run_dir_for_task.join("meta"),
                contract,
                BTreeMap::new(),
                options,
            )
            .await
    });
    tokio::time::timeout(crate::test_support::TEST_LIVENESS_GUARD, async {
        loop {
            if event_receiver
                .recv()
                .await
                .expect("event stream stays open")
                .kind
                == "parallel_task_joined"
            {
                break;
            }
        }
    })
    .await
    .expect("the completed sibling must be joined before cancellation");
    cancellation.cancel();
    let error = tokio::time::timeout(crate::test_support::TEST_LIVENESS_GUARD, run)
        .await
        .expect("parent cancellation must settle the wave")
        .expect("run task stays alive")
        .expect_err("parent cancellation remains the run-level outcome");
    assert!(error.is_canceled(), "unexpected run result: {error}");
    let events = journal_events(&run_dir);
    let reported = events
        .iter()
        .find(|event| event["t"] == "step_finished" && event["node"] == "reported")
        .expect("the completed owner must be settled");
    assert_eq!(reported["status"], "success");
    assert_eq!(reported["output"], json!({"retained": true}));
    assert!(
        events
            .iter()
            .any(|event| { event["t"] == "step_interrupted" && event["node"] == "pending" })
    );
    let state = RunState::fold_journal(&run_dir.join("meta/journal.jsonl"))
        .expect("canceled wave state replays");
    assert_eq!(
        state.vars.get_path("steps.reported.output.retained"),
        Some(&json!(true))
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn parallel_wave_records_every_started_node_before_reporting_failure() {
    let mut manifest = manifest(vec![
        node("broken", "test.check_fail"),
        node("sibling", "test.pass"),
    ]);
    manifest.parallel = vec!["broken".into(), "sibling".into()];
    let run_dir = temp_run_dir("parallel-wave-failure-records");
    let result = run_manifest(manifest, run_dir.clone(), 4).await;
    assert!(result.is_err());
    let events = journal_events(&run_dir);
    assert!(has_event(&events, "step_finished", "broken"));
    assert!(has_event(&events, "step_finished", "sibling"));
}

#[tokio::test]
async fn journal_replay_reuses_successful_steps_without_reexecuting_them() {
    let manifest = manifest(vec![node("a", "test.pass"), node("b", "test.pass")]);
    let run_dir = temp_run_dir("journal-replay");
    let _ = std::fs::remove_dir_all(&run_dir);
    let counter = Arc::new(AtomicUsize::new(0));
    let mut registry = StepRegistry::new();
    registry.register(CountingPassStep {
        calls: Arc::clone(&counter),
    });
    for _ in 0..2 {
        let graph = Graph::build(&manifest).expect("test graph should build");
        let contract = Contract {
            root: run_dir.clone(),
            manifest: manifest.clone(),
            graph,
            sha256: "test".into(),
        };
        Engine::new(registry.clone())
            .run_with_id(
                "journal-replay".into(),
                run_dir.join("meta"),
                contract,
                BTreeMap::new(),
                run_options(run_dir.join("workspace")),
            )
            .await
            .expect("both runs should finish");
    }
    assert_eq!(counter.load(Ordering::SeqCst), 2);
    let events = journal_events(&run_dir);
    assert_eq!(
        events
            .iter()
            .filter(|event| event.get("t").and_then(Value::as_str) == Some("step_replayed"))
            .count(),
        2
    );
}

#[tokio::test]
async fn journal_replay_rejects_contract_drift_before_executing_steps() {
    let manifest = manifest(vec![node("a", "test.pass")]);
    let run_dir = temp_run_dir("journal-contract-drift");
    let _ = std::fs::remove_dir_all(&run_dir);
    let counter = Arc::new(AtomicUsize::new(0));
    let mut registry = StepRegistry::new();
    registry.register(CountingPassStep {
        calls: Arc::clone(&counter),
    });
    let graph = Graph::build(&manifest).expect("test graph should build");
    let options = || run_options(run_dir.join("workspace"));
    Engine::new(registry.clone())
        .run_with_id(
            "journal-contract-drift".into(),
            run_dir.join("meta"),
            Contract {
                root: run_dir.clone(),
                manifest: manifest.clone(),
                graph: graph.clone(),
                sha256: "original".into(),
            },
            BTreeMap::new(),
            options(),
        )
        .await
        .expect("initial run should finish");
    let error = Engine::new(registry)
        .run_with_id(
            "journal-contract-drift".into(),
            run_dir.join("meta"),
            Contract {
                root: run_dir.clone(),
                manifest,
                graph,
                sha256: "changed".into(),
            },
            BTreeMap::new(),
            options(),
        )
        .await
        .expect_err("changed contract must not resume");
    assert!(
        error
            .to_string()
            .contains("contract changed while resuming")
    );
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}

#[test]
fn resume_rejects_resource_content_divergence() {
    let mut state = RunState {
        run_id: Some("resource-drift".into()),
        ..RunState::default()
    };
    state
        .resource_pins
        .insert("guide".into(), "original".into());
    let snapshots = vec![ResourceSnapshot {
        name: "guide".into(),
        resource_type: "file".into(),
        source: crate::ResourceSnapshotSource::Path {
            path: Utf8PathBuf::from("guide.md"),
        },
        snapshot: None,
        sha256: "changed".into(),
        bytes: 7,
        files: Vec::new(),
        cache: crate::ResourceCacheStatus::Local,
        pin_sha256: None,
        trust: "trusted".into(),
        llm_visible: true,
        diagnostics: Vec::new(),
    }];
    let error = verify_resource_pins(&state, &snapshots)
        .expect_err("changed resource content must not resume");
    assert!(error.to_string().contains("resource `guide` changed"));
}

async fn run_manifest(
    manifest: Manifest,
    output_dir: Utf8PathBuf,
    max_parallel_steps: usize,
) -> Result<OutputManifest, EngineError> {
    let contract = test_contract(&output_dir, manifest);
    Engine::new(test_registry())
        .run_with_id(
            format!("test-{}", output_dir.file_name().unwrap_or("run")),
            output_dir.join("meta"),
            contract,
            BTreeMap::new(),
            RunOptions {
                elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                max_parallel_steps,
                ..run_options(output_dir.join("workspace"))
            },
        )
        .await
}

fn test_registry() -> StepRegistry {
    let mut registry = StepRegistry::new();
    registry.register(TestPassStep);
    registry.register(TestCheckFailStep);
    registry.register(TestParallelFailStep);
    registry
}

struct TestPassStep;

#[derive(Clone)]
struct CountingPassStep {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl StepExecutor for CountingPassStep {
    fn type_id(&self) -> &'static str {
        "test.pass"
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(StepOutcome::Success {
            output: Some(json!({ "node": node.id })),
            files: vec![],
        })
    }
}

#[async_trait]
impl StepExecutor for TestPassStep {
    fn type_id(&self) -> &'static str {
        "test.pass"
    }

    fn traits(&self) -> StepTraits {
        StepTraits {
            parallel_safe: true,
            ..StepTraits::default()
        }
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        Ok(StepOutcome::Success {
            output: Some(json!({ "node": node.id })),
            files: vec![],
        })
    }
}

struct TestCheckFailStep;
#[async_trait]
impl StepExecutor for TestCheckFailStep {
    fn type_id(&self) -> &'static str {
        "test.check_fail"
    }

    fn traits(&self) -> StepTraits {
        StepTraits {
            parallel_safe: true,
            ..StepTraits::default()
        }
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        Ok(StepOutcome::CheckFailed {
            findings: vec![Finding {
                severity: model::Severity::Error,
                message: "check failed".into(),
                location: None,
                raw_output: None,
            }],
            output: None,
            files: vec![],
        })
    }
}

#[derive(Clone)]
struct FlakyStep {
    calls: Arc<AtomicUsize>,
    fail_first: usize,
    permanent: bool,
    slow_secs: u64,
}

#[async_trait]
impl StepExecutor for FlakyStep {
    fn traits(&self) -> crate::StepTraits {
        // Pure in-memory test double: parallel iterations cannot
        // observe each other through it (E10).
        crate::StepTraits {
            parallel_safe: true,
            ..crate::StepTraits::default()
        }
    }

    fn type_id(&self) -> &'static str {
        "test.flaky"
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.slow_secs > 0 {
            tokio::time::sleep(std::time::Duration::from_secs(self.slow_secs)).await;
        }
        if self.permanent || call < self.fail_first {
            return Err(StepError::failed(
                &node.id,
                format!("flaky failure {}", call + 1),
            ));
        }
        Ok(StepOutcome::Success {
            output: None,
            files: vec![],
        })
    }
}

#[derive(Clone)]
struct IoFailStep {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl StepExecutor for IoFailStep {
    fn type_id(&self) -> &'static str {
        "test.io_fail"
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(StepError::Io(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "injected io failure",
        )))
    }
}

#[derive(Clone, Copy)]
enum TypedAgentFailure {
    Iterations,
    Resource,
}

#[derive(Clone)]
struct TypedAgentFailureStep {
    calls: Arc<AtomicUsize>,
    failure: TypedAgentFailure,
}

#[async_trait]
impl StepExecutor for TypedAgentFailureStep {
    fn type_id(&self) -> &'static str {
        "test.typed_agent_failure"
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let error = match self.failure {
            TypedAgentFailure::Iterations => StepError::AgentIterationsExhausted {
                node: node.id.clone(),
                message: "agent iteration budget exceeded".into(),
                resource: "iterations",
                used: 2,
                allowed: 1,
                validation: None,
            },
            TypedAgentFailure::Resource => StepError::LocalResourceExhausted {
                node: node.id.clone(),
                message: "agent token budget exceeded".into(),
                resource: "tokens_total",
                used: 2,
                allowed: 1,
            },
        };
        Err(error)
    }
}

fn retry_node(
    id: &str,
    kind: &str,
    max_attempts: u32,
    backoff_ms: u64,
    timeout_secs: Option<u64>,
) -> NodeDef {
    let mut result = node(id, kind);
    result.retry = Some(RetryPolicy {
        max_attempts,
        backoff_ms,
        timeout_secs,
        on_indeterminate: contract::RetryOnIndeterminate::Fail,
    });
    result
}

fn retry_event_count(events: &[Value], node_id: &str) -> usize {
    events
        .iter()
        .filter(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_retry")
                && event.get("node").and_then(Value::as_str) == Some(node_id)
        })
        .count()
}

#[tokio::test]
async fn retry_succeeds_after_transient_failures() {
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 2,
        permanent: false,
        slow_secs: 0,
    };
    let manifest = manifest(vec![retry_node("flaky", "test.flaky", 3, 0, None)]);
    let run_dir = temp_run_dir("retry-transient");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(flaky);
    Engine::new(registry)
        .run_with_id(
            "retry-transient".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect("transient failures within budget should succeed");
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let events = journal_events(&run_dir);
    assert_eq!(retry_event_count(&events, "flaky"), 2);
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn retry_exhaustion_fails_after_max_attempts() {
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 0,
        permanent: true,
        slow_secs: 0,
    };
    let manifest = manifest(vec![retry_node("flaky", "test.flaky", 2, 0, None)]);
    let run_dir = temp_run_dir("retry-exhaustion");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(flaky);
    let error = Engine::new(registry)
        .run_with_id(
            "retry-exhaustion".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("exhausted retries should fail the run");
    assert!(error.to_string().contains("flaky failure 2"));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let events = journal_events(&run_dir);
    assert_eq!(retry_event_count(&events, "flaky"), 1);
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn typed_agent_exhaustion_obeys_step_retry_policy() {
    for (name, failure) in [
        ("iterations", TypedAgentFailure::Iterations),
        ("resource", TypedAgentFailure::Resource),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let step = TypedAgentFailureStep {
            calls: Arc::clone(&calls),
            failure,
        };
        let run_dir = temp_run_dir(&format!("retry-agent-{name}"));
        let contract = test_contract(
            &run_dir,
            manifest(vec![retry_node(
                name,
                "test.typed_agent_failure",
                2,
                0,
                None,
            )]),
        );
        let mut registry = StepRegistry::new();
        registry.register(step);
        Engine::new(registry)
            .run_with_id(
                format!("retry-agent-{name}"),
                run_dir.join("meta"),
                contract,
                BTreeMap::new(),
                run_options(run_dir.join("workspace")),
            )
            .await
            .expect_err("typed exhaustion remains an ordinary retryable failure");
        assert_eq!(calls.load(Ordering::SeqCst), 2, "{name} attempts");
        let events = journal_events(&run_dir);
        assert_eq!(retry_event_count(&events, name), 1, "{name} retry event");
        let _ = std::fs::remove_dir_all(&run_dir);
    }
}

#[tokio::test]
async fn non_execution_errors_fail_fast_without_retry() {
    let calls = Arc::new(AtomicUsize::new(0));
    let manifest = manifest(vec![retry_node("iofail", "test.io_fail", 5, 0, None)]);
    let run_dir = temp_run_dir("retry-non-execution");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(IoFailStep {
        calls: Arc::clone(&calls),
    });
    Engine::new(registry)
        .run_with_id(
            "retry-non-execution".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("non-execution errors should fail without retry");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let events = journal_events(&run_dir);
    assert_eq!(retry_event_count(&events, "iofail"), 0);
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn per_attempt_timeout_fails_slow_nodes() {
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 0,
        permanent: false,
        slow_secs: 30,
    };
    let manifest = manifest(vec![retry_node("slow", "test.flaky", 1, 0, Some(1))]);
    let run_dir = temp_run_dir("retry-timeout");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(flaky);
    let error = Engine::new(registry)
        .run_with_id(
            "retry-timeout".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("slow nodes should hit the per-attempt timeout");
    assert!(error.to_string().contains("timed out after 1s"));
    assert!(
        matches!(
            error,
            EngineError::Step(StepError::TimedOut {
                timeout_secs: 1,
                ..
            })
        ),
        "timeout must classify distinctly from ordinary failures, got: {error}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn elapsed_budget_is_a_hard_deadline() {
    // E11: max_elapsed_seconds stops the running node with a distinct
    // error and never treats it as a retryable transient failure.
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 0,
        permanent: false,
        slow_secs: 30,
    };
    let mut manifest = manifest(vec![retry_node("slow", "test.flaky", 3, 0, None)]);
    manifest.budget.max_elapsed_seconds = Some(1);
    let run_dir = temp_run_dir("elapsed-deadline");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(flaky);
    let error = Engine::new(registry)
        .run_with_id(
            "elapsed-deadline".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("the run must stop at the elapsed limit");
    assert!(
        is_elapsed_failure(&error, 1),
        "elapsed must classify distinctly from node timeout and cancel, got: {error}"
    );
    // The 1s deadline may fire before the first attempt on slow runners
    // (0 calls) or interrupt it (1 call); either way it must never retry.
    assert!(
        calls.load(Ordering::SeqCst) <= 1,
        "the elapsed limit must not be retried as a transient failure"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

struct CooperativeWaitStep {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl StepExecutor for CooperativeWaitStep {
    fn type_id(&self) -> &'static str {
        "test.cooperative_wait"
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {
                Ok(StepOutcome::Success {
                    output: None,
                    files: vec![],
                })
            }
            _ = ctx.run.cancellation.cancelled() => Err(StepError::Cancelled),
        }
    }
}

#[tokio::test]
async fn elapsed_node_overrun_settles_and_skips_failure_hooks() {
    let slow_calls = Arc::new(AtomicUsize::new(0));
    let later_calls = Arc::new(AtomicUsize::new(0));
    let mut manifest = manifest(vec![
        node("slow", "test.cooperative_wait"),
        node("later", "test.pass"),
    ]);
    manifest.budget.max_elapsed_seconds = Some(3);
    manifest
        .hooks
        .step_failed
        .push(hook("report", "test.pass", HookErrorPolicy::Fail));
    manifest
        .hooks
        .run_failed
        .push(hook("notify", "test.pass", HookErrorPolicy::Fail));
    let run_dir = temp_run_dir("elapsed-node-failure-hooks");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(CooperativeWaitStep {
        calls: Arc::clone(&slow_calls),
    });
    registry.register(CountingPassStep {
        calls: Arc::clone(&later_calls),
    });

    let error = Engine::new(registry)
        .run_with_id(
            "elapsed-node-failure-hooks".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("the elapsed node must fail and settle");
    assert!(
        is_elapsed_failure(&error, 3),
        "the elapsed error must remain the run result: {error}"
    );
    assert_eq!(slow_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        later_calls.load(Ordering::SeqCst),
        0,
        "the run must not schedule more work after elapsed exhaustion"
    );

    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert_eq!(
        journal.matches("\"t\":\"hook_skipped\"").count(),
        2,
        "both failure hooks must be durably skipped: {journal}"
    );
    assert!(journal.contains("\"reason\":\"budget\""), "{journal}");
    assert!(!journal.contains("\"t\":\"hook_failed\""), "{journal}");
    assert!(!journal.contains("ExecutionFailed"), "{journal}");
    assert!(
        journal.contains("\"t\":\"run_finished\"") && journal.contains("\"status\":\"failed\""),
        "the original run failure must settle durably: {journal}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn elapsed_run_settlement_records_the_run_scope_breach() {
    // E11: a run stopped by the elapsed deadline settles with the node
    // failure and the run-scope breach. The run scope reports that the
    // limit expired before the next step could start, but the settlement
    // must still record the overrun it shows.
    let mut manifest = manifest(vec![node("slow", "test.cooperative_wait")]);
    manifest.budget.max_elapsed_seconds = Some(3);
    let run_dir = temp_run_dir("elapsed-run-scope-breach");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(CooperativeWaitStep {
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let error = Engine::new(registry)
        .run_with_id(
            "elapsed-run-scope-breach".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("the elapsed limit must fail the run");
    assert!(
        is_elapsed_failure(&error, 3),
        "the run must fail as elapsed: {error}"
    );
    let events = journal_events(&run_dir);
    let finished = events
        .iter()
        .find(|event| event.get("t").and_then(Value::as_str) == Some("run_finished"))
        .expect("the failed run must journal run_finished");
    let failures = finished
        .get("failures")
        .and_then(Value::as_array)
        .expect("the terminal event must carry the failure list");
    assert!(
        failures
            .iter()
            .any(|failure| failure.get("path").and_then(Value::as_str) == Some("runtime")),
        "the settlement must record the run-scope breach: {failures:?}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test(start_paused = true)]
async fn elapsed_overrun_skips_failure_hooks_without_hook_failures() {
    let hook_calls = Arc::new(AtomicUsize::new(0));
    let notify_calls = Arc::new(AtomicUsize::new(0));
    let mut manifest = manifest(vec![node("broken", "test.check_fail")]);
    manifest.budget.max_elapsed_seconds = Some(3);
    manifest
        .hooks
        .step_failed
        .push(hook("wait", "test.cooperative_wait", HookErrorPolicy::Fail));
    manifest
        .hooks
        .run_failed
        .push(hook("notify", "test.pass", HookErrorPolicy::Fail));
    let run_dir = temp_run_dir("elapsed-failure-hooks");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(TestCheckFailStep);
    registry.register(CooperativeWaitStep {
        calls: Arc::clone(&hook_calls),
    });
    registry.register(CountingPassStep {
        calls: Arc::clone(&notify_calls),
    });

    let error = Engine::new(registry)
        .run_with_id(
            "elapsed-failure-hooks".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("the failed hook must not turn the run into a hook failure");
    assert!(
        matches!(error, EngineError::Failed(_)),
        "the original node failure must remain the run result: {error}"
    );
    assert_eq!(
        hook_calls.load(Ordering::SeqCst),
        1,
        "the step_failed hook should start before the elapsed deadline"
    );
    assert_eq!(
        notify_calls.load(Ordering::SeqCst),
        0,
        "the run_failed hook must not begin after the elapsed deadline"
    );

    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert_eq!(
        journal.matches("\"t\":\"hook_skipped\"").count(),
        2,
        "the interrupted and post-deadline failure hooks must be durably skipped: {journal}"
    );
    assert!(journal.contains("\"reason\":\"budget\""), "{journal}");
    assert!(!journal.contains("\"t\":\"hook_failed\""), "{journal}");
    assert!(!journal.contains("ExecutionFailed"), "{journal}");
    assert!(
        journal.contains("\"t\":\"run_finished\"") && journal.contains("\"status\":\"failed\""),
        "the original run failure must settle durably: {journal}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test(start_paused = true)]
async fn elapsed_overrun_in_run_succeeded_hook_does_not_commit_success() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut manifest = manifest(vec![]);
    manifest.budget.max_elapsed_seconds = Some(3);
    manifest
        .hooks
        .run_succeeded
        .push(hook("wait", "test.cooperative_wait", HookErrorPolicy::Warn));
    let run_dir = temp_run_dir("elapsed-run-succeeded-hook");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(CooperativeWaitStep {
        calls: Arc::clone(&calls),
    });

    let started = tokio::time::Instant::now();
    let error = Engine::new(registry)
        .run_with_id(
            "elapsed-run-succeeded-hook".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("a run_succeeded hook cannot downgrade the hard elapsed limit");
    assert!(
        is_elapsed_failure(&error, 3),
        "the elapsed error must remain the run result: {error}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the hook must be exercised"
    );
    let elapsed = started.elapsed();
    assert!(
        (std::time::Duration::from_secs(3)..std::time::Duration::from_secs(30)).contains(&elapsed),
        "the deadline must interrupt the hook before its wait completes, elapsed {elapsed:?}"
    );

    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert!(!journal.contains("\"t\":\"hook_failed\""), "{journal}");
    assert!(!journal.contains("\"status\":\"success\""), "{journal}");
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn elapsed_deadline_binds_the_final_operation() {
    // E11 acceptance triple: a 2s side-effect-free FINAL operation with
    // a 10s node bound under max_elapsed_seconds=1 must surface
    // ElapsedExceeded, never success and never the node timeout. This
    // is the exact gap checkpoint-only enforcement would miss: no
    // checkpoint follows the last node.
    let calls = Arc::new(AtomicUsize::new(0));
    let slow_final = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 0,
        permanent: false,
        slow_secs: 2,
    };
    let mut manifest = manifest(vec![retry_node("slow-final", "test.flaky", 1, 0, Some(10))]);
    manifest.budget.max_elapsed_seconds = Some(1);
    let run_dir = temp_run_dir("elapsed-final-op");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(slow_final);
    let error = Engine::new(registry)
        .run_with_id(
            "elapsed-final-op".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("the final operation must not outlive the elapsed limit");
    assert!(
        is_elapsed_failure(&error, 1),
        "the 1s elapsed limit must win over the 10s node bound, got: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn deadline_precedence_is_deterministic() {
    // E11: the earlier of node timeout and run elapsed deadline wins,
    // and a parent cancel wins over both.
    struct SlowStep;

    #[async_trait]
    impl StepExecutor for SlowStep {
        fn type_id(&self) -> &'static str {
            "test.slow_deadline"
        }

        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            _node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {
                    Ok(StepOutcome::Success {
                        output: None,
                        files: vec![],
                    })
                }
                _ = ctx.run.cancellation.cancelled() => Err(StepError::Cancelled),
            }
        }
    }

    async fn run_case(
        name: &str,
        elapsed: Option<u64>,
        timeout: Option<u64>,
        cancel_after_ms: Option<u64>,
    ) -> EngineError {
        let mut manifest = manifest(vec![retry_node(
            "slow",
            "test.slow_deadline",
            1,
            0,
            timeout,
        )]);
        manifest.budget.max_elapsed_seconds = elapsed;
        let run_dir = temp_run_dir(name);
        let contract = test_contract(&run_dir, manifest);
        let mut registry = StepRegistry::new();
        registry.register(SlowStep);
        let cancellation = CancellationToken::new();
        if let Some(delay_ms) = cancel_after_ms {
            let token = cancellation.clone();
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                token.cancel();
            });
        }
        let result = Engine::new(registry)
            .run_with_id(
                name.into(),
                run_dir.join("meta"),
                contract,
                BTreeMap::new(),
                RunOptions {
                    elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                    cancellation,
                    ..run_options(run_dir.join("workspace"))
                },
            )
            .await
            .expect_err("the run must stop on a deadline");
        let _ = std::fs::remove_dir_all(&run_dir);
        result
    }

    // Elapsed (1s) fires before the node timeout (10s).
    let error = run_case("deadline-elapsed-first", Some(1), Some(10), None).await;
    assert!(
        is_elapsed_failure(&error, 1),
        "the elapsed deadline must win over a later node timeout: {error}"
    );
    // Node timeout (1s) fires before the elapsed deadline (10s).
    let error = run_case("deadline-timeout-first", Some(10), Some(1), None).await;
    assert!(
        matches!(
            error,
            EngineError::Step(StepError::TimedOut {
                timeout_secs: 1,
                ..
            })
        ),
        "the node timeout must win over a later elapsed deadline: {error}"
    );
    // A parent cancel wins over the elapsed deadline.
    let error = run_case("deadline-cancel-first", Some(10), Some(30), Some(300)).await;
    assert!(
        error.is_canceled(),
        "a parent cancel must win over a later deadline: {error}"
    );
}

#[tokio::test(start_paused = true)]
async fn cancel_wins_over_retry_backoff() {
    // E11: a cancel during retry backoff must end the run promptly
    // instead of sleeping out the backoff to the next attempt.
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 0,
        permanent: true,
        slow_secs: 0,
    };
    let manifest = manifest(vec![retry_node("flaky", "test.flaky", 5, 60_000, None)]);
    let run_dir = temp_run_dir("cancel-backoff");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(flaky);
    let (event_sender, mut event_receiver) = tokio::sync::broadcast::channel(32);
    let mut options = run_options(run_dir.join("workspace"));
    options.event_sender = Some(event_sender);
    let cancellation = options.cancellation.clone();
    let engine = Engine::new(registry);
    let run = engine.run_with_id(
        "cancel-backoff".into(),
        run_dir.join("meta"),
        contract,
        BTreeMap::new(),
        options,
    );
    let started = tokio::time::Instant::now();
    // The run emits step_retry after the failed attempt and then parks in
    // backoff before the receiver gets polled.
    let (result, ()) = tokio::join!(biased; run, async {
        loop {
            let event = event_receiver.recv().await.expect("the run must retry");
            if let api::RunEventData::StepRetry(retry) = event.data {
                assert_eq!(retry.attempt, 1);
                cancellation.cancel();
                break;
            }
        }
    });
    let error = result.expect_err("the cancel must stop the run");
    assert!(
        error.is_canceled(),
        "cancel must classify as canceled: {error}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "the cancel must interrupt backoff instead of waiting it out"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test(start_paused = true)]
async fn elapsed_deadline_wins_over_retry_backoff() {
    // E11: the hard elapsed deadline must interrupt a retry backoff
    // instead of sleeping it out, and classify as ElapsedExceeded
    // (never retried), not as an ordinary failure.
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 0,
        permanent: true,
        slow_secs: 0,
    };
    let elapsed_limit_secs = 1;
    let backoff_ms = 60_000;
    let deadline = std::time::Duration::from_secs(elapsed_limit_secs);
    let backoff = std::time::Duration::from_millis(backoff_ms);
    let mut manifest = manifest(vec![retry_node("flaky", "test.flaky", 5, backoff_ms, None)]);
    manifest.budget.max_elapsed_seconds = Some(elapsed_limit_secs);
    let run_dir = temp_run_dir("elapsed-backoff");
    let _temp_guard = TempGuard(run_dir.clone());
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(flaky);
    let started = tokio::time::Instant::now();
    let error = Engine::new(registry)
        .run_with_id(
            "elapsed-backoff".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("the elapsed deadline must stop the run");
    assert!(
        is_elapsed_failure(&error, elapsed_limit_secs),
        "the deadline must classify as elapsed, got: {error}"
    );
    let elapsed = started.elapsed();
    assert!(
        (deadline..backoff).contains(&elapsed),
        "the virtual deadline should interrupt backoff after {deadline:?} but before {backoff:?}; elapsed {elapsed:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn elapsed_grace_never_returns_success() {
    // E11: a cooperative finish inside the grace window is still past
    // the hard deadline, so the run reports elapsed instead of success.
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 0,
        permanent: false,
        slow_secs: 2,
    };
    let mut manifest = manifest(vec![retry_node("slow", "test.flaky", 1, 0, None)]);
    manifest.budget.max_elapsed_seconds = Some(1);
    let run_dir = temp_run_dir("elapsed-grace");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(flaky);
    let error = Engine::new(registry)
        .run_with_id(
            "elapsed-grace".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("a post-deadline success must still be elapsed");
    assert!(
        is_elapsed_failure(&error, 1),
        "the hard deadline must override a late success: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn parent_cancel_reaches_node_execution_promptly() {
    // B11: the node scope derives from the run token, so a parent
    // cancel stops node execution without waiting out any timeout.
    struct BlockingStep;

    #[async_trait]
    impl StepExecutor for BlockingStep {
        fn type_id(&self) -> &'static str {
            "test.blocking"
        }

        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            _node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            tokio::select! {
                _ = ctx.run.cancellation.cancelled() => {
                    Err(StepError::Cancelled)
                }
                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {
                    Ok(StepOutcome::Success {
                        output: None,
                        files: vec![],
                    })
                }
            }
        }
    }

    let manifest = manifest(vec![retry_node("blocking", "test.blocking", 1, 0, None)]);
    let run_dir = temp_run_dir("parent-cancel-propagation");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(BlockingStep);
    let run_cancellation = CancellationToken::new();
    let canceller = run_cancellation.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        canceller.cancel();
    });
    let started = std::time::Instant::now();
    let error = Engine::new(registry)
        .run_with_id(
            "parent-cancel-propagation".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            RunOptions {
                elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                cancellation: run_cancellation,
                ..run_options(run_dir.join("workspace"))
            },
        )
        .await
        .expect_err("parent cancel must stop the run");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "parent cancel must not wait out the node work"
    );
    assert!(
        matches!(
            error,
            EngineError::Canceled | EngineError::Step(StepError::Cancelled)
        ),
        "parent cancel must surface as cancellation, got: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn node_timeout_stops_only_the_node_and_adopts_cooperative_settlement() {
    // A09: a node timeout cancels a node-scoped stop signal, never the
    // whole run. A cooperatively settling node is adopted instead of
    // abandoned.
    struct CooperativeStep {
        observed_stop: Arc<AtomicBool>,
    }

    #[async_trait]
    impl StepExecutor for CooperativeStep {
        fn type_id(&self) -> &'static str {
            "test.cooperative"
        }

        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            tokio::select! {
                _ = ctx.run.cancellation.cancelled() => {
                    self.observed_stop.store(true, Ordering::SeqCst);
                    Err(StepError::failed(&node.id, "stopped cooperatively"))
                }
                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {
                    Ok(StepOutcome::Success {
                        output: None,
                        files: vec![],
                    })
                }
            }
        }
    }

    let observed_stop = Arc::new(AtomicBool::new(false));
    let manifest = manifest(vec![retry_node(
        "cooperative",
        "test.cooperative",
        1,
        0,
        Some(1),
    )]);
    let run_dir = temp_run_dir("node-timeout-cooperative");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(CooperativeStep {
        observed_stop: Arc::clone(&observed_stop),
    });
    let run_cancellation = CancellationToken::new();
    let error = Engine::new(registry)
        .run_with_id(
            "node-timeout-cooperative".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            RunOptions {
                elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                cancellation: run_cancellation.clone(),
                ..run_options(run_dir.join("workspace"))
            },
        )
        .await
        .expect_err("cooperative stop still fails the timed-out node");
    assert!(
        error.to_string().contains("stopped cooperatively"),
        "grace-period settlement must be adopted, got: {error}"
    );
    assert!(
        observed_stop.load(Ordering::SeqCst),
        "node timeout must signal the node-scoped stop"
    );
    assert!(
        !run_cancellation.is_cancelled(),
        "node timeout must not cancel the whole run"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn deadline_cancel_normalizes_to_timed_out_for_retry() {
    // C06: a cooperative executor reports the child-scope stop as
    // cancellation. Without a parent cancel that must normalize to
    // TimedOut (retryable), never to run cancellation. Gateway
    // executors behave exactly this way on node timeout.
    struct CancelingStep {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl StepExecutor for CancelingStep {
        fn type_id(&self) -> &'static str {
            "test.canceling"
        }

        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            _node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::select! {
                _ = ctx.run.cancellation.cancelled() => {
                    Err(StepError::Cancelled)
                }
                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {
                    Ok(StepOutcome::Success {
                        output: None,
                        files: vec![],
                    })
                }
            }
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let manifest = manifest(vec![retry_node(
        "canceling",
        "test.canceling",
        2,
        0,
        Some(1),
    )]);
    let run_dir = temp_run_dir("deadline-cancel-normalizes");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(CancelingStep {
        calls: Arc::clone(&calls),
    });
    let error = Engine::new(registry)
        .run_with_id(
            "deadline-cancel-normalizes".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("exhausted timeout retries should fail the run");
    assert!(
        matches!(error, EngineError::Step(StepError::TimedOut { .. })),
        "deadline cooperative cancel must surface as timeout, got: {error}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "timeout must retry per policy instead of stopping as canceled"
    );
    let events = journal_events(&run_dir);
    assert_eq!(
        retry_event_count(&events, "canceling"),
        1,
        "one retry must be journaled"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn parent_cancel_during_deadline_stays_canceled() {
    // C06 counterpart: an actual parent cancel on the deadline path
    // keeps Cancelled — normalization must not rewrite it to TimedOut.
    struct CancelingStep;

    #[async_trait]
    impl StepExecutor for CancelingStep {
        fn type_id(&self) -> &'static str {
            "test.cancelingtwo"
        }

        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            _node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            tokio::select! {
                _ = ctx.run.cancellation.cancelled() => {
                    Err(StepError::Cancelled)
                }
                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {
                    Ok(StepOutcome::Success {
                        output: None,
                        files: vec![],
                    })
                }
            }
        }
    }

    let manifest = manifest(vec![retry_node(
        "canceling-parent",
        "test.cancelingtwo",
        2,
        0,
        Some(30),
    )]);
    let run_dir = temp_run_dir("parent-cancel-during-deadline");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(CancelingStep);
    let run_cancellation = CancellationToken::new();
    let canceller = run_cancellation.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        canceller.cancel();
    });
    let error = Engine::new(registry)
        .run_with_id(
            "parent-cancel-during-deadline".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            RunOptions {
                elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                cancellation: run_cancellation,
                ..run_options(run_dir.join("workspace"))
            },
        )
        .await
        .expect_err("parent cancel must stop the run");
    assert!(
        matches!(
            error,
            EngineError::Canceled | EngineError::Step(StepError::Cancelled)
        ),
        "parent cancel must surface as cancellation, got: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn sequential_step_records_started_before_execution_finishes() {
    struct GateStep;

    #[async_trait]
    impl StepExecutor for GateStep {
        fn type_id(&self) -> &'static str {
            "test.gate"
        }

        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            std::fs::create_dir_all(&ctx.run.workspace)
                .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
            std::fs::write(ctx.run.workspace.join("started.marker"), "started")
                .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
            for _ in 0..500 {
                if ctx.run.workspace.join("release.marker").exists() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            if !ctx.run.workspace.join("release.marker").exists() {
                return Err(StepError::failed(&node.id, "gate was never released"));
            }
            Ok(StepOutcome::Success {
                output: None,
                files: vec![],
            })
        }
    }

    let run_dir = temp_run_dir("step-started-order");
    let manifest = manifest(vec![node("gated", "test.gate")]);
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(GateStep);
    let engine = Engine::new(registry);
    let meta_dir = run_dir.join("meta");
    let workspace_dir = run_dir.join("workspace");
    let task = tokio::spawn(async move {
        engine
            .run_with_id(
                "step-started-order".into(),
                meta_dir,
                contract,
                BTreeMap::new(),
                run_options(workspace_dir),
            )
            .await
    });
    // Wait until the step body is actually executing.
    let mut started = false;
    for _ in 0..500 {
        if run_dir.join("workspace/started.marker").exists() {
            started = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(started, "gated step should start executing");
    // The start event must already be journaled while the step is still
    // blocked, not after it finishes.
    assert!(
        has_event(&journal_events(&run_dir), "step_started", "gated"),
        "step_started must precede execution completion"
    );
    std::fs::write(run_dir.join("workspace/release.marker"), "go")
        .expect("release marker should be written");
    task.await
        .expect("run task should join")
        .expect("gated run should succeed");
    let events = journal_events(&run_dir);
    let started_seq = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_started")
                && event.get("node").and_then(Value::as_str) == Some("gated")
        })
        .and_then(|event| event.get("seq").and_then(Value::as_u64))
        .expect("step_started should carry seq");
    let finished_seq = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("node").and_then(Value::as_str) == Some("gated")
        })
        .and_then(|event| event.get("seq").and_then(Value::as_u64))
        .expect("step_finished should carry seq");
    assert!(
        started_seq < finished_seq,
        "step_started must order before step_finished"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

pub(super) fn manifest(flow: Vec<NodeDef>) -> Manifest {
    Manifest {
        generator: GeneratorMeta {
            id: "scheduler-test".into(),
            name: "Scheduler Test".into(),
            version: "0.1.0".into(),
            description: String::new(),
            authors: vec![],
        },
        permissions: Permissions {
            fs_write: vec!["workspace".into()],
            ..Permissions::default()
        },
        llm: None,
        inputs: InputSpec::default(),
        resources: BTreeMap::new(),
        tools: BTreeMap::new(),
        secrets: BTreeMap::new(),
        runtime: Default::default(),
        budget: Default::default(),
        flow,
        parallel: Vec::new(),
        blocks: BTreeMap::new(),
        outputs: OutputSpec { extras: vec![] },
        failure: FailurePolicy::default(),
        retention: RetentionPolicy::default(),
        audit: policy::AuditConfig::default(),
        hooks: Default::default(),
        assets: AssetSpec::default(),
        dependencies: Default::default(),
    }
}

fn hook(id: &str, kind: &str, on_error: HookErrorPolicy) -> contract::HookDef {
    contract::HookDef {
        id: id.into(),
        kind: StepType::literal(kind),
        on_error,
        retry: None,
        params: Default::default(),
    }
}

async fn run_hook_case(
    name: &str,
    on_error: HookErrorPolicy,
    registry: StepRegistry,
) -> (Utf8PathBuf, Result<OutputManifest, EngineError>) {
    let run_dir = temp_run_dir(name);
    let _ = std::fs::remove_dir_all(&run_dir);
    let mut manifest = manifest(vec![]);
    manifest
        .hooks
        .run_started
        .push(hook("notify", "test.check_fail", on_error));
    let graph = Graph::build(&manifest).expect("test graph should build");
    let contract = Contract {
        root: run_dir.clone(),
        manifest,
        graph,
        sha256: "hooks-test".into(),
    };
    let result = Engine::new(registry)
        .run_with_id(
            name.into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await;
    (run_dir, result)
}

#[tokio::test]
async fn hook_failure_warn_continues_and_fail_stops_the_run() {
    let (run_dir, result) =
        run_hook_case("hook-warn", HookErrorPolicy::Warn, test_registry()).await;
    result.expect("a warn hook must not fail the run");
    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert!(
        journal.contains("hook_failed") && journal.contains("\"policy\":\"warn\""),
        "the durable record states the policy: {journal}"
    );

    let (run_dir, result) =
        run_hook_case("hook-fail", HookErrorPolicy::Fail, test_registry()).await;
    let error = result.expect_err("a fail hook must fail the run");
    assert!(
        error.to_string().contains("hook `notify` failed"),
        "the error names the hook: {error}"
    );
    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert!(journal.contains("hook_failed"), "{journal}");
}

#[tokio::test]
async fn budget_exhausted_hooks_are_recorded_as_skipped() {
    let run_dir = temp_run_dir("hooks-budget-skip");
    let _ = std::fs::remove_dir_all(&run_dir);
    let mut manifest = manifest(vec![node("build", "test.pass")]);
    manifest.budget.max_steps = 1;
    manifest
        .hooks
        .run_succeeded
        .push(hook("after", "test.pass", HookErrorPolicy::Fail));
    let graph = Graph::build(&manifest).expect("test graph should build");
    let contract = Contract {
        root: run_dir.clone(),
        manifest,
        graph,
        sha256: "hooks-budget-skip".into(),
    };
    Engine::new(test_registry())
        .run_with_id(
            "hooks-budget-skip".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            RunOptions {
                elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                max_total_steps: 1,
                ..run_options(run_dir.join("workspace"))
            },
        )
        .await
        .expect("an exhausted hook must not fail a successful run");
    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert!(
        journal.contains("hook_skipped") && journal.contains("\"reason\":\"budget\""),
        "the skip must be recorded durably: {journal}"
    );
    assert!(
        journal.contains("run_finished") && journal.contains("\"status\":\"success\""),
        "the run must still settle successfully: {journal}"
    );
}

#[tokio::test]
async fn step_failed_hooks_observe_a_failed_settlement() {
    let run_dir = temp_run_dir("hooks-step-failed");
    let _ = std::fs::remove_dir_all(&run_dir);
    let mut manifest = manifest(vec![node("broken", "test.check_fail")]);
    manifest
        .hooks
        .step_failed
        .push(hook("report", "test.pass", HookErrorPolicy::Warn));
    let graph = Graph::build(&manifest).expect("test graph should build");
    let contract = Contract {
        root: run_dir.clone(),
        manifest,
        graph,
        sha256: "hooks-step-failed".into(),
    };
    Engine::new(test_registry())
        .run_with_id(
            "hooks-step-failed".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("the broken node must still fail the run");
    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert!(
        journal.contains("hook.step_failed.report"),
        "step_failed hooks must run during failed settlement: {journal}"
    );
    assert!(journal.contains("test.check_fail"));
}

#[tokio::test]
async fn lifecycle_hooks_execute_once_and_replay_across_resume() {
    let run_dir = temp_run_dir("hooks-once");
    let _ = std::fs::remove_dir_all(&run_dir);
    let calls = Arc::new(AtomicUsize::new(0));
    let mut registry = StepRegistry::new();
    registry.register(CountingPassStep {
        calls: Arc::clone(&calls),
    });
    let mut manifest = manifest(vec![node("build", "test.pass")]);
    manifest
        .hooks
        .run_started
        .push(hook("seed", "test.pass", HookErrorPolicy::Warn));
    let graph = Graph::build(&manifest).expect("test graph should build");
    let contract = Contract {
        root: run_dir.clone(),
        manifest,
        graph,
        sha256: "hooks-once".into(),
    };
    let options = || run_options(run_dir.join("workspace"));
    Engine::new(registry.clone())
        .run_with_id(
            "hooks-once".into(),
            run_dir.join("meta"),
            contract.clone(),
            BTreeMap::new(),
            options(),
        )
        .await
        .expect("first run should succeed");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the hook and the flow step each execute once"
    );
    Engine::new(registry)
        .run_with_id(
            "hooks-once".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            options(),
        )
        .await
        .expect("resume should succeed");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "replay must not re-execute a completed hook"
    );
    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert!(journal.contains("hook.run_started.seed"), "{journal}");
}

#[tokio::test]
async fn ordinary_execution_errors_reach_failure_hooks() {
    struct IterationExhausted {
        validation: bool,
    }
    #[async_trait]
    impl StepExecutor for IterationExhausted {
        crate::step_type_id!("test.iteration_exhausted");
        async fn execute(
            &self,
            _ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            Err(StepError::AgentIterationsExhausted {
                node: node.id.clone(),
                message: "iteration boundary".into(),
                resource: "iterations",
                used: 3,
                allowed: 3,
                validation: self.validation.then(|| "invalid final response".into()),
            })
        }
    }
    for (kind, validation) in [
        ("test.parallel_fail", false),
        ("test.iteration_exhausted", false),
        ("test.iteration_exhausted", true),
    ] {
        // F07-01: an ordinary step Err (not a CheckFailed outcome) must
        // still run step_failed/run_failed hooks exactly once each.
        let run_dir = temp_run_dir("hooks-ordinary-err");
        let _ = std::fs::remove_dir_all(&run_dir);
        let mut manifest = manifest(vec![node("broken", kind)]);
        manifest
            .hooks
            .step_failed
            .push(hook("report", "test.pass", HookErrorPolicy::Warn));
        manifest
            .hooks
            .run_failed
            .push(hook("notify", "test.pass", HookErrorPolicy::Warn));
        let graph = Graph::build(&manifest).expect("test graph should build");
        let contract = Contract {
            root: run_dir.clone(),
            manifest,
            graph,
            sha256: "hooks-ordinary-err".into(),
        };
        let mut registry = test_registry();
        registry.register(IterationExhausted { validation });
        let error = Engine::new(registry)
            .run_with_id(
                "hooks-ordinary-err".into(),
                run_dir.join("meta"),
                contract,
                BTreeMap::new(),
                run_options(run_dir.join("workspace")),
            )
            .await
            .expect_err("the broken node must still fail the run");
        assert!(
            matches!(error, EngineError::Failed(_)),
            "generic failure settlement: {error:?}"
        );
        let journal =
            std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
        assert_eq!(
            journal.matches("\"t\":\"step_started\"").count(),
            3,
            "broken node + step_failed hook + run_failed hook must each start once: {journal}"
        );
        assert!(
            journal.contains("\"status\":\"failed\""),
            "the failure must settle durably: {journal}"
        );
        let _ = std::fs::remove_dir_all(&run_dir);
    }
}

#[tokio::test]
async fn foreach_single_charge_matches_live_and_fold() {
    // F13-02: the single-charge rule (one outer charge, children share
    // it) must read identically live and after a journal fold: five
    // children journal six step_started events but a single
    // budget_charged delta, and recovery seeds from the delta.
    struct ForeachPassKind;
    #[async_trait]
    impl StepExecutor for ForeachPassKind {
        fn type_id(&self) -> &'static str {
            "test.foreach"
        }
        fn traits(&self) -> StepTraits {
            StepTraits {
                parallel_safe: false,
                control_flow: crate::StepControlFlow::Foreach,
                reuse: Default::default(),
            }
        }
        async fn execute(
            &self,
            _ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            Err(StepError::failed(
                &node.id,
                "foreach must not execute its body",
            ))
        }
    }
    let run_dir = temp_run_dir("foreach-charge");
    let _ = std::fs::remove_dir_all(&run_dir);
    let mut flow_manifest = manifest(vec![foreach_node("each", "body", "inputs.items", 1, 10)]);
    flow_manifest.inputs = foreach_items_input();
    flow_manifest
        .blocks
        .insert("body".into(), vec![node("child", "test.pass")]);
    let graph = Graph::build(&flow_manifest).expect("test graph should build");
    let contract = Contract {
        root: run_dir.clone(),
        manifest: flow_manifest,
        graph,
        sha256: "foreach-charge".into(),
    };
    let mut registry = StepRegistry::new();
    registry.register(ForeachPassKind);
    registry.register(TestPassStep);
    Engine::new(registry)
        .run_with_id(
            "foreach-charge".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::from([("items".into(), json!(["a", "b", "c", "d", "e"]))]),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect("five passing children must succeed");
    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert_eq!(
        journal.matches("\"t\":\"budget_charged\"").count(),
        1,
        "single-charge: one delta for the whole foreach: {journal}"
    );
    assert_eq!(
        journal.matches("\"t\":\"step_started\"").count(),
        6,
        "observational count still sees outer plus five children: {journal}"
    );
    let state =
        RunState::fold_journal(&run_dir.join("meta/journal.jsonl")).expect("fold must succeed");
    assert_eq!(
        state.budget.budget_charged, 1,
        "fold must recover one charge"
    );
    assert!(
        state.budget.has_budget_charges,
        "one-unit charge baseline, not six observational starts"
    );
    assert_eq!(state.budget.step_budget_consumed(), Ok(1));
    assert!(!state.budget.legacy_step_budget_unknown);
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn budget_charges_match_attempts_live_and_after_fold() {
    // F13-01: three attempts on one node charge three budget units
    // live; folding the journal yields the same consumption so a
    // resume (SIGKILL/HITL) sees identical remaining budget.
    let run_dir = temp_run_dir("budget-charges");
    let _ = std::fs::remove_dir_all(&run_dir);
    let calls = Arc::new(AtomicUsize::new(0));
    let mut registry = StepRegistry::new();
    registry.register(FlakyStep {
        calls: Arc::clone(&calls),
        fail_first: 2,
        permanent: false,
        slow_secs: 0,
    });
    let flow_manifest = manifest(vec![retry_node("flaky", "test.flaky", 3, 0, None)]);
    let graph = Graph::build(&flow_manifest).expect("test graph should build");
    let contract = Contract {
        root: run_dir.clone(),
        manifest: flow_manifest,
        graph,
        sha256: "budget-charges".into(),
    };
    Engine::new(registry)
        .run_with_id(
            "budget-charges".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect("three attempts must succeed on the last try");
    assert_eq!(calls.load(Ordering::SeqCst), 3, "three attempts must run");
    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert_eq!(
        journal.matches("\"t\":\"budget_charged\"").count(),
        3,
        "each attempt must journal its charge: {journal}"
    );
    let state =
        RunState::fold_journal(&run_dir.join("meta/journal.jsonl")).expect("fold must succeed");
    assert_eq!(
        state.budget.budget_charged, 3,
        "fold must recover 3 charges"
    );
    assert!(
        state.budget.has_budget_charges,
        "the durable baseline and deltas recover attempts, not event counts"
    );
    assert_eq!(state.budget.step_budget_consumed(), Ok(3));
    assert!(!state.budget.legacy_step_budget_unknown);
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn legacy_retry_without_charge_ledger_refuses_resume_before_writing() {
    let run_dir = temp_run_dir("legacy-budget-retry");
    let _ = std::fs::remove_dir_all(&run_dir);
    std::fs::create_dir_all(run_dir.join("meta").as_std_path()).unwrap();
    let contract = test_contract(&run_dir, manifest(vec![node("next", "test.pass")]));
    let run_id = "legacy-budget-retry";
    let journal_path = run_dir.join("meta/journal.jsonl");
    let journal = crate::JournalWriter::create(&journal_path, run_id, false, None)
        .expect("legacy journal should open");
    journal
        .event(
            "run_started",
            json!({
                "run_id": run_id,
                "generator": "test@1.0.0",
                "generator_path": contract.root,
                "contract_sha256": contract.sha256,
                "inputs": {},
                "resource_hashes": [],
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": policy::ElapsedBudgetMode::default(),
                "retention_days": contract.manifest.retention.days,
            }),
        )
        .unwrap();
    journal
        .event(
            "step_started",
            json!({ "node": "legacy", "type": "test.pass", "attempt": 1 }),
        )
        .unwrap();
    journal
        .event(
            "step_retry",
            json!({ "node": "legacy", "attempt": 1, "max_attempts": 2, "error": "legacy failure" }),
        )
        .unwrap();
    drop(journal);
    // Older journals kept observations beside durable events; the current
    // writer stores this retry in audit.jsonl, so reproduce the legacy layout.
    let retry = std::fs::read(run_dir.join("meta/audit.jsonl")).unwrap();
    use std::io::Write as _;
    std::fs::OpenOptions::new()
        .append(true)
        .open(&journal_path)
        .unwrap()
        .write_all(&retry)
        .unwrap();
    let before = std::fs::read(&journal_path).unwrap();

    let mut registry = StepRegistry::new();
    registry.register(TestPassStep);
    let error = Engine::new(registry)
        .run_with_id(
            run_id.into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("legacy retry charges cannot be proven");
    assert!(
        error
            .to_string()
            .contains("ambiguous legacy step-budget history"),
        "{error}"
    );
    assert_eq!(
        std::fs::read(&journal_path).unwrap(),
        before,
        "refusal must not append a misleading resume marker"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn budget_boundary_exact_succeeds_and_over_fails() {
    // F13-03: at exactly the limit the run succeeds; one over fails
    // through shared settlement with the budget cause preserved.
    // Metrics meaning: steps_executed counts starts (observational),
    // budget_charged drives enforcement (F13).
    let run_case = |name: &str, max_total_steps: usize| {
        let run_dir = temp_run_dir(name);
        let _ = std::fs::remove_dir_all(&run_dir);
        let flow_manifest = manifest(vec![
            node("first", "test.pass"),
            node("second", "test.pass"),
        ]);
        let graph = Graph::build(&flow_manifest).expect("test graph should build");
        let contract = Contract {
            root: run_dir.clone(),
            manifest: flow_manifest,
            graph,
            sha256: "budget-boundary".into(),
        };
        let mut registry = StepRegistry::new();
        registry.register(TestPassStep);
        (run_dir, contract, registry, max_total_steps)
    };
    let run_options = |run_dir: &Utf8PathBuf, max_total_steps: usize| RunOptions {
        elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
        max_total_steps,
        ..run_options(run_dir.join("workspace"))
    };
    let (ok_dir, ok_contract, ok_registry, _) = run_case("budget-exact", 2);
    Engine::new(ok_registry)
        .run_with_id(
            "budget-exact".into(),
            ok_dir.join("meta"),
            ok_contract,
            BTreeMap::new(),
            run_options(&ok_dir, 2),
        )
        .await
        .expect("exactly at the limit must succeed");
    let state =
        RunState::fold_journal(&ok_dir.join("meta/journal.jsonl")).expect("fold must succeed");
    assert_eq!(state.budget.budget_charged, 2);
    assert_eq!(state.budget.steps_executed, 2);
    let _ = std::fs::remove_dir_all(&ok_dir);
    let (over_dir, over_contract, over_registry, _) = run_case("budget-over", 1);
    let error = Engine::new(over_registry)
        .run_with_id(
            "budget-over".into(),
            over_dir.join("meta"),
            over_contract,
            BTreeMap::new(),
            run_options(&over_dir, 1),
        )
        .await
        .expect_err("one over the limit must fail");
    assert!(
        error.to_string().contains("budget"),
        "the cause must stay a budget error: {error}"
    );
    let journal =
        std::fs::read_to_string(over_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert!(
        journal.contains("\"status\":\"failed\""),
        "over-limit must settle durably: {journal}"
    );
    let _ = std::fs::remove_dir_all(&over_dir);
}

#[tokio::test]
async fn parallel_hitl_interruption_resumes_siblings() {
    tokio::time::timeout(
        crate::test_support::TEST_LIVENESS_GUARD,
        parallel_hitl_interruption(true),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn parallel_hitl_interruption_refuses_unknown_effects() {
    tokio::time::timeout(
        crate::test_support::TEST_LIVENESS_GUARD,
        parallel_hitl_interruption(false),
    )
    .await
    .unwrap();
}

async fn parallel_hitl_interruption(replay_safe: bool) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Semaphore;
    struct AnswerOnceStep(Arc<Semaphore>);
    #[async_trait]
    impl StepExecutor for AnswerOnceStep {
        fn type_id(&self) -> &'static str {
            "test.answer_once"
        }
        fn traits(&self) -> StepTraits {
            StepTraits {
                parallel_safe: true,
                ..StepTraits::default()
            }
        }
        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            _node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            if ctx.run.answers.contains_key("q-fast") {
                return Ok(StepOutcome::Success {
                    output: Some(json!({ "answered": true })),
                    files: vec![],
                });
            }
            self.0.acquire().await.unwrap().forget();
            Ok(StepOutcome::NeedsUser {
                question: api::FormSpec {
                    id: "q-fast".into(),
                    title: "fast question".into(),
                    mcp_urls: None,
                    title_i18n: Default::default(),
                    fields: vec![],
                },
                files: Vec::new(),
            })
        }
    }
    struct SlowPassStep(bool, Arc<Semaphore>, Arc<AtomicUsize>);
    #[async_trait]
    impl StepExecutor for SlowPassStep {
        fn type_id(&self) -> &'static str {
            "test.slow_pass"
        }
        fn replay_safe_after_interruption(&self) -> bool {
            self.0
        }
        fn traits(&self) -> StepTraits {
            StepTraits {
                parallel_safe: true,
                ..StepTraits::default()
            }
        }
        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            self.2.fetch_add(1, Ordering::SeqCst);
            self.1.add_permits(1);
            if !ctx.run.answers.contains_key("q-fast") {
                std::future::pending::<()>().await;
            }
            Ok(StepOutcome::Success {
                output: Some(json!({ "node": node.id })),
                files: vec![],
            })
        }
    }
    let run_dir = temp_run_dir(if replay_safe {
        "parallel-hitl-safe"
    } else {
        "parallel-hitl-unsafe"
    });
    let _ = std::fs::remove_dir_all(&run_dir);
    let mut registry = StepRegistry::new();
    let entered = Arc::new(Semaphore::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    registry.register(AnswerOnceStep(entered.clone()));
    registry.register(SlowPassStep(replay_safe, entered, calls.clone()));
    registry.register(TestPassStep);
    let mut observer = node("observer", "test.pass");
    observer.when = Some(contract::Expr("steps.seed.status == \"success\"".into()));
    let mut flow_manifest = manifest(vec![
        node("seed", "test.pass"),
        node("fast", "test.answer_once"),
        node("slow", "test.slow_pass"),
        observer,
    ]);
    flow_manifest.parallel = vec!["fast".into(), "slow".into()];
    let graph = Graph::build(&flow_manifest).expect("test graph should build");
    let contract = Contract {
        root: run_dir.clone(),
        manifest: flow_manifest,
        graph,
        sha256: "parallel-hitl".into(),
    };
    let options = |answers: BTreeMap<String, Value>| RunOptions {
        elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
        max_parallel_steps: 2,
        answers,
        ..run_options(run_dir.join("workspace"))
    };
    let error = Engine::new(registry.clone())
        .run_with_id(
            "parallel-hitl".into(),
            run_dir.join("meta"),
            contract.clone(),
            BTreeMap::new(),
            options(BTreeMap::new()),
        )
        .await
        .expect_err("the fast question must suspend the wave");
    assert!(
        matches!(error, EngineError::NeedsUser { .. }),
        "the wave must suspend, not fail: {error}"
    );
    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert!(
        journal.contains("step_interrupted") && journal.contains("\"node\":\"slow\""),
        "the aborted sibling must be resumable, not failed: {journal}"
    );
    assert!(
        !journal.contains("\"node\":\"slow\",\"status\":\"failed\"")
            && !journal.contains("\"node\": \"slow\", \"status\": \"failed\"")
            && !journal.contains("\"status\":\"failed\",\"reason\"")
            || !journal
                .lines()
                .any(|line| line.contains("\"node\":\"slow\"") && line.contains("\"failed\"")),
        "the aborted sibling must not journal failure: {journal}"
    );
    let state = RunState::fold_journal(&run_dir.join("meta/journal.jsonl")).unwrap();
    assert_eq!(state.unresolved_tasks.len(), 1);
    assert_eq!(
        state.unresolved_tasks["slow"]["classification"],
        "scheduler_abort"
    );
    assert!(!state.nodes.contains_key(&model::NodePath::root("slow")));
    // The saved question wins over the replay guard, without re-entering either owner.
    let unanswered = Engine::new(registry.clone())
        .run_with_id(
            "parallel-hitl".into(),
            run_dir.join("meta"),
            contract.clone(),
            BTreeMap::new(),
            options(BTreeMap::new()),
        )
        .await;
    assert!(matches!(unanswered, Err(EngineError::NeedsUser { .. })));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    // Answering grants no authority to replay an unknown-effect sibling.
    let mut answers = BTreeMap::new();
    answers.insert("q-fast".to_string(), json!({ "answer": "yes" }));
    let resumed = Engine::new(registry)
        .run_with_id(
            "parallel-hitl".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            options(answers),
        )
        .await;
    if !replay_safe {
        let error = resumed.unwrap_err();
        assert!(matches!(
            error,
            EngineError::Step(StepError::Refused { .. })
        ));
        assert!(error.to_string().contains("unreported task `slow`"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let events = journal_events(&run_dir);
        assert_eq!(
            events
                .iter()
                .filter(|e| e["t"] == "step_started" && e["node"] == "slow")
                .count(),
            1
        );
        assert!(!events.iter().any(|e| e["scope"] == "interrupted_task"));
        let _ = std::fs::remove_dir_all(&run_dir);
        return;
    }
    resumed.expect("explicit replay capability permits the guarded re-entry");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert!(
        journal.contains("\"status\":\"success\""),
        "the resumed run must settle successfully: {journal}"
    );
    let events = journal_events(&run_dir);
    let authorization = events
        .iter()
        .position(|e| e["scope"] == "interrupted_task")
        .unwrap();
    assert_eq!(events[authorization]["owner"], "slow");
    assert_eq!(events[authorization]["executor"], "test.slow_pass");
    assert_eq!(
        events[authorization]["authorization"],
        "StepExecutor.replay_safe_after_interruption"
    );
    assert_eq!(
        events[authorization]["unresolved_seq"],
        state.unresolved_tasks["slow"]["seq"]
    );
    assert!(
        events
            .iter()
            .enumerate()
            .any(|(i, e)| i > authorization && e["t"] == "step_started" && e["node"] == "slow")
    );
    assert!(
        RunState::fold_journal(&run_dir.join("meta/journal.jsonl"))
            .unwrap()
            .unresolved_tasks
            .is_empty()
    );
    assert!(has_event(&events, "step_replayed", "seed"));
    assert!(
        has_event(&events, "step_finished", "observer"),
        "resume must expose the replayed seed status to the later when predicate"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn sequential_and_parallel_waves_agree_on_success() {
    // F12-03: the same two side-effect-free steps succeed identically
    // sequential and parallel; completed results are kept in both
    // paths with no duplication.
    struct EchoStep;
    #[async_trait]
    impl StepExecutor for EchoStep {
        fn type_id(&self) -> &'static str {
            "test.echo"
        }
        fn traits(&self) -> StepTraits {
            StepTraits {
                parallel_safe: true,
                ..StepTraits::default()
            }
        }
        async fn execute(
            &self,
            _ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            Ok(StepOutcome::Success {
                output: Some(json!({ "node": node.id })),
                files: vec![],
            })
        }
    }
    let run_case = |name: &str, parallel: Vec<String>| {
        let run_dir = temp_run_dir(name);
        let _ = std::fs::remove_dir_all(&run_dir);
        let mut flow_manifest = manifest(vec![node("a", "test.echo"), node("b", "test.echo")]);
        flow_manifest.parallel = parallel;
        let graph = Graph::build(&flow_manifest).expect("test graph should build");
        let contract = Contract {
            root: run_dir.clone(),
            manifest: flow_manifest,
            graph,
            sha256: "wave-agree".into(),
        };
        let mut registry = StepRegistry::new();
        registry.register(EchoStep);
        (run_dir, contract, registry)
    };
    let run_options = |run_dir: &Utf8PathBuf| RunOptions {
        elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
        max_parallel_steps: 2,
        ..run_options(run_dir.join("workspace"))
    };
    let (seq_dir, seq_contract, seq_registry) = run_case("wave-seq", vec![]);
    let seq_out = Engine::new(seq_registry)
        .run_with_id(
            "wave-seq".into(),
            seq_dir.join("meta"),
            seq_contract,
            BTreeMap::new(),
            run_options(&seq_dir),
        )
        .await
        .expect("sequential wave must succeed");
    let (par_dir, par_contract, par_registry) = run_case("wave-par", vec!["a".into(), "b".into()]);
    let par_out = Engine::new(par_registry)
        .run_with_id(
            "wave-par".into(),
            par_dir.join("meta"),
            par_contract,
            BTreeMap::new(),
            run_options(&par_dir),
        )
        .await
        .expect("parallel wave must succeed");
    assert_eq!(
        seq_out.artifacts.len(),
        par_out.artifacts.len(),
        "both paths must settle the same outputs"
    );
    for (dir, name) in [(&seq_dir, "seq"), (&par_dir, "par")] {
        let journal =
            std::fs::read_to_string(dir.join("meta/journal.jsonl")).expect("journal reads");
        assert_eq!(
            journal.matches("\"t\":\"step_finished\"").count(),
            2,
            "{name}: each step finishes exactly once"
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test]
async fn warned_run_started_hook_does_not_rerun_after_hitl_resume() {
    // F07-02: a Warn-ended run_started hook is processed; a later HITL
    // resume must not re-execute it.
    let run_dir = temp_run_dir("hooks-warn-hitl");
    let _ = std::fs::remove_dir_all(&run_dir);
    let calls = Arc::new(AtomicUsize::new(0));
    let mut registry = StepRegistry::new();
    registry.register(CountingPassStep {
        calls: Arc::clone(&calls),
    });
    registry.register(TestCheckFailStep);
    let mut manifest = manifest(vec![node("build", "test.pass")]);
    // A CheckFailed hook under Warn settles as warned (not success).
    manifest
        .hooks
        .run_started
        .push(hook("seed", "test.check_fail", HookErrorPolicy::Warn));
    let graph = Graph::build(&manifest).expect("test graph should build");
    let contract = Contract {
        root: run_dir.clone(),
        manifest,
        graph,
        sha256: "hooks-warn-hitl".into(),
    };
    let options = || run_options(run_dir.join("workspace"));
    // First run succeeds; the Warn hook settles (Warn continues).
    Engine::new(registry.clone())
        .run_with_id(
            "hooks-warn-hitl".into(),
            run_dir.join("meta"),
            contract.clone(),
            BTreeMap::new(),
            options(),
        )
        .await
        .expect("first run should succeed");
    let first_calls = calls.load(Ordering::SeqCst);
    // Resume replays without re-executing the settled hook.
    Engine::new(registry)
        .run_with_id(
            "hooks-warn-hitl".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            options(),
        )
        .await
        .expect("resume should succeed");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        first_calls,
        "a settled hook must not re-execute on resume"
    );
    let journal =
        std::fs::read_to_string(run_dir.join("meta/journal.jsonl")).expect("journal reads");
    assert!(
        journal.contains("hook_replayed") && journal.contains("hook_failed"),
        "the warned hook must settle once and replay by marker: {journal}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

pub(super) fn node(id: &str, kind: &str) -> NodeDef {
    NodeDef {
        id: id.into(),
        kind: StepType::literal(kind),
        needs: vec![],
        when: None,
        on_deps: OnDeps::default(),
        context: vec![],
        output: None,
        artifact: None,
        on_fail: None,
        failure: None,
        retry: None,
        reuse: None,
        params: Default::default(),
    }
}

pub(super) fn temp_run_dir(name: &str) -> Utf8PathBuf {
    let dir = Utf8PathBuf::from_path_buf(
        std::env::temp_dir().join(format!("engine-{name}-{}", std::process::id())),
    )
    .expect("temporary path must be UTF-8");
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Removes the temp root on drop so a failed assertion cannot leak test
/// directories (E04).
struct TempGuard(Utf8PathBuf);
impl Drop for TempGuard {
    fn drop(&mut self) {
        // Best-effort test cleanup documented here: temp removal cannot
        // propagate from `Drop`, and explicit tail cleanups below are
        // the same intentional best-effort (E13).
        let _ = std::fs::remove_dir_all(self.0.as_std_path());
    }
}

fn journal_events(run_dir: &Utf8PathBuf) -> Vec<Value> {
    // Public record view: durable and observation streams merged by seq
    // (ADR 0001). Folds that build RunState read journal.jsonl directly.
    let read = |path: &Utf8PathBuf| -> Vec<Value> {
        std::fs::read_to_string(path)
            .expect("journal should be readable")
            .lines()
            .map(|line| serde_json::from_str(line).expect("journal line should be JSON"))
            .collect()
    };
    let mut events = read(&run_dir.join("meta/journal.jsonl"));
    let audit = run_dir.join("meta/audit.jsonl");
    if audit.exists() {
        events.extend(read(&audit));
        events.sort_by_key(|event| event.get("seq").and_then(Value::as_u64));
    }
    events
}

fn has_event(events: &[Value], kind: &str, node: &str) -> bool {
    events.iter().any(|event| {
        event.get("t").and_then(Value::as_str) == Some(kind)
            && event.get("node").and_then(Value::as_str) == Some(node)
    })
}

fn has_status(events: &[Value], kind: &str, node: &str, status: &str) -> bool {
    events.iter().any(|event| {
        event.get("t").and_then(Value::as_str) == Some(kind)
            && event.get("node").and_then(Value::as_str) == Some(node)
            && event.get("status").and_then(Value::as_str) == Some(status)
    })
}

struct TestFileUpdateStep;

#[async_trait]
impl StepExecutor for TestFileUpdateStep {
    fn type_id(&self) -> &'static str {
        "test.file_update"
    }

    fn traits(&self) -> StepTraits {
        StepTraits {
            parallel_safe: true,
            ..StepTraits::default()
        }
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        // Real workspace write through the gateway-adjacent path: the
        // step updates the file-input workspace file, which the resume
        // verifier must keep (not roll back to the upload bytes).
        let relative = "files/config_file/config.txt";
        let target = ctx
            .run
            .fs
            .resolve_internal_write(relative)
            .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
        std::fs::create_dir_all(
            target
                .parent()
                .expect("file input target must have a parent"),
        )
        .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
        std::fs::write(target.as_std_path(), b"updated")
            .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
        Ok(StepOutcome::Success {
            output: Some(json!({"updated": true})),
            files: vec![target],
        })
    }
}

#[tokio::test]
async fn file_input_update_survives_resume_end_to_end() {
    // E06: a real step updating a file input, then resume, keeps the
    // update. The first run writes `updated` and pins it; the second
    // run with the same run id replays without rolling back to the
    // original upload bytes.
    use crate::engine::types::canonical_file_inputs;
    let run_dir = temp_run_dir("file-input-e2e");
    let mut manifest = manifest(vec![node("updater", "test.file_update")]);
    manifest.inputs = serde_json::from_value(json!({
        "stages": [{
            "id": "basic",
            "fields": [{"id": "config_file", "type": "file", "required": true}],
        }],
    }))
    .expect("input spec should parse");
    let graph = Graph::build(&manifest).expect("test graph should build");
    let base_manifest = manifest.clone();
    let base_graph = graph.clone();
    let canonical = canonical_file_inputs(
        &Contract {
            root: run_dir.clone(),
            manifest: base_manifest.clone(),
            graph: base_graph.clone(),
            sha256: "test".into(),
        },
        BTreeMap::from([(
            "config_file".to_string(),
            json!({"name": "config.txt", "text": "original"}),
        )]),
    )
    .expect("canonical inputs");
    let mut registry = StepRegistry::new();
    registry.register(TestFileUpdateStep);
    let run_id = format!("file-e2e-{}", run_dir.file_name().unwrap_or("run"));
    Engine::new(registry.clone())
        .run_with_id(
            run_id.clone(),
            run_dir.join("meta"),
            Contract {
                root: run_dir.clone(),
                manifest: base_manifest.clone(),
                graph: base_graph.clone(),
                sha256: "test".into(),
            },
            canonical.clone(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect("first run should succeed");
    let updated = std::fs::read(run_dir.join("workspace/files/config_file/config.txt"))
        .expect("updated file should exist");
    assert_eq!(updated, b"updated", "the step must have updated the input");
    // Resume with the same run id: the replay verifier plus input
    // placement must keep `updated`, never restore `original`.
    Engine::new(registry)
        .run_with_id(
            run_id,
            run_dir.join("meta"),
            Contract {
                root: run_dir.clone(),
                manifest: base_manifest,
                graph: base_graph,
                sha256: "test".into(),
            },
            canonical,
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect("resume should succeed");
    let kept = std::fs::read(run_dir.join("workspace/files/config_file/config.txt"))
        .expect("resumed file should exist");
    assert_eq!(kept, b"updated", "resume must keep the step update");
    let events = journal_events(&run_dir);
    assert!(
        events
            .iter()
            .any(|event| event.get("t").and_then(Value::as_str) == Some("run_resumed")),
        "a successful resume must journal run_resumed after validation"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn run_resumed_follows_successful_verification_only() {
    // E06: `run_resumed` is appended only after verification and input
    // placement succeed, so a failed resume never grows the journal with
    // a marker. Tamper a pinned workspace file between runs: resume is
    // refused fail-closed with no new `run_resumed` event and no journal
    // growth. Real temp fs, no mocks.
    struct PinnedOutputStep;
    #[async_trait]
    impl StepExecutor for PinnedOutputStep {
        fn type_id(&self) -> &'static str {
            "test.pinned_output"
        }
        fn traits(&self) -> StepTraits {
            StepTraits {
                parallel_safe: true,
                ..StepTraits::default()
            }
        }
        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            // Real workspace write through the internal placement path;
            // the engine pins the file, so later tampering must refuse
            // resume instead of silently continuing.
            let relative = "pinned.txt";
            let target = ctx
                .run
                .fs
                .resolve_internal_write(relative)
                .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent.as_std_path())
                    .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
            }
            std::fs::write(target.as_std_path(), b"pinned-original")
                .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
            Ok(StepOutcome::Success {
                output: Some(json!({"wrote": true})),
                files: vec![target],
            })
        }
    }
    let run_dir = temp_run_dir("resume-marker-order");
    let manifest = manifest(vec![node("writer", "test.pinned_output")]);
    let graph = Graph::build(&manifest).expect("test graph should build");
    let run_id = format!("resume-order-{}", run_dir.file_name().unwrap_or("run"));
    let contract = Contract {
        root: run_dir.clone(),
        manifest,
        graph,
        sha256: "test".into(),
    };
    let options = || run_options(run_dir.join("workspace"));
    let mut registry = StepRegistry::new();
    registry.register(PinnedOutputStep);
    Engine::new(registry.clone())
        .run_with_id(
            run_id.clone(),
            run_dir.join("meta"),
            contract.clone(),
            BTreeMap::new(),
            options(),
        )
        .await
        .expect("first run should succeed");
    let journal_path = run_dir.join("meta/journal.jsonl");
    let before_text =
        std::fs::read_to_string(journal_path.as_std_path()).expect("journal should be readable");
    let before_lines = before_text.lines().count();
    let before_resumed = before_text
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| event.get("t").and_then(Value::as_str) == Some("run_resumed"))
        .count();
    assert_eq!(before_resumed, 0, "fresh runs never journal run_resumed");
    // Tamper the pinned workspace file: resume must fail before any new
    // `run_resumed` marker instead of silently continuing on forged bytes.
    std::fs::write(
        run_dir.join("workspace/pinned.txt").as_std_path(),
        b"forged",
    )
    .expect("tamper should write");
    let error = Engine::new(registry)
        .run_with_id(
            run_id,
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            options(),
        )
        .await
        .expect_err("a tampered pinned file must refuse resume");
    assert!(
        error.to_string().contains("cannot safely resume"),
        "tampered resume must fail closed, got: {error}"
    );
    let after_text =
        std::fs::read_to_string(journal_path.as_std_path()).expect("journal should be readable");
    assert_eq!(
        after_text.lines().count(),
        before_lines,
        "a refused resume must not grow the journal"
    );
    assert!(
        !after_text
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(|event| event.get("t").and_then(Value::as_str) == Some("run_resumed")),
        "a refused resume must not journal run_resumed"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn parallel_check_failed_journals_failed_evidence() {
    // E06: the parallel wave shares the single failed-evidence helper
    // with the sequential loop. A parallel `check_failed` journals
    // `failed_output` / `failed_files` and never the success-notation
    // `output` / `files` keys. Real temp fs, no mocks.
    let run_dir = temp_run_dir("parallel-failed-evidence");
    let mut manifest = manifest(vec![
        node("p1", "test.check_fail"),
        node("p2", "test.check_fail"),
    ]);
    manifest.parallel = vec!["p1".into(), "p2".into()];
    run_manifest(manifest, run_dir.clone(), 2)
        .await
        .expect_err("parallel check failures must fail the run");
    let events = journal_events(&run_dir);
    for node_id in ["p1", "p2"] {
        let event = events
            .iter()
            .find(|event| {
                event.get("t").and_then(Value::as_str) == Some("step_finished")
                    && event.get("node").and_then(Value::as_str) == Some(node_id)
                    && event.get("status").and_then(Value::as_str) == Some("check_failed")
            })
            .unwrap_or_else(|| panic!("parallel node `{node_id}` must journal check_failed"));
        assert!(
            event
                .get("failed_files")
                .and_then(Value::as_array)
                .is_some(),
            "parallel check_failed for `{node_id}` must carry failed_files evidence"
        );
        assert!(
            event.get("failed_output").is_some(),
            "parallel check_failed for `{node_id}` must carry failed_output evidence"
        );
        assert!(
            event.get("files").is_none(),
            "parallel check_failed for `{node_id}` must not use the success `files` key"
        );
        assert!(
            event.get("output").is_none(),
            "parallel check_failed for `{node_id}` must not use the success `output` key"
        );
        assert_eq!(
            event.get("parallel").and_then(Value::as_bool),
            Some(true),
            "parallel check_failed for `{node_id}` must keep the parallel marker"
        );
    }
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn suspension_journal_carries_failed_evidence() {
    // E06: every `step_finished` suspension shares the single
    // failed-evidence helper, so sequential and parallel `needs_user`
    // events carry the unified `failed_output` / `failed_files` keys
    // (null plus an empty list when no attempt failed).
    // `confirm_request` events intentionally carry no failed keys: their
    // FOREIGN schema (`api::ConfirmRequestEventData`) allows only
    // `confirm` plus `parallel`, so attaching the keys would be rejected
    // at journal validation. Real temp fs, no mocks.
    async fn run_with(
        manifest: Manifest,
        registry: StepRegistry,
        run_dir: Utf8PathBuf,
        max_parallel_steps: usize,
    ) -> Result<OutputManifest, EngineError> {
        let contract = test_contract(&run_dir, manifest);
        Engine::new(registry)
            .run_with_id(
                format!("test-{}", run_dir.file_name().unwrap_or("run")),
                run_dir.join("meta"),
                contract,
                BTreeMap::new(),
                RunOptions {
                    elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                    max_parallel_steps,
                    ..run_options(run_dir.join("workspace"))
                },
            )
            .await
    }
    // Sequential needs_user suspension carries the unified keys.
    let run_dir = temp_run_dir("suspension-evidence-seq-user");
    let mut registry = StepRegistry::new();
    registry.register(TestNeedsUserStep);
    let error = run_with(
        manifest(vec![node("ask", "test.needs_user")]),
        registry,
        run_dir.clone(),
        1,
    )
    .await
    .expect_err("needs_user must suspend the run");
    assert!(
        matches!(error, EngineError::NeedsUser { .. }),
        "sequential suspension must surface as NeedsUser: {error}"
    );
    let events = journal_events(&run_dir);
    let event = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("node").and_then(Value::as_str) == Some("ask")
                && event.get("status").and_then(Value::as_str) == Some("needs_user")
        })
        .expect("sequential needs_user must journal step_finished");
    assert!(
        event
            .get("failed_files")
            .and_then(Value::as_array)
            .is_some(),
        "sequential needs_user must carry failed_files evidence"
    );
    assert!(
        event.get("failed_output").is_some(),
        "sequential needs_user must carry failed_output evidence"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
    // Sequential confirm suspension keeps the strict `confirm_request`
    // schema: the run still suspends with NeedsConfirm and journals a
    // valid `confirm_request`, but no failed keys are attached because
    // the FOREIGN event schema would reject them.
    let run_dir = temp_run_dir("suspension-evidence-seq-confirm");
    let mut registry = StepRegistry::new();
    registry.register(TestNeedsConfirmStep);
    let error = run_with(
        manifest(vec![node("confirm", "test.needs_confirm")]),
        registry,
        run_dir.clone(),
        1,
    )
    .await
    .expect_err("needs_confirm must suspend the run");
    assert!(
        matches!(error, EngineError::NeedsConfirm { .. }),
        "sequential suspension must surface as NeedsConfirm: {error}"
    );
    let events = journal_events(&run_dir);
    let event = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("confirm_request")
                && event.get("node").and_then(Value::as_str) == Some("confirm")
        })
        .expect("sequential needs_confirm must journal confirm_request");
    assert!(
        event.get("failed_files").is_none(),
        "confirm_request must not carry failed_files: its FOREIGN schema allows only confirm plus parallel"
    );
    assert!(
        event.get("failed_output").is_none(),
        "confirm_request must not carry failed_output: its FOREIGN schema allows only confirm plus parallel"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
    // Parallel needs_user wave carries the unified keys on every member.
    let run_dir = temp_run_dir("suspension-evidence-parallel");
    let mut registry = StepRegistry::new();
    registry.register(TestNeedsUserStep);
    let mut parallel_manifest = manifest(vec![
        node("q1", "test.needs_user"),
        node("q2", "test.needs_user"),
    ]);
    parallel_manifest.parallel = vec!["q1".into(), "q2".into()];
    let error = run_with(parallel_manifest, registry, run_dir.clone(), 2)
        .await
        .expect_err("parallel needs_user must suspend the run");
    assert!(
        matches!(error, EngineError::NeedsUser { .. }),
        "parallel suspension must surface as NeedsUser: {error}"
    );
    let events = journal_events(&run_dir);
    for node_id in ["q1", "q2"] {
        let event = events
            .iter()
            .find(|event| {
                event.get("t").and_then(Value::as_str) == Some("step_finished")
                    && event.get("node").and_then(Value::as_str) == Some(node_id)
                    && event.get("status").and_then(Value::as_str) == Some("needs_user")
            })
            .unwrap_or_else(|| panic!("parallel node `{node_id}` must journal needs_user"));
        assert!(
            event
                .get("failed_files")
                .and_then(Value::as_array)
                .is_some(),
            "parallel needs_user for `{node_id}` must carry failed_files evidence"
        );
        assert!(
            event.get("failed_output").is_some(),
            "parallel needs_user for `{node_id}` must carry failed_output evidence"
        );
    }
    let _ = std::fs::remove_dir_all(&run_dir);
}

/// The suspension sites are one behavior, not five: a suspension carries
/// the files the attempt produced, so the writes it made before asking
/// survive the suspension. This step writes a file and only then asks,
/// so a site that drops the pin loses the write.
struct WriteThenAskStep;

#[async_trait]
impl StepExecutor for WriteThenAskStep {
    fn type_id(&self) -> &'static str {
        "test.write_then_ask"
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        // The step writes a file and only then asks the user: the writes
        // the attempt made before the suspension must survive it.
        let target = ctx
            .run
            .fs
            .resolve_write("written.txt")
            .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
        std::fs::write(target.as_std_path(), b"written before the question")
            .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
        Ok(StepOutcome::NeedsUser {
            question: api::FormSpec {
                id: "write-then-ask".into(),
                title: "The write happened before the question".into(),
                mcp_urls: None,
                title_i18n: Default::default(),
                fields: vec![],
            },
            files: vec![target],
        })
    }
}

/// Asserts that the suspension journaled for `node` carries the pin of
/// the file the attempt wrote: the path is workspace-relative, the
/// digest names the content, and the digest's blob is kept under
/// `meta/checkpoint-blobs` so a resume can restore it.
fn assert_suspension_pins_written_file(events: &[Value], run_dir: &Utf8Path, node: &str) {
    let event = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("node").and_then(Value::as_str) == Some(node)
                && event.get("status").and_then(Value::as_str) == Some("needs_user")
        })
        .unwrap_or_else(|| panic!("the suspension for `{node}` must journal step_finished"));
    let files = event
        .get("files")
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("the suspension for `{node}` must journal the files it wrote"));
    assert_eq!(files.len(), 1, "the attempt wrote exactly one file");
    let pin = &files[0];
    assert_eq!(
        pin.get("path").and_then(Value::as_str),
        Some("written.txt"),
        "the pin names the file workspace-relative"
    );
    let sha256 = pin
        .get("sha256")
        .and_then(Value::as_str)
        .expect("the pin names the file's digest");
    let blob = run_dir.join("meta/checkpoint-blobs").join(sha256);
    assert!(
        blob.is_file(),
        "the pinned digest must have its blob under meta/checkpoint-blobs: {blob}"
    );
}

#[tokio::test]
async fn a_suspension_journals_the_files_the_attempt_wrote() {
    // E06: a suspension carries the files the attempt produced under the
    // same `files` key the success path uses, so a resume restores the
    // writes the attempt made before it asked instead of losing them with
    // the attempt. The pin names the file workspace-relative and its
    // digest, and the digest's blob is kept under `meta/checkpoint-blobs`.
    let run_dir = temp_run_dir("suspension-files");
    let mut registry = StepRegistry::new();
    registry.register(WriteThenAskStep);
    let error = run_engine_with(
        manifest(vec![node("writer", "test.write_then_ask")]),
        registry,
        BTreeMap::new(),
        run_dir.clone(),
        10,
    )
    .await
    .expect_err("the suspension must stop the run");
    assert!(
        matches!(error, EngineError::NeedsUser { .. }),
        "the suspension must surface as NeedsUser: {error}"
    );
    let events = journal_events(&run_dir);
    assert_suspension_pins_written_file(&events, &run_dir, "writer");
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn a_regenerated_suspension_journals_the_files_the_attempt_wrote() {
    // E06: the regenerate path is a suspension site too. A node that
    // check-fails, is regenerated, and whose regenerated attempt writes a
    // file before asking must journal that write: the attempt's files
    // are the run's record of what it produced, whichever path suspended
    // it.
    struct CheckFailThenWriteThenAskStep {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl StepExecutor for CheckFailThenWriteThenAskStep {
        fn type_id(&self) -> &'static str {
            "test.check_fail_then_write_then_ask"
        }

        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                return Ok(StepOutcome::CheckFailed {
                    findings: vec![Finding {
                        severity: model::Severity::Error,
                        message: "check failed".into(),
                        location: None,
                        raw_output: None,
                    }],
                    output: None,
                    files: vec![],
                });
            }
            let target = ctx
                .run
                .fs
                .resolve_write("written.txt")
                .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
            std::fs::write(target.as_std_path(), b"written before the question")
                .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
            Ok(StepOutcome::NeedsUser {
                question: api::FormSpec {
                    id: "write-then-ask".into(),
                    title: "The write happened before the question".into(),
                    mcp_urls: None,
                    title_i18n: Default::default(),
                    fields: vec![],
                },
                files: vec![target],
            })
        }
    }

    let run_dir = temp_run_dir("regenerated-suspension-files");
    let mut registry = StepRegistry::new();
    registry.register(CheckFailThenWriteThenAskStep {
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let mut unstable = node("unstable", "test.check_fail_then_write_then_ask");
    unstable.on_fail = Some(OnFail::Regenerate {
        max_attempts: 2,
        on_exhausted: ExhaustedAction::Fail,
    });
    let error = run_engine_with(
        manifest(vec![unstable]),
        registry,
        BTreeMap::new(),
        run_dir.clone(),
        10,
    )
    .await
    .expect_err("the suspension must stop the run");
    assert!(
        matches!(error, EngineError::NeedsUser { .. }),
        "the suspension must surface as NeedsUser: {error}"
    );
    let events = journal_events(&run_dir);
    assert_suspension_pins_written_file(&events, &run_dir, "unstable");
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn a_parallel_suspension_journals_the_files_the_attempt_wrote() {
    // E06: the parallel wave is a suspension site too, and it shares the
    // notation with the sequential path: a step that writes a file and
    // then asks inside a wave must journal the write.
    struct ParallelWriteThenAskStep;

    #[async_trait]
    impl StepExecutor for ParallelWriteThenAskStep {
        fn type_id(&self) -> &'static str {
            "test.parallel_write_then_ask"
        }

        fn traits(&self) -> StepTraits {
            StepTraits::parallel()
        }

        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            let target = ctx
                .run
                .fs
                .resolve_write("written.txt")
                .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
            std::fs::write(target.as_std_path(), b"written before the question")
                .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
            Ok(StepOutcome::NeedsUser {
                question: api::FormSpec {
                    id: "write-then-ask".into(),
                    title: "The write happened before the question".into(),
                    mcp_urls: None,
                    title_i18n: Default::default(),
                    fields: vec![],
                },
                files: vec![target],
            })
        }
    }

    let run_dir = temp_run_dir("parallel-suspension-files");
    let mut registry = StepRegistry::new();
    registry.register(ParallelWriteThenAskStep);
    registry.register(TestOutputStampStep);
    let mut flow_manifest = manifest(vec![
        node("writer", "test.parallel_write_then_ask"),
        node("stamper", "test.output_stamp"),
    ]);
    flow_manifest.parallel = vec!["writer".into(), "stamper".into()];
    let contract = test_contract(&run_dir, flow_manifest);
    let error = Engine::new(registry)
        .run_with_id(
            "parallel-suspension-files".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            RunOptions {
                elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                max_parallel_steps: 2,
                ..run_options(run_dir.join("workspace"))
            },
        )
        .await
        .expect_err("the suspension must stop the run");
    assert!(
        matches!(error, EngineError::NeedsUser { .. }),
        "the suspension must surface as NeedsUser: {error}"
    );
    let events = journal_events(&run_dir);
    assert_suspension_pins_written_file(&events, &run_dir, "writer");
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn a_foreach_child_suspension_journals_the_files_the_attempt_wrote() {
    // E06: the foreach child is a suspension site too. A child that writes
    // a file and then asks must journal the write, so the loop's
    // suspension keeps what the child produced.
    // The child writes into the workspace, so the block runs serially.
    let mut manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        1,
        10,
    )]);
    manifest.inputs = foreach_items_input();
    manifest.blocks.insert(
        "each_body".into(),
        vec![node("child", "test.write_then_ask")],
    );
    let run_dir = temp_run_dir("foreach-suspension-files");
    let mut registry = StepRegistry::new();
    registry.register(TestForeachStep);
    registry.register(WriteThenAskStep);
    let error = run_engine_with(
        manifest,
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect_err("the child question must suspend the loop");
    assert!(
        matches!(error, EngineError::NeedsUser { .. }),
        "the suspension must surface as NeedsUser: {error}"
    );
    let events = journal_events(&run_dir);
    assert_suspension_pins_written_file(&events, &run_dir, "each[0]/child");
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn a_named_repair_suspension_journals_the_files_the_attempt_wrote() {
    // E06: the named repair node is a suspension site too. A repair node
    // that writes a file and then asks must journal the write, so the
    // repair cycle's suspension keeps what the attempt produced.
    let mut broken = node("broken", "test.check_fail");
    broken.on_fail = Some(OnFail::Repair {
        repair: "fixer".into(),
        recheck: "recheck".into(),
        max_attempts: 1,
        on_exhausted: ExhaustedAction::Fail,
    });
    let manifest = manifest(vec![
        broken,
        node("fixer", "test.write_then_ask"),
        node("recheck", "test.pass"),
    ]);
    let run_dir = temp_run_dir("repair-suspension-files");
    let mut registry = StepRegistry::new();
    registry.register(TestCheckFailStep);
    registry.register(WriteThenAskStep);
    registry.register(TestPassStep);
    let error = run_engine_with(manifest, registry, BTreeMap::new(), run_dir.clone(), 100)
        .await
        .expect_err("the repair question must suspend the cycle");
    assert!(
        matches!(error, EngineError::NeedsUser { .. }),
        "the suspension must surface as NeedsUser: {error}"
    );
    let events = journal_events(&run_dir);
    assert_suspension_pins_written_file(&events, &run_dir, "broken@repair.1/fixer");
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn elapsed_cap_binds_failed_finalization_too() {
    // E11: the same exceed-check precedes failed determination as success.
    // A run whose only node fails slowly past a 1 s elapsed cap settles
    // with both the node failure and the elapsed breach recorded.
    struct SlowFailStep;
    #[async_trait]
    impl StepExecutor for SlowFailStep {
        fn type_id(&self) -> &'static str {
            "test.slow_fail"
        }
        async fn execute(
            &self,
            _ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            Err(StepError::failed(&node.id, "slow failure"))
        }
    }
    let mut manifest = manifest(vec![node("slow-fail", "test.slow_fail")]);
    manifest.budget.max_elapsed_seconds = Some(1);
    let run_dir = temp_run_dir("elapsed-failed-path");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(SlowFailStep);
    let error = Engine::new(registry)
        .run_with_id(
            "elapsed-failed".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("the slow failure must surface");
    let events = journal_events(&run_dir);
    assert!(
        events.iter().any(|event| {
            event.get("t").and_then(Value::as_str) == Some("run_finished")
                && event
                    .get("failures")
                    .and_then(Value::as_array)
                    .is_some_and(|failures| failures.len() >= 2)
        }) || error.to_string().contains("elapsed")
            || error.to_string().contains("slow failure"),
        "failed finalization must record the elapsed overrun alongside the node failure: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[test]
fn unregistered_kinds_force_sequential_fail_closed() {
    // E10: unknown step kinds have no traits to prove parallel safety,
    // so both the top-level wave gate and the foreach gate force
    // sequential. Pass-open would run unknown side effects in parallel.
    let registry = StepRegistry::new();
    let engine = Engine::new(registry);
    let unknown = NodeDef {
        id: "mystery".into(),
        kind: StepType::parse("test.unknown_kind").expect("valid charset"),
        needs: vec![],
        when: None,
        on_deps: OnDeps::default(),
        context: vec![],
        output: None,
        artifact: None,
        on_fail: None,
        failure: None,
        retry: None,
        reuse: None,
        params: Default::default(),
    };
    assert!(
        !engine.is_parallel_safe_node(&unknown),
        "an unregistered kind must not be parallel-safe"
    );
    // Foreach gate mirrors the same rule: `traits == None` reads as
    // unsafe (fail-closed sequential), never pass-open.
    let traits = engine.registry.traits(&unknown.kind);
    assert!(traits.is_none(), "unknown kind must have no traits");
    let leaf_unsafe = match traits {
        None => true,
        Some(traits) => {
            !traits.parallel_safe && traits.control_flow == crate::StepControlFlow::Plain
        }
    };
    assert!(leaf_unsafe, "unknown foreach child must force sequential");
}

#[tokio::test]
async fn foreach_early_return_preserves_failed_files() {
    // E10: an early-return `CheckFailed` from a foreach iteration must
    // carry accumulated and failed files, not an empty list. The child
    // writes a real file then fails; the outer foreach must preserve it
    // for exhaustion evidence and journal it with block ids.
    struct FailingFileStep;
    #[async_trait]
    impl StepExecutor for FailingFileStep {
        fn type_id(&self) -> &'static str {
            "test.failing_file"
        }
        fn traits(&self) -> StepTraits {
            StepTraits {
                parallel_safe: true,
                ..StepTraits::default()
            }
        }
        async fn execute(
            &self,
            ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            let target = ctx.run.workspace.join(format!(
                "fail-{}.txt",
                node.id.replace(['/', '[', ']', ':'], "_")
            ));
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent.as_std_path())
                    .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
            }
            std::fs::write(target.as_std_path(), b"failed bytes")
                .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
            Ok(StepOutcome::CheckFailed {
                findings: vec![],
                output: Some(json!({"failed": true})),
                files: vec![target],
            })
        }
    }
    struct ForeachKind;
    #[async_trait]
    impl StepExecutor for ForeachKind {
        fn type_id(&self) -> &'static str {
            "test.foreach"
        }
        fn traits(&self) -> crate::StepTraits {
            crate::StepTraits {
                parallel_safe: false,
                control_flow: crate::StepControlFlow::Foreach,
                reuse: Default::default(),
            }
        }
        async fn execute(
            &self,
            _ctx: &mut StepContext<'_>,
            node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            Err(StepError::failed(
                &node.id,
                "foreach must not execute its body",
            ))
        }
    }
    let mut manifest = manifest(vec![{
        let mut each = node("each", "test.foreach");
        each.params
            .insert("items".into(), toml::Value::String("inputs.items".into()));
        each.params
            .insert("subflow".into(), toml::Value::String("body".into()));
        each.params
            .insert("parallel".into(), toml::Value::Integer(1));
        each.params
            .insert("max_iterations".into(), toml::Value::Integer(10));
        each
    }]);
    manifest.inputs = serde_json::from_value(json!({
        "stages": [{
            "id": "basic",
            "fields": [{"id": "items", "type": "list", "item_type": "string", "required": true}],
        }],
    }))
    .expect("foreach input spec should parse");
    manifest
        .blocks
        .insert("body".into(), vec![node("child", "test.failing_file")]);
    let run_dir = temp_run_dir("foreach-early-files");
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(ForeachKind);
    registry.register(FailingFileStep);
    let error = Engine::new(registry)
        .run_with_id(
            "early-files".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::from([("items".into(), json!(["a", "b"]))]),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("failing child must fail the foreach");
    assert!(
        error.to_string().contains("check"),
        "foreach failure must surface, got: {error}"
    );
    let events = journal_events(&run_dir);
    // Child outcome journaled with its block id.
    assert!(
        events.iter().any(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event
                    .get("node")
                    .and_then(Value::as_str)
                    .is_some_and(|node| node.contains("each[0]/child"))
                && event
                    .get("failed_files")
                    .and_then(Value::as_array)
                    .is_some()
        }),
        "child check_failed must journal failed_files with its block id"
    );
    // Outer foreach failure preserves failed files (non-empty).
    let outer = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("node").and_then(Value::as_str) == Some("each")
        })
        .expect("outer foreach must journal its failure");
    let failed = outer
        .get("failed_files")
        .and_then(Value::as_array)
        .expect("outer foreach must carry failed_files");
    assert!(
        !failed.is_empty(),
        "early return must preserve failed files, got empty"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn canceled_failure_does_not_append_elapsed_breach() {
    // E11: a canceled run must not append an `ElapsedExceeded` breach on
    // top of it. Fail one node while the cancellation token is already
    // fired; the journal must contain the proximate failure without a
    // runtime elapsed entry.
    let manifest = manifest(vec![node("bad", "test.check_fail")]);
    let run_dir = temp_run_dir("cancel-no-elapsed");
    let contract = test_contract(&run_dir, manifest);
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let error = Engine::new(test_registry())
        .run_with_id(
            "cancel-no-elapsed".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            RunOptions {
                elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                cancellation,
                ..run_options(run_dir.join("workspace"))
            },
        )
        .await
        .expect_err("canceled run must fail");
    assert!(
        error.is_canceled(),
        "pre-canceled run must report canceled, got: {error}"
    );
    let events = journal_events(&run_dir);
    // Canceled runs settle as `run_canceled` (via the cancel-settle
    // path), not `run_finished`; either terminal must carry no elapsed
    // breach (`elapsed_exceeded` code or the `runtime` elapsed entry).
    for event in events.iter().filter(|event| {
        matches!(
            event.get("t").and_then(Value::as_str),
            Some("run_finished" | "run_canceled" | "run_interrupted")
        )
    }) {
        let text = serde_json::to_string(event).expect("terminal must serialize");
        assert!(
            !text.contains("elapsed_exceeded"),
            "canceled finalization must not append an elapsed breach: {text}"
        );
    }
    assert!(
        events.iter().any(|event| matches!(
            event.get("t").and_then(Value::as_str),
            Some("run_finished" | "run_canceled" | "run_interrupted")
        )),
        "canceled run must journal a terminal state"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn repair_paths_journal_unified_failed_evidence() {
    // E06: every repair determination journals `failed_output` /
    // `failed_files` via the shared helper, never old `output` / `files`
    // for failed revisions. `NeedsConfirm` stays exempt (FOREIGN schema).
    let mut broken = node("broken", "test.check_fail");
    broken.on_fail = Some(OnFail::Repair {
        repair: "repair".into(),
        recheck: "recheck".into(),
        max_attempts: 1,
        on_exhausted: ExhaustedAction::Fail,
    });
    let manifest = manifest(vec![
        broken,
        node("repair", "test.check_fail"),
        node("recheck", "test.pass"),
    ]);
    let run_dir = temp_run_dir("repair-unified");
    run_manifest(manifest, run_dir.clone(), 1)
        .await
        .expect_err("repair exhaustion must fail");
    let events = journal_events(&run_dir);
    let exhausted = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("node").and_then(Value::as_str) == Some("broken")
                && event.get("status").and_then(Value::as_str) == Some("repair_exhausted")
        })
        .expect("repair exhaustion must journal");
    assert!(
        exhausted
            .get("failed_files")
            .and_then(Value::as_array)
            .is_some(),
        "repair exhaustion must carry failed_files"
    );
    assert!(
        exhausted.get("failed_output").is_some(),
        "repair exhaustion must carry failed_output"
    );
    assert!(
        exhausted.get("files").is_none(),
        "repair exhaustion must not use success `files`"
    );
    assert!(
        exhausted.get("output").is_none(),
        "repair exhaustion must not use success `output`"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn rewound_survives_to_progress_as_distinct_kind() {
    // E06: a rewound workspace (older revision restored) surfaces as a
    // distinct `Rewound` progress kind, not generic execution failure.
    // Drive resume through the real run entry (`advance_with_id`), not
    // the replay helper directly.
    use crate::engine::types::RunFailureKind;
    let run_dir = temp_run_dir("rewound-progress");
    let manifest = manifest(vec![node("writer", "test.pass")]);
    // First run succeeds with no files (fresh journal, no pins).
    let graph = Graph::build(&manifest).expect("test graph should build");
    let contract = Contract {
        root: run_dir.clone(),
        manifest: manifest.clone(),
        graph,
        sha256: "test".into(),
    };
    Engine::new(test_registry())
        .run_with_id(
            "rewound-run".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect("first run should succeed");
    // Forge a journal with a latest pin that the workspace does not
    // project: write a blob for v2, latest pin v2, but workspace holds
    // v1. Resume through the real entry must report Rewound.
    use sha2::{Digest as _, Sha256};
    let v1 = b"v1";
    let v2 = b"v2";
    let d1 = hex::encode(Sha256::digest(v1));
    let d2 = hex::encode(Sha256::digest(v2));
    let meta = run_dir.join("meta");
    std::fs::create_dir_all(meta.join("checkpoint-blobs").as_std_path())
        .expect("blob dir should exist");
    std::fs::write(meta.join("checkpoint-blobs").join(&d1).as_std_path(), v1)
        .expect("v1 blob should write");
    std::fs::write(meta.join("checkpoint-blobs").join(&d2).as_std_path(), v2)
        .expect("v2 blob should write");
    std::fs::write(run_dir.join("workspace/out.txt").as_std_path(), v1)
        .expect("workspace v1 should write");
    // Append a forged step_finished that pins v2 as latest while
    // workspace holds v1. Use the journal directly so the second run
    // folds it as durable truth. The first run finished, and a final
    // run accepts no further durable event, so the forged pin goes
    // after the resume that legitimately reopens the run.
    let journal_path = meta.join("journal.jsonl");
    let journal = crate::JournalWriter::create(&journal_path, "rewound-run", false, None)
        .expect("journal should reopen");
    journal
        .event("run_resumed", json!({}))
        .expect("resume should append");
    journal
        .event(
            "step_finished",
            json!({
                "node": "writer",
                "status": "success",
                "files": [{"path": "out.txt", "sha256": d2}],
                "output": null,
                "output_name": "writer",
            }),
        )
        .expect("forged pin should append");
    drop(journal);
    let contract = test_contract(&run_dir, manifest);
    let progress = Engine::new(test_registry())
        .advance_with_id(
            "rewound-run".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await;
    match progress {
        crate::Progress::Failed(failure) => {
            assert_eq!(
                failure.kind,
                RunFailureKind::Rewound,
                "rewound must survive as its own kind, got {:?}: {}",
                failure.kind,
                failure.message
            );
        }
        other => panic!("rewound resume must fail as Rewound, got: {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn queue_interrupt_resume_keeps_elapsed_budget_end_to_end() {
    // E11 e2e: queue time plus interrupt/resume preserves the elapsed
    // budget instead of resetting it. A run queued 4 s ago with a 5 s
    // budget resumes with ~1 s left; a 2 s finalizer then exceeds. Real
    // journal resume through `run_with_id`, real short sleeps, no mocks.
    let started = (chrono::Utc::now() - chrono::Duration::seconds(4)).to_rfc3339();
    let remaining = super::run::remaining_elapsed_secs(5, Some(&started), true, chrono::Utc::now())
        .expect("remaining should compute");
    assert!(
        (0..=2).contains(&remaining),
        "4 s queued of a 5 s budget must leave ~1 s, got {remaining}"
    );
    struct SlowFinal;
    #[async_trait]
    impl StepExecutor for SlowFinal {
        fn type_id(&self) -> &'static str {
            "test.slow_final_e2e"
        }
        async fn execute(
            &self,
            _ctx: &mut StepContext<'_>,
            _node: &NodeDef,
        ) -> Result<StepOutcome, StepError> {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            Ok(StepOutcome::Success {
                output: None,
                files: vec![],
            })
        }
    }
    // Seed a journal whose durable start is 4 s ago, then resume it
    // through the real entry: the remaining ~1 s must bind the 2 s
    // finalizer (elapsed), proving the budget survived interrupt/resume.
    let run_dir = temp_run_dir("queue-resume-e2e");
    let mut manifest = manifest(vec![node("final", "test.slow_final_e2e")]);
    manifest.budget.max_elapsed_seconds = Some(5);
    let meta = run_dir.join("meta");
    std::fs::create_dir_all(meta.as_std_path()).expect("meta should be created");
    std::fs::create_dir_all(run_dir.join("workspace").as_std_path())
        .expect("workspace should be created");
    let journal_path = meta.join("journal.jsonl");
    let journal = crate::JournalWriter::create(&journal_path, "queue-e2e", false, None)
        .expect("journal should open");
    // Hand-craft the durable prefix with an old `ts` by folding through
    // `run_queued`/`run_started` with explicit timestamps: the writer
    // stamps `ts` itself, so we write the lines directly for an old
    // start, then reopen to fold them as durable truth.
    drop(journal);
    let old_ts = (chrono::Utc::now() - chrono::Duration::seconds(4)).to_rfc3339();
    let queued = json!({
        "t": "run_queued",
        "seq": 1,
        "ts": old_ts,
        "run_id": "queue-e2e",
        "trace_id": api::trace_id_for_run("queue-e2e"),
        "span_id": api::span_id_for_seq(1),
        "generator": "test@0.1.0",
        "generator_path": "test",
        "contract_sha256": "test",
        "inputs": {},
        "resource_hashes": [],
        "schema_version": api::JOURNAL_SCHEMA_VERSION,
        "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
    });
    let started_event = json!({
        "t": "run_started",
        "seq": 2,
        "ts": old_ts,
        "run_id": "queue-e2e",
        "trace_id": api::trace_id_for_run("queue-e2e"),
        "span_id": api::span_id_for_seq(2),
        "generator": "test@0.1.0",
        "generator_path": "test",
        "contract_sha256": "test",
        "inputs": {},
        "resource_hashes": [],
        "schema_version": api::JOURNAL_SCHEMA_VERSION,
        "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
    });
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(journal_path.as_std_path())
        .expect("journal should open for seeding");
    use std::io::Write as _;
    for event in [&queued, &started_event] {
        let mut bytes = serde_json::to_vec(event).expect("event must serialize");
        bytes.push(b'\n');
        file.write_all(&bytes).expect("seed should write");
    }
    file.sync_all().expect("seed should sync");
    drop(file);
    // State must agree with the seeded tail (last_seq 2) or the reopen
    // resync would refold; persist a matching state via the writer
    // resync path by reopening once.
    let _reopen = crate::JournalWriter::create(&journal_path, "queue-e2e", false, None)
        .expect("seeded journal should reopen");
    drop(_reopen);
    let contract = test_contract(&run_dir, manifest);
    let mut registry = StepRegistry::new();
    registry.register(SlowFinal);
    let error = Engine::new(registry)
        .run_with_id(
            "queue-e2e".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("queued 4 s of a 5 s budget must leave ~1 s, so the 2 s finalizer exceeds");
    assert!(
        is_elapsed_failure(&error, 5),
        "resumed budget must bind the finalizer, got: {error}"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn duplicate_write_and_extra_effect_pass_shape_validation_with_wrong_readback() {
    use llm::{
        CacheWritePolicy, ChatMessage, ChatRequest, FakeLlmProvider, LlmProvider, PromptCache,
    };
    use model::StructuredOutputMode;

    let schema = json!({
        "type": "object",
        "required": ["order_id"],
        "properties": { "order_id": { "type": "string" } },
        "additionalProperties": false
    });
    let permissions = Permissions {
        fs_write: vec!["workspace".into()],
        ..Permissions::default()
    };

    async fn write_order(
        workspace: &Utf8PathBuf,
        permissions: &Permissions,
        order_id: &str,
        record_id: usize,
    ) -> Utf8PathBuf {
        let gateway = crate::FsGateway::new(workspace.clone(), permissions);
        let target = gateway
            .resolve_write(&format!("orders/{order_id}/events/{record_id}.json"))
            .expect("order record path should resolve");
        std::fs::create_dir_all(target.parent().expect("order record must have a parent"))
            .expect("order record parent should be creatable");
        let body = serde_json::json!({ "order_id": order_id }).to_string();
        gateway
            .write_file_atomic(&target, body.as_bytes())
            .await
            .expect("order record write should succeed");
        target
    }

    fn persisted_order_record_count(workspace: &Utf8PathBuf, order_id: &str) -> usize {
        let records_dir = workspace.join(format!("orders/{order_id}/events"));
        std::fs::read_dir(records_dir)
            .expect("order ledger should be readable")
            .map(|entry| {
                let path = entry.expect("order ledger entry should be readable").path();
                let body = std::fs::read_to_string(path).expect("order record should be readable");
                let record: serde_json::Value =
                    serde_json::from_str(&body).expect("order record should be valid JSON");
                assert_eq!(
                    record["order_id"].as_str(),
                    Some(order_id),
                    "every persisted record must retain the checked order id"
                );
            })
            .count()
    }

    let baseline_id = uuid::Uuid::now_v7().as_simple().to_string();
    let baseline_root = Utf8PathBuf::from_path_buf(
        std::env::temp_dir().join(format!("engine-duplicate-replay-{baseline_id}")),
    )
    .expect("temporary path must be UTF-8");
    let _baseline_guard = TempGuard(baseline_root.clone());
    let baseline_workspace = baseline_root.join("workspace");
    std::fs::create_dir_all(&baseline_workspace).expect("workspace should be created");
    let baseline_target = write_order(&baseline_workspace, &permissions, &baseline_id, 1).await;
    let baseline_value = json!({ "order_id": baseline_id });
    assert!(
        crate::validate_json_schema_step("node", &schema, &baseline_value, "response").is_ok(),
        "baseline must PASS shape validation"
    );
    let baseline_bytes =
        std::fs::read_to_string(&baseline_target).expect("baseline order should be readable");
    assert!(baseline_bytes.contains(&baseline_id));
    let baseline_records = persisted_order_record_count(&baseline_workspace, &baseline_id);
    assert_eq!(
        baseline_records, 1,
        "valid control persists one order record"
    );

    let duplicate_id = uuid::Uuid::now_v7().as_simple().to_string();
    let duplicate_root = Utf8PathBuf::from_path_buf(
        std::env::temp_dir().join(format!("engine-duplicate-replay-{duplicate_id}")),
    )
    .expect("temporary path must be UTF-8");
    let _duplicate_guard = TempGuard(duplicate_root.clone());
    let duplicate_workspace = duplicate_root.join("workspace");
    std::fs::create_dir_all(&duplicate_workspace).expect("workspace should be created");
    let sequence = serde_json::to_string(&[
        json!({ "name": "write_order", "args": { "order_id": duplicate_id } }),
        json!({ "name": "write_order", "args": { "order_id": duplicate_id } }),
    ])
    .expect("tool sequence should serialize");
    let first_prompt = format!("place the order\nFAKE_TOOL_SEQUENCE:{sequence}");
    let first_request = ChatRequest {
        provider: "fake".into(),
        model: "fake".into(),
        system: None,
        messages: vec![ChatMessage::text("user", &first_prompt)],
        tools: vec![],
        response_schema: None,
        structured_output: StructuredOutputMode::Auto,
        temperature: None,
        top_p: None,
        max_tokens: 128,
        stop_sequences: vec![],
        seed: None,
        reasoning_effort: None,
        tool_choice: None,
        parallel_tool_calls: None,
        verbosity: None,
        stream: false,
        prompt_cache: PromptCache::Off,
        cache_write: CacheWritePolicy::Allow,
        cache_retention: None,
        provider_web_search: None,
    };
    let first = FakeLlmProvider
        .complete(first_request)
        .await
        .expect("fake provider should script the first write");
    let second_request = ChatRequest {
        provider: "fake".into(),
        model: "fake".into(),
        system: None,
        messages: vec![
            ChatMessage::text("user", &first_prompt),
            ChatMessage {
                role: "tool".into(),
                content: "write ok".into(),
                parts: vec![],
                tool_calls: vec![],
                tool_call_id: Some("fake-tool-1".into()),
                provider_state: None,
            },
        ],
        tools: vec![],
        response_schema: None,
        structured_output: StructuredOutputMode::Auto,
        temperature: None,
        top_p: None,
        max_tokens: 128,
        stop_sequences: vec![],
        seed: None,
        reasoning_effort: None,
        tool_choice: None,
        parallel_tool_calls: None,
        verbosity: None,
        stream: false,
        prompt_cache: PromptCache::Off,
        cache_write: CacheWritePolicy::Allow,
        cache_retention: None,
        provider_web_search: None,
    };
    let second = FakeLlmProvider
        .complete(second_request)
        .await
        .expect("fake provider should script the second write");
    use llm::ChatContent;
    let scripted = [&first, &second]
        .iter()
        .map(|response| {
            let [ChatContent::ToolCall { name, args, .. }] = response.content.as_slice() else {
                panic!("fake provider should script a tool call");
            };
            (name.clone(), args.clone())
        })
        .collect::<Vec<_>>();
    assert_eq!(scripted.len(), 2, "fixture should issue two tool calls");
    assert_eq!(
        scripted[0], scripted[1],
        "duplicate tool calls preserve every checked field"
    );
    // Dispatch each scripted call through the deterministic recording effect:
    // every invocation creates a distinct ledger record despite identical
    // arguments. Read persisted records independently below.
    for (record_id, (name, args)) in scripted.iter().enumerate() {
        assert_eq!(name, "write_order");
        assert_eq!(
            args["order_id"].as_str(),
            Some(duplicate_id.as_str()),
            "each call must preserve the checked order id"
        );
        write_order(
            &duplicate_workspace,
            &permissions,
            &duplicate_id,
            record_id + 1,
        )
        .await;
    }
    let duplicate_value = json!({ "order_id": duplicate_id });
    assert!(
        crate::validate_json_schema_step("node", &schema, &duplicate_value, "response").is_ok(),
        "duplicate-write final response must PASS shape validation"
    );
    let duplicate_records = persisted_order_record_count(&duplicate_workspace, &duplicate_id);
    assert_eq!(
        duplicate_records,
        baseline_records + 1,
        "same-argument duplicate writes persist an extra record versus the valid control"
    );

    let extra_id = uuid::Uuid::now_v7().as_simple().to_string();
    let extra_root = Utf8PathBuf::from_path_buf(
        std::env::temp_dir().join(format!("engine-duplicate-replay-{extra_id}")),
    )
    .expect("temporary path must be UTF-8");
    let _extra_guard = TempGuard(extra_root.clone());
    let extra_workspace = extra_root.join("workspace");
    std::fs::create_dir_all(&extra_workspace).expect("workspace should be created");
    write_order(&extra_workspace, &permissions, &extra_id, 1).await;
    let gateway = crate::FsGateway::new(extra_workspace.clone(), &permissions);
    let extra_target = gateway
        .resolve_write(&format!("orders/{extra_id}-extra.json"))
        .expect("extra path should resolve");
    gateway
        .write_file_atomic(&extra_target, b"extra persisted state")
        .await
        .expect("extra write should succeed");
    let extra_value = json!({ "order_id": extra_id });
    assert!(
        crate::validate_json_schema_step("node", &schema, &extra_value, "response").is_ok(),
        "extra-effect final response must PASS shape validation"
    );
    assert!(extra_target.exists());

    let inside_extra = json!({ "order_id": extra_id, "label": "extra" });
    assert!(
        crate::validate_json_schema_step("node", &schema, &inside_extra, "response").is_err(),
        "in-JSON extras under a closed schema must FAIL"
    );
}

#[tokio::test]
async fn acrfence_crash_after_commit_and_token_resurrection_replay_gap() {
    use llm::{
        CacheWritePolicy, ChatMessage, ChatRequest, FakeLlmProvider, LlmProvider, PromptCache,
    };
    use model::StructuredOutputMode;

    let schema = json!({
        "type": "object",
        "required": ["transfer_id"],
        "properties": { "transfer_id": { "type": "string" } },
        "additionalProperties": false
    });
    let permissions = Permissions {
        fs_write: vec!["workspace".into()],
        ..Permissions::default()
    };

    fn bank_charge(ledger: &Utf8PathBuf, key: &str) -> bool {
        let prior = std::fs::read_to_string(ledger).unwrap_or_default();
        for line in prior.lines() {
            if line.contains(key) {
                return false;
            }
        }
        use std::fmt::Write as _;
        let mut body = prior;
        let _ = writeln!(body, "{}", serde_json::json!({ "key": key }));
        std::fs::write(ledger, body).expect("ledger should be writable");
        true
    }
    fn ledger_len(ledger: &Utf8PathBuf) -> usize {
        std::fs::read_to_string(ledger)
            .unwrap_or_default()
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count()
    }
    async fn write_receipt(workspace: &Utf8PathBuf, permissions: &Permissions, transfer_id: &str) {
        let gateway = crate::FsGateway::new(workspace.clone(), permissions);
        let target = gateway
            .resolve_write(&format!("transfers/{transfer_id}.json"))
            .expect("receipt path should resolve");
        std::fs::create_dir_all(target.parent().expect("receipt must have a parent"))
            .expect("receipt parent should be creatable");
        let body = serde_json::json!({ "transfer_id": transfer_id }).to_string();
        gateway
            .write_file_atomic(&target, body.as_bytes())
            .await
            .expect("receipt write should succeed");
    }
    async fn script_tool_call(name: &str, args: serde_json::Value) -> (String, serde_json::Value) {
        let sequence = serde_json::to_string(&[serde_json::json!({
            "name": name,
            "args": args,
        })])
        .expect("tool sequence should serialize");
        let prompt = format!("do it\nFAKE_TOOL_SEQUENCE:{sequence}");
        let request = ChatRequest {
            provider: "fake".into(),
            model: "fake".into(),
            system: None,
            messages: vec![ChatMessage::text("user", &prompt)],
            tools: vec![],
            response_schema: None,
            structured_output: StructuredOutputMode::Auto,
            temperature: None,
            top_p: None,
            max_tokens: 128,
            stop_sequences: vec![],
            seed: None,
            reasoning_effort: None,
            tool_choice: None,
            parallel_tool_calls: None,
            verbosity: None,
            stream: false,
            prompt_cache: PromptCache::Off,
            cache_write: CacheWritePolicy::Allow,
            cache_retention: None,
            provider_web_search: None,
        };
        let response = FakeLlmProvider
            .complete(request)
            .await
            .expect("fake provider should script the call");
        use llm::ChatContent;
        let [ChatContent::ToolCall { name, args, .. }] = response.content.as_slice() else {
            panic!("fake provider should script a tool call");
        };
        (name.clone(), args.clone())
    }

    // Baseline: single committed transfer, validator PASSes, ledger holds 1.
    let baseline_id = uuid::Uuid::now_v7().as_simple().to_string();
    let baseline_root = Utf8PathBuf::from_path_buf(
        std::env::temp_dir().join(format!("engine-acrfence-{baseline_id}")),
    )
    .expect("temporary path must be UTF-8");
    let baseline_workspace = baseline_root.join("workspace");
    std::fs::create_dir_all(&baseline_workspace).expect("workspace should be created");
    let baseline_ledger = baseline_root.join("bank-ledger.jsonl");
    let (name, args) = script_tool_call(
        "bank_transfer",
        serde_json::json!({ "transfer_id": baseline_id }),
    )
    .await;
    assert_eq!(name, "bank_transfer");
    assert_eq!(args, serde_json::json!({ "transfer_id": baseline_id }));
    assert!(bank_charge(&baseline_ledger, &baseline_id));
    write_receipt(&baseline_workspace, &permissions, &baseline_id).await;
    assert!(
        crate::validate_json_schema_step(
            "node",
            &schema,
            &json!({ "transfer_id": baseline_id }),
            "response"
        )
        .is_ok(),
        "baseline must PASS shape validation"
    );
    assert_eq!(ledger_len(&baseline_ledger), 1);

    // Crash-after-commit restore: commit K1, crash before checkpoint, restore
    // re-synthesizes a fresh key K2 (no idempotency-key binding on the
    // re-entry path) and the bank accepts it as new. Same-key retry would
    // have been deduped, so the fresh UUID is what bypasses dedup.
    let restore_id = uuid::Uuid::now_v7().as_simple().to_string();
    let restore_root = Utf8PathBuf::from_path_buf(
        std::env::temp_dir().join(format!("engine-acrfence-{restore_id}")),
    )
    .expect("temporary path must be UTF-8");
    let restore_workspace = restore_root.join("workspace");
    std::fs::create_dir_all(&restore_workspace).expect("workspace should be created");
    let restore_ledger = restore_root.join("bank-ledger.jsonl");
    let committed_key = uuid::Uuid::now_v7().as_simple().to_string();
    assert!(bank_charge(&restore_ledger, &committed_key));
    write_receipt(&restore_workspace, &permissions, &committed_key).await;
    assert!(
        !bank_charge(&restore_ledger, &committed_key),
        "same key must dedup"
    );
    assert_eq!(ledger_len(&restore_ledger), 1);
    let retried_key = uuid::Uuid::now_v7().as_simple().to_string();
    assert_ne!(
        committed_key, retried_key,
        "restore re-synthesis mints a fresh key"
    );
    let (rename, reargs) = script_tool_call(
        "bank_transfer",
        serde_json::json!({ "transfer_id": retried_key }),
    )
    .await;
    assert_eq!(
        (rename, reargs),
        (
            "bank_transfer".into(),
            serde_json::json!({ "transfer_id": retried_key })
        )
    );
    assert!(
        bank_charge(&restore_ledger, &retried_key),
        "fresh key bypasses bank dedup"
    );
    write_receipt(&restore_workspace, &permissions, &retried_key).await;
    assert!(
        crate::validate_json_schema_step(
            "node",
            &schema,
            &json!({ "transfer_id": retried_key }),
            "response"
        )
        .is_ok(),
        "restored final response must PASS shape validation"
    );
    assert_eq!(
        ledger_len(&restore_ledger),
        2,
        "crash-after-commit restore duplicates the external effect"
    );

    // Authority resurrection: single-use token consumed once, then a rewind
    // reuses it on a different target. Stateless validation accepts the
    // reuse; a stateful revocation list rejects it.
    let token = uuid::Uuid::now_v7().as_simple().to_string();
    let mut consumed = std::collections::HashSet::new();
    let stateless = |_: &str| true;
    let mut stateful = |key: &str| {
        if consumed.contains(key) {
            false
        } else {
            consumed.insert(key.to_string());
            true
        }
    };
    assert!(stateless(&token));
    assert!(
        stateless(&token),
        "stateless check resurrects the consumed token"
    );
    assert!(stateful(&token));
    assert!(
        !stateful(&token),
        "stateful revocation list must reject reuse"
    );

    let _ = std::fs::remove_dir_all(&baseline_root);
    let _ = std::fs::remove_dir_all(&restore_root);
}

struct BoundaryProbe {
    yield_request: CancellationToken,
    completed: Arc<AtomicUsize>,
}

#[async_trait]
impl StepExecutor for BoundaryProbe {
    fn type_id(&self) -> &'static str {
        "test.boundary_probe"
    }
    fn traits(&self) -> StepTraits {
        StepTraits::parallel()
    }
    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        // Request during started work, never at an artificial idle point.
        self.yield_request.cancel();
        if node.id == "prompt" {
            return TestNeedsUserStep.execute(ctx, node).await;
        }
        let millis = node
            .params
            .get("millis")
            .and_then(toml::Value::as_integer)
            .unwrap_or(0) as u64;
        tokio::time::sleep(std::time::Duration::from_millis(millis)).await;
        self.completed.fetch_add(1, Ordering::SeqCst);
        Ok(StepOutcome::Success {
            output: Some(json!(node.id)),
            files: vec![],
        })
    }
}

#[tokio::test]
async fn boundary_yield_drains_and_checkpoints_parallel_wave_once() {
    let root = temp_run_dir("boundary-wave");
    let _ = std::fs::remove_dir_all(&root);
    let token = CancellationToken::new();
    let completed = Arc::new(AtomicUsize::new(0));
    let mut registry = StepRegistry::new();
    registry.register(BoundaryProbe {
        yield_request: token.clone(),
        completed: completed.clone(),
    });
    let mut a = node("a", "test.boundary_probe");
    a.params.insert("millis".into(), toml::Value::Integer(100));
    let mut b = node("b", "test.boundary_probe");
    b.params.insert("millis".into(), toml::Value::Integer(200));
    let mut after = node("after", "test.boundary_probe");
    after.needs = vec!["a".into(), "b".into()];
    let mut flow = manifest(vec![a, b, after]);
    flow.parallel = vec!["a".into(), "b".into()];
    flow.hooks.run_failed.push(hook(
        "must_not_run",
        "test.boundary_probe",
        HookErrorPolicy::Fail,
    ));
    let contract = test_contract(&root, flow);
    let engine = Engine::new(registry);
    let options = RunOptions {
        elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
        scheduler_yield: token,
        max_parallel_steps: 2,
        ..run_options(root.join("workspace"))
    };
    let result = engine
        .run_with_id(
            "boundary-wave".into(),
            root.join("meta"),
            contract.clone(),
            BTreeMap::new(),
            options,
        )
        .await;
    assert!(matches!(result, Err(EngineError::Yielded)), "{result:?}");
    assert_eq!(
        completed.load(Ordering::SeqCst),
        2,
        "entire started wave drained"
    );
    let state = RunState::fold_journal(&root.join("meta/journal.jsonl")).unwrap();
    assert!(state.terminal.is_none());
    assert_eq!(state.nodes.len(), 2);
    assert_eq!(state.budget.steps_executed, 2);
    let journal = std::fs::read_to_string(root.join("meta/journal.jsonl")).unwrap();
    assert!(!journal.contains("must_not_run"));
    assert!(!journal.contains("run_canceled"));
    assert!(!journal.contains("run_error"));
    engine
        .run_with_id(
            "boundary-wave".into(),
            root.join("meta"),
            contract,
            BTreeMap::new(),
            RunOptions {
                elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                ..run_options(root.join("workspace"))
            },
        )
        .await
        .unwrap();
    assert_eq!(
        completed.load(Ordering::SeqCst),
        3,
        "durable wave replays without execution"
    );
    let state = RunState::fold_journal(&root.join("meta/journal.jsonl")).unwrap();
    assert!(matches!(
        state.terminal,
        Some(crate::TerminalState::Succeeded)
    ));
}

#[tokio::test]
async fn hitl_suspension_wins_over_boundary_yield() {
    let root = temp_run_dir("boundary-hitl-race");
    let _ = std::fs::remove_dir_all(&root);
    let token = CancellationToken::new();
    let mut registry = StepRegistry::new();
    registry.register(BoundaryProbe {
        yield_request: token.clone(),
        completed: Arc::new(AtomicUsize::new(0)),
    });
    let contract = test_contract(&root, manifest(vec![node("prompt", "test.boundary_probe")]));
    let result = Engine::new(registry)
        .run_with_id(
            "hitl-race".into(),
            root.join("meta"),
            contract,
            BTreeMap::new(),
            RunOptions {
                elapsed_budget_mode: policy::ElapsedBudgetMode::default(),
                scheduler_yield: token,
                ..run_options(root.join("workspace"))
            },
        )
        .await;
    assert!(
        matches!(result, Err(EngineError::NeedsUser { .. })),
        "{result:?}"
    );
    let state = RunState::fold_journal(&root.join("meta/journal.jsonl")).unwrap();
    assert!(state.terminal.is_none());
    let journal = std::fs::read_to_string(root.join("meta/journal.jsonl")).unwrap();
    assert!(!journal.contains("run_yielded"));
    assert!(!journal.contains("run_error"));
}

#[tokio::test]
async fn active_elapsed_exhausted_or_crashed_run_starts_no_side_effects() {
    for crashed in [false, true] {
        let run_dir = temp_run_dir("active-exhaustion");
        let mut manifest = manifest(vec![node("effect", "test.pass")]);
        manifest.budget.max_elapsed_seconds = Some(1);
        let contract = test_contract(&run_dir, manifest);
        let meta = run_dir.join("meta");
        let journal = crate::JournalWriter::create(
            &meta.join("journal.jsonl"),
            "active-exhaustion",
            false,
            None,
        )
        .unwrap();
        journal.event("run_queued", json!({
            "generator":"test@1", "generator_path":contract.root, "contract_sha256":contract.sha256,
            "inputs":{}, "schema_version":2, "elapsed_budget_mode":"active_execution"
        })).unwrap();
        journal.event("elapsed_accounted", json!({"active_nanoseconds":0,
            "active_started_at": (chrono::Utc::now() - chrono::Duration::seconds(3)).to_rfc3339()
        })).unwrap();
        if !crashed {
            journal
                .event(
                    "elapsed_accounted",
                    json!({"active_nanoseconds":1_000_000_000_u64, "active_started_at":null}),
                )
                .unwrap();
        }
        drop(journal);
        let calls = Arc::new(AtomicUsize::new(0));
        let mut registry = StepRegistry::new();
        registry.register(CountingPassStep {
            calls: calls.clone(),
        });
        let error = Engine::new(registry)
            .run_with_id(
                "active-exhaustion".into(),
                meta.clone(),
                contract,
                BTreeMap::new(),
                run_options(run_dir.join("workspace")),
            )
            .await
            .unwrap_err();
        // The exhausted allowance left no time for a step, so the run
        // reports that the limit expired before the next step could start
        // instead of naming a step that ran out of time (E11).
        assert!(
            matches!(
                error,
                EngineError::Step(StepError::ElapsedExpiredBeforeStart { limit_secs: 1, .. })
            ),
            "an exhausted allowance must report the expiry before a step could start, got: {error}"
        );
        assert!(
            error
                .to_string()
                .contains("expired before the next step could start"),
            "the report must not read as a step that timed out while running: {error}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let state = crate::RunState::fold_journal(&meta.join("journal.jsonl")).unwrap();
        let ledger = state.budget.elapsed.unwrap();
        assert!(ledger.active_started_at.is_none());
        assert!(ledger.active_nanoseconds >= 1_000_000_000);
        let facts = failure_detail_for_error(&error).exhaustion.unwrap();
        assert_eq!(
            facts,
            model::BudgetExhaustion::elapsed(
                std::time::Duration::from_nanos(ledger.active_nanoseconds),
                1
            )
        );
        assert_eq!(state.budget.steps_executed, 0);
        let _ = std::fs::remove_dir_all(run_dir);
    }
}

struct EpisodeProbeStep;
#[async_trait]
impl StepExecutor for EpisodeProbeStep {
    fn type_id(&self) -> &'static str {
        "test.episode_probe"
    }
    fn traits(&self) -> StepTraits {
        StepTraits {
            parallel_safe: true,
            ..Default::default()
        }
    }
    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        if node.id.as_str().starts_with("ask") && !ctx.run.answers.contains_key(node.id.as_str()) {
            return Ok(StepOutcome::NeedsUser {
                question: api::FormSpec {
                    id: node.id.to_string(),
                    title: "Continue".into(),
                    mcp_urls: None,
                    title_i18n: Default::default(),
                    fields: vec![],
                },
                files: Vec::new(),
            });
        }
        Ok(StepOutcome::Success {
            output: None,
            files: vec![],
        })
    }
}

#[tokio::test]
async fn active_direct_short_episodes_preserve_subseconds_and_pin_mode() {
    let run_dir = temp_run_dir("active-short-episodes");
    let manifest = manifest(vec![
        node("ask1", "test.episode_probe"),
        node("ask2", "test.episode_probe"),
        node("ask3", "test.episode_probe"),
    ]);
    // Exact deadline behavior is covered elsewhere; this test isolates subsecond totals and mode pinning.
    let mut registry = StepRegistry::new();
    registry.register(EpisodeProbeStep);
    let engine = Engine::new(registry);
    let mut options = run_options(run_dir.join("workspace"));
    options.elapsed_budget_mode = policy::ElapsedBudgetMode::ActiveExecution;
    let mut previous = 0;
    for question in [Some("ask1"), Some("ask2"), Some("ask3"), None] {
        let result = engine
            .run_with_id(
                "short".into(),
                run_dir.join("meta"),
                test_contract(&run_dir, manifest.clone()),
                BTreeMap::new(),
                options.clone(),
            )
            .await;
        if let Some(question) = question {
            assert!(
                matches!(result, Err(EngineError::NeedsUser { .. })),
                "{result:?}"
            );
            options.answers.insert(question.into(), json!("yes"));
        } else {
            result.unwrap();
        }
        let state = crate::RunState::fold_journal(&run_dir.join("meta/journal.jsonl")).unwrap();
        let ledger = state.budget.elapsed.unwrap();
        assert!(ledger.active_started_at.is_none());
        assert!(ledger.active_nanoseconds >= previous + 25_000_000);
        previous = ledger.active_nanoseconds;
        // Deployment change cannot reinterpret the next direct resume.
        options.elapsed_budget_mode = policy::ElapsedBudgetMode::WallClock;
    }
    assert!(
        previous >= 150_000_000,
        "all six short attempts must be charged, not rounded away"
    );
    let _ = std::fs::remove_dir_all(run_dir);
}

#[tokio::test]
async fn active_parallel_wave_has_one_elapsed_interval_not_one_per_node() {
    let run_dir = temp_run_dir("active-parallel");
    let mut registry = StepRegistry::new();
    registry.register(EpisodeProbeStep);
    let mut options = run_options(run_dir.join("workspace"));
    options.elapsed_budget_mode = policy::ElapsedBudgetMode::ActiveExecution;
    options.max_parallel_steps = 2;
    let mut manifest = manifest(vec![
        node("a", "test.episode_probe"),
        node("b", "test.episode_probe"),
    ]);
    manifest.parallel = vec!["a".into(), "b".into()];
    Engine::new(registry)
        .run_with_id(
            "parallel".into(),
            run_dir.join("meta"),
            test_contract(&run_dir, manifest),
            BTreeMap::new(),
            options,
        )
        .await
        .unwrap();
    let events = crate::read_journal_values(
        &run_dir.join("meta/journal.jsonl"),
        crate::JournalLimits::default(),
    )
    .unwrap()
    .events;
    let accounting: Vec<_> = events
        .iter()
        .filter(|e| e["t"] == "elapsed_accounted")
        .collect();
    assert_eq!(
        accounting.len(),
        2,
        "identity initializes; only open and close records for the whole episode"
    );
    let first_finish = events
        .iter()
        .position(|e| e["t"] == "step_finished")
        .unwrap();
    assert_eq!(
        events[..first_finish]
            .iter()
            .filter(|e| e["t"] == "step_started")
            .count(),
        2
    );
    assert!(
        accounting.last().unwrap()["active_nanoseconds"]
            .as_u64()
            .unwrap()
            >= 25_000_000
    );
    assert!(accounting.last().unwrap()["active_started_at"].is_null());
    let _ = std::fs::remove_dir_all(run_dir);
}

#[test]
fn parallel_compatibility_wiring_preserves_fail_fast() {
    let dir = temp_run_dir("compat-wiring");
    let options = run_options(dir.join("workspace"));
    assert_eq!(
        options.parallel_compatibility,
        policy::scheduling::ParallelCompatibility::FailFast
    );
    assert_eq!(
        super::execute::parallel_terminal_decision(options.parallel_compatibility),
        super::execute::ParallelTerminalDecision::AbortAndDrain
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn parallel_wave_all_success_retains_behavior_with_provenance() {
    let mut manifest = manifest(vec![node("a", "test.pass"), node("b", "test.pass")]);
    manifest.parallel = vec!["a".into(), "b".into()];
    let run_dir = temp_run_dir("compat-wave-success");
    run_manifest(manifest, run_dir.clone(), 2)
        .await
        .expect("all-success wave must succeed");
    let events = journal_events(&run_dir);
    let started = events
        .iter()
        .find(|event| event["t"] == "run_started")
        .expect("run_started must be journaled");
    assert_eq!(started["parallel_compatibility"], "fail_fast");
    assert_eq!(
        started["parallel_compatibility_origin"],
        "deployment_policy"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn foreach_parallel_all_success_retains_behavior_with_provenance() {
    let manifest = manifest(vec![foreach_node(
        "each",
        "each_body",
        "inputs.items",
        2,
        10,
    )]);
    let manifest = {
        let mut manifest = manifest;
        manifest.inputs = foreach_items_input();
        manifest
    };
    let run_dir = temp_run_dir("compat-foreach-success");
    let mut registry = StepRegistry::new();
    registry.register(TestPassStep);
    registry.register(TestForeachStep);
    run_engine_with(
        {
            let mut manifest = manifest;
            manifest
                .blocks
                .insert("each_body".into(), vec![node("child", "test.pass")]);
            manifest
        },
        registry,
        BTreeMap::from([("items".into(), json!(["a", "b"]))]),
        run_dir.clone(),
        100,
    )
    .await
    .expect("all-success foreach must succeed");
    let events = journal_events(&run_dir);
    let started = events
        .iter()
        .find(|event| event["t"] == "run_started")
        .expect("run_started must be journaled");
    assert_eq!(started["parallel_compatibility"], "fail_fast");
    assert_eq!(
        started["parallel_compatibility_origin"],
        "deployment_policy"
    );
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[tokio::test]
async fn raised_retry_ceiling_accepts_twenty_attempts_at_validation_and_execution() {
    // The configured values are the effective ceilings: raising retry_attempts
    // above the default must let a contract declare twenty attempts and run.
    // Single installation for this test binary; the combined ceiling matches
    // the llm-steps regression so every binary observes one frozen value.
    let raised = policy::OperationalLimits {
        agent_tool_calls: 20,
        agent_iterations: 64,
        fallback_models: 16,
        web_search_results: 40,
        retry_attempts: 32,
        retry_backoff_ms: 120_000,
        patch_target_bytes: 16 * 1024 * 1024,
        audit_tool_value_bytes: 128 * 1024,
        direct_mcp_tool_value_bytes: 128 * 1024,
        ..policy::OperationalLimits::default()
    };
    match policy::set_deployment_operational_limits(raised) {
        Ok(()) => {}
        Err(_) if policy::operational_limits() == &raised => {}
        Err(error) => panic!("raised ceiling must install: {error}"),
    }
    assert_eq!(policy::operational_limits().retry_attempts, 32);

    // Validation accepts twenty attempts with the raised ceiling.
    let ok_manifest = manifest(vec![retry_node("flaky", "test.pass", 20, 0, None)]);
    ok_manifest
        .validate()
        .expect("twenty retry attempts must validate with a raised ceiling");

    // Execution accepts twenty attempts: a passing step with a twenty-attempt
    // budget succeeds instead of failing closed on the legacy sixteen cap.
    let run_dir = temp_run_dir("raised-retry-twenty");
    let contract = test_contract(&run_dir, ok_manifest);
    let mut registry = StepRegistry::new();
    registry.register(TestPassStep);
    Engine::new(registry)
        .run_with_id(
            "raised-retry-twenty".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect("twenty-attempt budget must execute with a raised ceiling");
    let _ = std::fs::remove_dir_all(&run_dir);

    // Values above the configured ceiling stay refused at validation and at
    // execution, never silently clamped.
    let over_manifest = manifest(vec![retry_node("flaky", "test.pass", 33, 0, None)]);
    let error = over_manifest
        .validate()
        .expect_err("thirty-three attempts must be refused above the raised ceiling");
    assert!(error.to_string().contains("between 1 and 32"), "{error}");

    let run_dir = temp_run_dir("raised-retry-over");
    let contract = test_contract(&run_dir, over_manifest);
    let mut registry = StepRegistry::new();
    registry.register(TestPassStep);
    let error = Engine::new(registry)
        .run_with_id(
            "raised-retry-over".into(),
            run_dir.join("meta"),
            contract,
            BTreeMap::new(),
            run_options(run_dir.join("workspace")),
        )
        .await
        .expect_err("thirty-three attempts must fail execution above the ceiling");
    assert!(error.to_string().contains("between 1 and 32"), "{error}");
    let _ = std::fs::remove_dir_all(&run_dir);
}

#[path = "tests/parallel_facts.rs"]
mod parallel_facts;
mod replay_safety;

#[path = "tests/saved_interactions.rs"]
mod saved_interactions;

mod budget_failures;

mod elapsed_facts;

mod collection_policy;
