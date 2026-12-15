use camino::{Utf8Path, Utf8PathBuf};
use contract::{
    AgentFailureAction, ContextRef, Contract, FieldType, LlmRequestPolicy, ModelRef, OnDeps,
    ResourceContextRef, RuntimeLimits, ToolDecl,
};
use engine::TemplateService;
use model::{StructuredOutputMode, ToolChoice};
use reqwest::header;
use serde::Deserialize;
use serde_json::{Value, json};
use server::ServerConfig;
use service::{DirectRun, direct_run_meta_dir, read_events_with_audit, read_journal_events};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::{Barrier, Mutex};

static ENV_LOCK: Mutex<()> = Mutex::const_new(());

async fn package_sha256(client: &reqwest::Client, base: &str, generator_id: &str) -> String {
    let detail: Value = client
        .get(format!("{base}/api/generators/{generator_id}"))
        .send()
        .await
        .expect("generator detail should respond")
        .error_for_status()
        .expect("generator detail should load")
        .json()
        .await
        .expect("generator detail should be JSON");
    detail["package_sha256"]
        .as_str()
        .expect("generator detail should expose package identity")
        .to_string()
}

/// Keep the API error body in CI failures instead of discarding it through
/// `error_for_status()`, while redacting the controlled workspace/temp roots.
/// Admission must still return exactly 201.
async fn created_snapshot(response: reqwest::Response) -> Value {
    let status = response.status();
    let body = response
        .text()
        .await
        .expect("start response should be text");
    assert_eq!(
        status,
        reqwest::StatusCode::CREATED,
        "unexpected start response: {}",
        redact_ci_paths(&body)
    );
    serde_json::from_str(&body).expect("start response should be JSON")
}

fn redact_ci_paths(message: &str) -> String {
    let roots = [
        workspace_root().as_str().to_owned(),
        std::env::temp_dir().to_string_lossy().into_owned(),
    ];
    redact_paths(message, &roots)
}

fn redact_paths(message: &str, roots: &[String]) -> String {
    let mut redacted = message.to_owned();
    for root in roots {
        if root.is_empty() {
            continue;
        }
        let portable = root.replace('\\', "/");
        // JSON string encoding doubles backslashes in Windows paths.
        let json_escaped = root.replace('\\', "\\\\");
        redacted = redacted
            .replace(root, "<path>")
            .replace(&portable, "<path>")
            .replace(&json_escaped, "<path>");
    }
    redacted
}

#[test]
fn ci_error_redaction_handles_json_escaped_windows_paths() {
    let root = r"D:\a\qcg\qcg";
    let body = serde_json::to_string(&json!({
        "detail": format!(r"package walk failed at {root}\fixtures")
    }))
    .expect("problem details should serialize");
    let escaped_root = root.replace('\\', "\\\\");
    let redacted = redact_paths(&body, &[root.to_owned()]);
    assert!(redacted.contains("<path>"), "{redacted}");
    assert!(
        !redacted.contains(&escaped_root),
        "escaped Windows root leaked: {redacted}"
    );
}

/// Restores `TEST_TOKEN` on drop so a panicking assertion cannot leak
/// the canary into the process environment for later tests. Callers hold
/// `ENV_LOCK` for the whole mutation window, and the guard is declared
/// after it so the variable is restored before the lock releases.
struct TestSecretEnv;

impl TestSecretEnv {
    fn set(value: &str) -> Self {
        // SAFETY: the caller holds ENV_LOCK for the whole mutation window.
        unsafe {
            std::env::set_var("TEST_TOKEN", value);
        }
        Self
    }
}

impl Drop for TestSecretEnv {
    fn drop(&mut self) {
        // SAFETY: the caller holds ENV_LOCK for the whole mutation window.
        unsafe {
            std::env::remove_var("TEST_TOKEN");
        }
    }
}

#[tokio::test]
async fn hello_template_writes_declared_artifact() {
    let run = run_fixture(
        "hello-template",
        inputs([("name", json!("test"))]),
        answers([]),
    )
    .await
    .expect("hello-template should run");
    assert_file_eq(&run, "README.md", "# Hello from qcg");
    assert_required_artifact(&run, "README.md");
}

#[tokio::test]
async fn file_input_is_journaled_and_materialized_in_the_workspace() {
    let file = json!({
        "name": "config.json",
        "text": "{\"enabled\":true}"
    });
    let run = run_fixture(
        "file-input",
        inputs([("config_file", file.clone())]),
        answers([]),
    )
    .await
    .expect("file-input should run");
    assert_file_eq(&run, "files/config_file/config.json", "{\"enabled\":true}");
    assert!(
        std::fs::read_to_string(run.join("summary.md"))
            .expect("summary should be readable")
            .contains("files/config_file/config.json")
    );
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("run_started")
            && event["inputs"]["config_file"] == file
    });
}

#[tokio::test]
async fn anchored_patch_applies_hash_bound_edits() {
    let run = run_fixture("anchored-patch", inputs([]), answers([]))
        .await
        .expect("anchored-patch should run");
    assert_file_eq(&run, "notes.txt", "alpha\nBETA\ngamma");
    assert_required_artifact(&run, "notes.txt");
}

#[tokio::test]
async fn repair_patch_mode_applies_model_edits_through_anchors() {
    let run = run_fixture("repair-patch-fake", inputs([]), answers([]))
        .await
        .expect("repair-patch-fake should run");
    assert_file_eq(&run, "notes.txt", "alpha\nBETA\ngamma");
    assert_required_artifact(&run, "notes.txt");
}

#[tokio::test]
async fn transform_formats_roundtrips_structured_files() {
    let run = run_fixture("transform-formats", inputs([]), answers([]))
        .await
        .expect("transform-formats should run");
    assert!(run.join("bundle.zip").is_file());
    assert_json_field(&run, "roundtrip.json", "name", "qcg");
    assert_required_artifact(&run, "roundtrip.json");
}

#[tokio::test]
async fn parallel_wave_records_parallel_event() {
    let run = run_fixture("parallel-wave", inputs([]), answers([]))
        .await
        .expect("parallel-wave should run");
    assert_file_eq(&run, "joined.txt", "joined");
    assert_journal_has(&run, |event| {
        event.get("parallel").and_then(Value::as_bool) == Some(true)
    });
}

#[tokio::test]
async fn logical_tool_host_records_backend_resolution() {
    let run = run_fixture("logical-tool-host", inputs([]), answers([]))
        .await
        .expect("logical-tool-host should run");
    assert_file_eq(&run, "qpx.yaml", "routes: []");
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("tool_backend_resolved")
            && event.get("backend").and_then(Value::as_str) == Some("host")
            && event["argv"][2].as_str().is_some_and(|input| {
                let path = Utf8Path::new(input);
                path.is_absolute()
                    && path.starts_with(direct_run_meta_dir(&run))
                    && path.file_name() == Some("qpx.yaml")
            })
    });
}

#[tokio::test]
async fn llm_fill_output_file_writes_retried_json() {
    let run = run_fixture("llm-fill-retry", inputs([]), answers([]))
        .await
        .expect("llm-fill-retry should run");
    assert_file_eq(&run, "result.json", "{\"title\":\"retry passed\"}");
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("llm_validation_failed")
    });
}

#[tokio::test]
async fn out_of_contract_reject_fails_run() {
    let error = run_fixture("out-of-contract-reject", inputs([]), answers([]))
        .await
        .expect_err("out-of-contract reject should fail");
    assert!(error.contains("rejected as out of contract"));
}

#[tokio::test]
async fn out_of_contract_agent_reject_fails_run() {
    let error = run_fixture("out-of-contract-agent-reject", inputs([]), answers([]))
        .await
        .expect_err("out-of-contract agent reject should fail");
    assert!(error.contains("rejected as out of contract"));
}

#[tokio::test]
async fn out_of_contract_clarify_requests_user_input() {
    let error = run_fixture("out-of-contract-clarify", inputs([]), answers([]))
        .await
        .expect_err("out-of-contract clarify should wait for user input");
    assert!(error.contains("waiting for user input"));
}

#[tokio::test]
async fn out_of_contract_clamp_records_journal_and_writes_clamped_output() {
    let run = run_fixture("out-of-contract-clamp", inputs([]), answers([]))
        .await
        .expect("out-of-contract clamp should run");
    assert_file_eq(&run, "result.txt", "safe content");
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("out_of_contract")
            && event.get("policy").and_then(Value::as_str) == Some("clamp")
    });
}

#[tokio::test]
async fn on_fail_ask_user_uses_supplied_answer() {
    let run = run_fixture(
        "on-fail-ask-user",
        inputs([]),
        answers([("check:on_fail", json!("accepted"))]),
    )
    .await
    .expect("on-fail-ask-user should run");
    assert_file_eq(&run, "decision.txt", "accepted");
}

#[tokio::test]
async fn catalog_selection_drives_form_options_and_efforts() {
    let run = run_fixture(
        "catalog-selection",
        inputs([]),
        answers([
            ("ask_provider", json!("fake")),
            ("ask_model", json!("fake")),
        ]),
    )
    .await
    .expect("catalog-selection should run");
    assert_file_eq(&run, "selection.txt", "fake|fake|7");
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("step_finished")
            && event.get("node").and_then(Value::as_str) == Some("list_efforts")
    });
}

#[tokio::test]
async fn repair_exhausted_routes_to_fallback() {
    let run = run_fixture("repair-exhausted-route", inputs([]), answers([]))
        .await
        .expect("repair-exhausted-route should run");
    assert_file_eq(&run, "fallback.txt", "repair exhausted");
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("repair_attempt_started")
    });
}

#[tokio::test]
async fn llm_choose_writes_its_selection_to_output_file() {
    let run = run_fixture("llm-fake", inputs([("name", json!("test"))]), answers([]))
        .await
        .expect("llm-fake should run");
    assert_file_eq(&run, "layout.txt", "single");
    assert_required_artifact(&run, "layout.txt");
}

#[tokio::test]
async fn llm_agent_fake_delegates_and_uses_declared_tool() {
    let run = run_fixture("llm-agent-fake", inputs([]), answers([]))
        .await
        .expect("llm-agent-fake should run");
    assert_file_eq(
        &run,
        "drafts/result.txt",
        "agent delegated and wrote this\n",
    );
    assert_file_eq(&run, "agent-result.json", "{\"text\":\"done\"}");
    assert_required_artifact(&run, "agent-result.json");
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("agent_delegated")
            && event.get("agent").and_then(Value::as_str) == Some("researcher")
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("agent_completed")
            && event.get("agent").and_then(Value::as_str) == Some("researcher")
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("llm_call")
            && event.get("agent").and_then(Value::as_str) == Some("researcher")
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("tool_call")
            && event.get("tool").and_then(Value::as_str) == Some("write_draft")
            && event.get("status").and_then(Value::as_str) == Some("succeeded")
            && event.get("phase").and_then(Value::as_str) == Some("completed")
    });
}

#[tokio::test]
async fn llm_agent_retries_child_after_specialist_budget_exhaustion() {
    let run = run_fixture("llm-agent-budget-recovery", inputs([]), answers([]))
        .await
        .expect("parent agent should recover from a specialist-local token budget exhaustion");
    assert_file_eq(
        &run,
        "result.txt",
        "retried_child_and_respected_retry_bound",
    );
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("agent_failed")
            && event.get("agent").and_then(Value::as_str) == Some("researcher")
            && event.get("code").and_then(Value::as_str) == Some("validation_failed")
            && event.get("action").and_then(Value::as_str) == Some("return_error")
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("tool_call")
            && event.get("tool").and_then(Value::as_str) == Some("researcher")
            && event.get("status").and_then(Value::as_str) == Some("failed")
            && event.pointer("/result/error/code").and_then(Value::as_str)
                == Some("validation_failed")
            && event
                .pointer("/result/error/retryable")
                .and_then(Value::as_bool)
                == Some(true)
            && event
                .pointer("/result/error/call_number")
                .and_then(Value::as_u64)
                == Some(1)
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("agent_failed")
            && event.get("agent").and_then(Value::as_str) == Some("researcher")
            && event.get("code").and_then(Value::as_str) == Some("token_budget_exceeded")
            && event.get("action").and_then(Value::as_str) == Some("return_error")
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("tool_call")
            && event.get("tool").and_then(Value::as_str) == Some("researcher")
            && event.get("status").and_then(Value::as_str) == Some("failed")
            && event.pointer("/result/error/code").and_then(Value::as_str)
                == Some("token_budget_exceeded")
            && event
                .pointer("/result/error/retryable")
                .and_then(Value::as_bool)
                == Some(true)
            && event
                .pointer("/result/error/call_number")
                .and_then(Value::as_u64)
                == Some(2)
            && event
                .pointer("/result/error/limits/max_calls")
                .and_then(Value::as_u64)
                == Some(3)
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("agent_completed")
            && event.get("agent").and_then(Value::as_str) == Some("researcher")
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("agent_failed")
            && event.get("agent").and_then(Value::as_str) == Some("researcher")
            && event.get("code").and_then(Value::as_str) == Some("tool_call_budget_exceeded")
            && event.get("action").and_then(Value::as_str) == Some("return_error")
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("tool_call")
            && event.get("tool").and_then(Value::as_str) == Some("researcher")
            && event.get("status").and_then(Value::as_str) == Some("failed")
            && event.pointer("/result/error/code").and_then(Value::as_str)
                == Some("tool_call_budget_exceeded")
            && event
                .pointer("/result/error/call_number")
                .and_then(Value::as_u64)
                == Some(4)
            && event
                .pointer("/result/error/retryable")
                .and_then(Value::as_bool)
                == Some(false)
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("tool_call")
            && event.get("tool").and_then(Value::as_str) == Some("researcher")
            && event.get("status").and_then(Value::as_str) == Some("succeeded")
    });
}

#[tokio::test]
async fn llm_context_includes_visible_declared_resource() {
    let run = run_fixture(
        "llm-context",
        inputs([("name", json!("test"))]),
        answers([]),
    )
    .await
    .expect("llm-context should run");
    let output =
        std::fs::read_to_string(run.join("context.txt")).expect("context output should exist");
    assert!(output.contains("<DECLARED_CONTEXT>"));
    assert!(output.contains("resources.note"));
}

#[cfg(unix)]
#[tokio::test]
async fn exec_resource_runs_a_real_allowlisted_command_and_enters_llm_context() {
    let fixture_root = run_dir("exec-resource-fixture")
        .parent()
        .expect("fixture output should have a parent")
        .join("generator");
    let _ = std::fs::remove_dir_all(&fixture_root);
    std::fs::create_dir_all(fixture_root.join("prompts"))
        .expect("fixture directories should be creatable");
    std::fs::write(
        fixture_root.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "exec-resource-fixture"
name = "Exec resource fixture"
version = "0.1.0"

[llm]
max_tokens = 512
temperature = 0.0

[llm.model]
provider = "fake"
model = "fake"

[resources.generated]
type = "exec"
trust = "untrusted"
llm_visible = true

[resources.generated.params]
command = ["printf", "resource-from-process"]
max_bytes = 1024

[permissions]
fs_read = []
network = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]
commands = [{ bin = "printf", args = ["resource-from-process"], purpose = "load a deterministic external resource", isolation = "trusted_host" }]


[permissions.containers]
enabled = false
[[flow]]
id = "draft"
type = "llm.generate"
context = [{ resource = "generated" }]

[flow.params]
prompt = "prompts/draft.j2"
output_file = "context.txt""#,
    )
    .expect("fixture manifest should be writable");
    std::fs::write(fixture_root.join("prompts/draft.j2"), "Use the context.")
        .expect("fixture prompt should be writable");

    let run = run_generator(
        fixture_root.clone(),
        "exec-resource",
        inputs([]),
        answers([]),
    )
    .await
    .expect("exec resource generator should run");
    let output =
        std::fs::read_to_string(run.join("context.txt")).expect("output should be readable");
    assert!(output.contains("resource-from-process"), "{output}");
    std::fs::remove_dir_all(fixture_root).expect("fixture directory should be removable");
}

#[cfg(unix)]
#[tokio::test]
async fn command_output_defaults_cover_check_and_exec_resource() {
    let fixture = run_dir("output-default-fixture")
        .parent()
        .unwrap()
        .join("generator");
    std::fs::create_dir_all(&fixture).unwrap();
    let script = "head -c 16777217 /dev/zero >&2; printf ok";
    let base = format!(
        r#"
[generator]
id = "output-default-fixture"
version = "0.1.0"
[permissions]
fs_read = []
network = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]
commands = [{{ bin = "sh", args = ["-c", "{script}"], purpose = "test capture", isolation = "trusted_host" }}]
[permissions.containers]
enabled = false
"#
    );
    let exec = format!(
        r#"
[resources.generated]
type = "exec"
[resources.generated.params]
command = ["sh", "-c", "{script}"]
{{max_bytes}}
[[flow]]
id = "write"
type = "write"
[flow.params]
output_file = "result.txt"
content = "ok"
"#
    );
    let manifest = fixture.join(contract::MANIFEST_FILE);
    std::fs::write(
        &manifest,
        format!("{base}{}", exec.replace("{max_bytes}", "")),
    )
    .unwrap();
    let error = run_generator(
        fixture.clone(),
        "exec-default-refusal",
        inputs([]),
        answers([]),
    )
    .await
    .unwrap_err();
    assert!(error.contains("output exceeded limit"), "{error}");
    std::fs::write(
        &manifest,
        format!(
            "{base}{}",
            exec.replace("{max_bytes}", "max_bytes = 16777219")
        ),
    )
    .unwrap();
    let run = run_generator(
        fixture.clone(),
        "exec-explicit-override",
        inputs([]),
        answers([]),
    )
    .await
    .unwrap();
    assert_file_eq(&run, "result.txt", "ok");
    let check = format!(
        r#"
[[flow]]
id = "check"
type = "check.command"
[flow.params]
command = ["sh", "-c", "{script}"]
"#
    );
    std::fs::write(&manifest, format!("{base}{check}")).unwrap();
    let error = run_generator(
        fixture.clone(),
        "check-default-refusal",
        inputs([]),
        answers([]),
    )
    .await
    .unwrap_err();
    assert!(error.contains("output exceeded limit"), "{error}");
    std::fs::write(
        &manifest,
        format!(
            "{}{}",
            base.replace("side_effects = \"none\"", "side_effects = \"allowed\""),
            check.replace("check.command", "command")
        ),
    )
    .unwrap();
    let error = run_generator(
        fixture.clone(),
        "command-default-refusal",
        inputs([]),
        answers([]),
    )
    .await
    .unwrap_err();
    assert!(error.contains("output exceeded limit"), "{error}");
    let short_base = base.replace(script, "printf abc");
    let short_check = check.replace(script, "printf abc");
    std::fs::write(
        &manifest,
        format!("{short_base}\n[runtime]\ncommand_output_limit_bytes = 2\n{short_check}"),
    )
    .unwrap();
    let error = run_generator(
        fixture.clone(),
        "check-explicit-refusal",
        inputs([]),
        answers([]),
    )
    .await
    .unwrap_err();
    assert!(error.contains("output exceeded limit"), "{error}");
    std::fs::write(
        &manifest,
        format!("{short_base}\n[runtime]\ncommand_output_limit_bytes = 3\n{short_check}"),
    )
    .unwrap();
    run_generator(
        fixture.clone(),
        "check-explicit-success",
        inputs([]),
        answers([]),
    )
    .await
    .unwrap();
    std::fs::remove_dir_all(fixture).unwrap();
}

#[tokio::test]
async fn llm_context_byte_limit_rejects_oversized_prompt() {
    let source = workspace_root().join("fixtures/generators/llm-context");
    let fixture = run_dir("llm-context-limit-fixture");
    let _ = std::fs::remove_dir_all(&fixture);
    copy_dir(&source, &fixture);
    let manifest_path = fixture.join(contract::MANIFEST_FILE);
    let manifest = std::fs::read_to_string(&manifest_path).expect("manifest should be readable");
    std::fs::write(
        &manifest_path,
        manifest.replace(
            "max_tokens = 512",
            "max_tokens = 512\nmax_context_bytes = 128",
        ),
    )
    .expect("manifest should be writable");

    let error = run_generator(
        fixture,
        "llm-context-limit",
        inputs([("name", json!("test"))]),
        answers([]),
    )
    .await
    .expect_err("oversized context should fail");
    assert!(error.contains("LLM context byte limit exceeded"));
}

#[tokio::test]
async fn run_ref_resource_pins_another_runs_declared_artifact() {
    // The generic run-reference mechanism: a consumer resolves a selector
    // to a producer run through the shared run store, copies the declared
    // artifact into the consumer workspace, and pins the revision durably.
    let root = run_dir("run-ref-store");
    let _ = std::fs::remove_dir_all(&root);
    let generators = root.join("generators");
    let runs = root.join("runs");
    std::fs::create_dir_all(generators.join("run-ref-producer")).expect("producer dir");
    std::fs::create_dir_all(generators.join("run-ref-consumer")).expect("consumer dir");
    std::fs::create_dir_all(generators.join("run-ref-missing")).expect("missing dir");
    let manifest = |id: &str, body: &str| {
        format!(
            r#"
[generator]
id = "{id}"
name = "{id}"
version = "0.1.0"

[permissions]
fs_read = ["workspace"]
fs_write = ["workspace"]
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"

[permissions.containers]
enabled = false
{body}
"#
        )
    };
    std::fs::write(
        generators.join("run-ref-producer/qcg.toml"),
        manifest(
            "run-ref-producer",
            r#"
[[flow]]
id = "emit"
type = "write"
artifact = { label = "Report", required = true, preview = "text" }

[flow.params]
content = "from-producer"
output_file = "report.txt"
"#,
        ),
    )
    .expect("producer manifest");
    std::fs::write(
        generators.join("run-ref-consumer/qcg.toml"),
        manifest(
            "run-ref-consumer",
            r#"
[resources.prev]
type = "run_ref"
llm_visible = false

[resources.prev.params]
selector = { latest_success = "run-ref-producer" }
artifact = "report.txt"
max_bytes = 4096
"#,
        ),
    )
    .expect("consumer manifest");
    let service = crate::test_service(generators.clone(), runs.clone(), None)
        .expect("service should initialize");
    let start = |generator_id: &str| {
        let service = service.clone();
        let generator_id = generator_id.to_string();
        async move {
            service
                .start_run(api::StartRun {
                    generator_id,
                    ..Default::default()
                })
                .await
                .expect("run should start")
        }
    };
    let wait_terminal = |id: String| {
        let service = service.clone();
        async move {
            for _ in 0..200 {
                let snapshot = service.snapshot(id.clone()).await.expect("snapshot");
                if matches!(
                    snapshot.state,
                    api::RunStatus::Succeeded
                        | api::RunStatus::Failed
                        | api::RunStatus::Canceled
                        | api::RunStatus::Interrupted
                ) {
                    return snapshot;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            panic!("run did not settle");
        }
    };
    let producer = start("run-ref-producer").await;
    let producer_snapshot = wait_terminal(producer.clone()).await;
    assert_eq!(producer_snapshot.state, api::RunStatus::Succeeded);
    let consumer = start("run-ref-consumer").await;
    let consumer_snapshot = wait_terminal(consumer.clone()).await;
    assert_eq!(
        consumer_snapshot.state,
        api::RunStatus::Succeeded,
        "consumer should resolve the run reference"
    );
    assert_eq!(
        std::fs::read_to_string(
            runs.join(&consumer)
                .join("workspace/run-refs/prev/report.txt")
        )
        .expect("the pinned copy should exist in the consumer workspace"),
        "from-producer"
    );
    let consumer_events =
        read_events_with_audit(&runs.join(&consumer)).expect("consumer journal should read");
    assert!(
        consumer_events.iter().any(|event| {
            event.get("t").and_then(Value::as_str) == Some("resource")
                && event
                    .get("source")
                    .and_then(|source| source.get("kind"))
                    .and_then(Value::as_str)
                    == Some("run_ref")
        }),
        "the resource event must record the run reference source: {consumer_events:#?}"
    );
    assert!(
        runs.join(&consumer).join("meta/run-refs.json").is_file(),
        "the resolution must be persisted for resume"
    );

    // An unresolvable selector fails the run explicitly instead of silently
    // running without the declared resource.
    std::fs::write(
        generators.join("run-ref-missing/qcg.toml"),
        manifest(
            "run-ref-missing",
            r#"
[resources.prev]
type = "run_ref"

[resources.prev.params]
selector = { latest_success = "no-such-generator" }
artifact = "report.txt"
max_bytes = 4096
"#,
        ),
    )
    .expect("missing manifest");
    let missing = start("run-ref-missing").await;
    let missing_snapshot = wait_terminal(missing.clone()).await;
    assert_eq!(missing_snapshot.state, api::RunStatus::Failed);
    let missing_events =
        read_events_with_audit(&runs.join(&missing)).expect("missing journal should read");
    let refusal = missing_events
        .iter()
        .find(|event| event.get("t").and_then(Value::as_str) == Some("run_error"))
        .expect("unresolvable selector must journal run_error");
    // The public error stays generic; the missing selector is identified only
    // through the bounded structured context, never dynamic error text.
    assert_eq!(
        refusal.get("error").and_then(Value::as_str),
        Some("run reference resolution failed; refusing execution"),
        "run_error.error must stay generic: {refusal:#?}"
    );
    assert!(
        !refusal
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .contains("no-such-generator"),
        "generic error must not name the selector: {refusal:#?}"
    );
    assert_eq!(
        refusal
            .get("run_reference")
            .and_then(|reference| reference.get("resource"))
            .and_then(Value::as_str),
        Some("prev"),
        "structured context must carry the resource token: {refusal:#?}"
    );
    assert_eq!(
        refusal
            .get("run_reference")
            .and_then(|reference| reference.get("selector_kind"))
            .and_then(Value::as_str),
        Some("latest_success"),
        "structured context must carry the selector kind: {refusal:#?}"
    );
    assert_eq!(
        refusal
            .get("run_reference")
            .and_then(|reference| reference.get("selector_value"))
            .and_then(Value::as_str),
        Some("no-such-generator"),
        "structured context must name the missing source: {refusal:#?}"
    );
    std::fs::remove_dir_all(&root).ok();
}

#[tokio::test]
async fn bundled_tool_command_runs_the_structured_protocol() {
    // A generator-packaged executable runs as a command step without a
    // `permissions.commands` entry: the declared package sha256 authorizes
    // the bytes, and the process speaks the structured stdin/stdout protocol.
    let fixture = run_dir("bundled-tool-command");
    let _ = std::fs::remove_dir_all(&fixture);
    let bin_dir = fixture.join(format!(
        "resources/bin/{}/{}",
        std::env::consts::OS,
        std::env::consts::ARCH
    ));
    std::fs::create_dir_all(&bin_dir).expect("bin directory should be creatable");
    // Windows cannot execute shell scripts directly: ship a batch file
    // there while Unix keeps the sh script. Both speak the same
    // stdin/stdout JSON protocol.
    let (script_name, script_body) = if cfg!(windows) {
        (
            "gen.cmd",
            "@echo off\r\nset /p input=\r\necho {\"status\":\"success\",\"output\":{\"summary\":\"from-bundled-tool\"},\"files\":[],\"findings\":[]}\r\n",
        )
    } else {
        (
            "gen.sh",
            "#!/bin/sh\ncat >/dev/null\nprintf '%s\\n' '{\"status\":\"success\",\"output\":{\"summary\":\"from-bundled-tool\"},\"files\":[],\"findings\":[]}'\n",
        )
    };
    let script = bin_dir.join(script_name);
    std::fs::write(&script, script_body).expect("tool script should be writable");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
            .expect("tool script should be executable");
    }
    let (sha256, _) = files::hash_file_sha256(&script, None).expect("tool script should hash");
    std::fs::write(
        fixture.join(contract::MANIFEST_FILE),
        format!(
            r#"
[generator]
id = "bundled-tool-command"
name = "Bundled Tool Command"
version = "0.1.0"

[permissions]
fs_read = ["workspace"]
fs_write = ["workspace"]
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"

[permissions.containers]
enabled = false

[[inputs.stages]]
id = "basic"

[[inputs.stages.fields]]
id = "request"
required = true
type = "string"

[[flow]]
id = "generate"
type = "command"

[flow.params]
tool = "echoer"
input = {{ request = "{{{{ inputs.request }}}}" }}
result = "structured"
output_schema = {{ type = "object", required = ["summary"], properties = {{ summary = {{ type = "string" }} }} }}

[tools.echoer]
kind = "command"
command = ["{script_name}"]
workspace = "none"

[tools.echoer.backends.bundled]
bin = "resources/bin/{{{{ os }}}}/{{{{ arch }}}}/{script_name}"
sha256 = "{sha256}"
"#
        ),
    )
    .expect("fixture manifest should be writable");

    let run = run_generator(
        fixture.clone(),
        "bundled-tool-command-run",
        inputs([("request", json!("hello"))]),
        answers([]),
    )
    .await
    .expect("bundled tool command should run");
    let events = read_events_with_audit(
        direct_run_meta_dir(&run)
            .parent()
            .expect("direct metadata directory has a run parent"),
    )
    .expect("journal should be readable");
    assert!(
        events.iter().any(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.to_string().contains("from-bundled-tool")
        }),
        "the structured output must reach the journal: {events:#?}"
    );
    assert!(
        events.iter().any(|event| {
            event.get("t").and_then(Value::as_str) == Some("tool_backend_resolved")
        }),
        "bundled resolution must be journaled"
    );
    std::fs::remove_dir_all(&fixture).expect("fixture directory should be removable");
}

#[tokio::test]
async fn generator_outputs_valid_generator() {
    let run = run_generator(
        workspace_root().join("generators/generator"),
        "generator",
        inputs([]),
        answers([
            ("ask_purpose", json!({"description": "Generated by integration test"})),
            ("ask_design_mode", json!("manual")),
            ("ask_manual_form", json!({
                "package": package(
                    json!({
                        "inputs": {"stages": [{"id": "main", "fields": [{"id": "request", "type": "natural_language", "required": true}]}]},
                        "flow": [{
                            "id": "emit_artifact",
                            "type": "render",
                            "artifact": {"label": "Generated artifact", "preview": "text", "required": true},
                            "params": {"template": "templates/artifact.txt.j2", "output_file": "README.md"}
                        }]
                    }),
                    json!({"templates/artifact.txt.j2": {"encoding": "utf8", "content": "{{ inputs.request }}"}})
                )
            })),
            ("ask_authority", write_authority(&[])),
        ]),
    )
    .await
    .expect("generator should run");
    Contract::load(run.join("generator")).expect("generated generator should validate");
    assert!(run.join("generator/templates/artifact.txt.j2").is_file());
    assert!(!run.join("generator/README.md").exists());
    assert!(!run.join("generator/SKILL.md").exists());
    assert_journal_has_none(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("llm_call")
    });

    let generated_run = run_generator(
        run.join("generator"),
        "generated-render-generator",
        inputs([("request", json!("# Integration"))]),
        answers([]),
    )
    .await
    .expect("generated render generator should run");
    assert_file_eq(&generated_run, "README.md", "# Integration");
}

#[tokio::test]
async fn generator_accepts_core_default_metadata_and_empty_flow() {
    let run = run_generator(
        workspace_root().join("generators/generator"),
        "generator-core-default-manifest",
        inputs([]),
        answers([
            (
                "ask_purpose",
                json!({"description": "Generate a minimal valid package"}),
            ),
            ("ask_design_mode", json!("manual")),
            (
                "ask_manual_form",
                json!({
                    "package": package(
                        json!({
                            "generator": {
                                "id": "minimal-package",
                                "version": "0.1.0",
                            }
                        }),
                        json!({})
                    )
                }),
            ),
            ("ask_authority", authority(&[])),
        ]),
    )
    .await
    .expect("a core-default manifest should generate without a flow");

    let contract =
        Contract::load(run.join("generator")).expect("minimal generated package should validate");
    assert_eq!(contract.manifest.generator.id, "minimal-package");
    assert_eq!(contract.manifest.generator.name, "");
    assert_eq!(contract.manifest.generator.description, "");
    assert!(contract.manifest.generator.authors.is_empty());
    assert!(contract.manifest.flow.is_empty());
}

#[tokio::test]
async fn generator_maps_public_mcp_permission_to_exact_hosts() {
    let run = run_generator(
        workspace_root().join("generators/generator"),
        "generator-public-mcp-permissions",
        inputs([]),
        answers([
            (
                "ask_purpose",
                json!({"description": "Generate a public research artifact"}),
            ),
            ("ask_design_mode", json!("manual")),
            (
                "ask_manual_form",
                json!({
                    "package": package(
                        json!({
                            "inputs": {"stages": [{"id": "main", "fields": [{"id": "request", "type": "string", "required": true}]}]},
                            "flow": [{"id": "emit", "type": "write", "params": {"content": "{{ inputs.request }}", "output_file": "report.md"}}]
                        }),
                        json!({})
                    )
                }),
            ),
            (
                "ask_authority",
                write_authority(&["mcp.exa.ai", "mcp.parallel.ai"]),
            ),
        ]),
    )
    .await
    .expect("public MCP permission mapping should generate a valid contract");
    let contract = Contract::load(run.join("generator")).expect("generated contract should load");
    assert_eq!(
        contract.manifest.permissions.network,
        ["mcp.exa.ai", "mcp.parallel.ai"]
    );
    let manifest = std::fs::read_to_string(run.join("generator/qcg.toml"))
        .expect("generated manifest should be readable");
    assert!(!manifest.contains("https://"));
}

#[tokio::test]
async fn generator_materializes_binary_sources_and_preserves_extensible_contract() {
    let mut operator_authority = authority(&[]);
    operator_authority["permissions"]["commands"] = json!([
        {
            "bin": "printf",
            "args": ["{\"output\":\"ok\"}"],
            "purpose": "validate structured command result handling",
            "isolation": "trusted_host"
        }
    ]);
    #[cfg(unix)]
    let package_sources = json!({
        "bin/tool": {"encoding": "base64", "content": "AAEC/w==", "unix_mode": "0755"},
        "scripts/run.sh": {"encoding": "utf8", "content": "#!/bin/sh\nexit 0\n", "unix_mode": "0755"}
    });
    #[cfg(not(unix))]
    let package_sources = json!({
        "bin/tool": {"encoding": "base64", "content": "AAEC/w=="},
        "scripts/run.sh": {"encoding": "utf8", "content": "#!/bin/sh\nexit 0\n"}
    });
    let run = run_generator(
        workspace_root().join("generators/generator"),
        "generator-binary-custom-contract",
        inputs([]),
        answers([
            (
                "ask_purpose",
                json!({"description": "Generate a binary-aware custom input harness"}),
            ),
            ("ask_design_mode", json!("manual")),
            (
                "ask_manual_form",
                json!({
                    "package": package(
                        json!({
                            "inputs": {"stages": [{"id": "main", "fields": [{
                                "id": "point",
                                "type": "acme.geo.point",
                                "required": true,
                                "schema": {"type": "object", "additionalProperties": false, "required": ["lat", "lon"], "properties": {"lat": {"type": "number"}, "lon": {"type": "number"}}},
                                "ui": {"widget": "map", "coordinate_order": "lat_lon"}
                            }]}]},
                            "flow": [{
                                "id": "lookup",
                                "type": "mcp.call",
                                "when": "false",
                                "params": {
                                    "server": "parallel-public",
                                    "tool": "web_search",
                                    "arguments": {"search_queries": ["{{ inputs.point }}"]},
                                    "output_schema": {"type": "object"}
                                }
                            },
                            {
                                "id": "validate_json_extension",
                                "type": "command",
                                "when": "false",
                                "params": {
                                    "command": ["printf", "{\"output\":\"ok\"}"],
                                    "result": "structured",
                                    "output_schema": {"type": "object", "required": ["output"]}
                                }
                            }]
                        }),
                        package_sources
                    )
                }),
            ),
            ("ask_authority", operator_authority),
        ]),
    )
    .await
    .expect("binary and custom contract package should run");

    let generated = run.join("generator");
    let contract = Contract::load(&generated).expect("generated contract should validate");
    let custom_field = &contract.manifest.inputs.stages[0].fields[0];
    assert_eq!(
        custom_field.kind,
        FieldType::Custom("acme.geo.point".into())
    );
    assert_eq!(custom_field.ui["widget"], "map");
    assert_eq!(
        custom_field.schema.as_ref().expect("custom schema"),
        &json!({"type": "object", "additionalProperties": false, "required": ["lat", "lon"], "properties": {"lat": {"type": "number"}, "lon": {"type": "number"}}})
    );
    assert_eq!(
        std::fs::read(generated.join("bin/tool")).expect("binary source"),
        [0, 1, 2, 255]
    );
    assert_eq!(
        std::fs::read_to_string(generated.join("scripts/run.sh")).expect("script source"),
        "#!/bin/sh\nexit 0\n"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(
            std::fs::metadata(generated.join("bin/tool"))
                .expect("binary metadata")
                .permissions()
                .mode()
                & 0o777,
            0o755
        );
        assert_eq!(
            std::fs::metadata(generated.join("scripts/run.sh"))
                .expect("script metadata")
                .permissions()
                .mode()
                & 0o777,
            0o755
        );
    }
    assert!(!generated.join(".source-staging").exists());
    assert_eq!(contract.graph.nodes["lookup"].kind.as_str(), "mcp.call");
}

#[cfg(unix)]
#[tokio::test]
async fn structured_command_executes_real_process_and_validates_output() {
    let fixture_root = run_dir("structured-command-fixture")
        .parent()
        .expect("fixture output should have a parent")
        .join("generator");
    let _ = std::fs::remove_dir_all(&fixture_root);
    std::fs::create_dir_all(&fixture_root).expect("fixture directory should be created");
    std::fs::write(
        fixture_root.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "structured-command-fixture"
version = "0.1.0"

[permissions]
fs_read = []
network = []
side_effects_scope = "invocation"
fs_write = ["workspace"]
side_effects = "allowed"
commands = [{ bin = "printf", args = ['{"status":"success","output":{"message":"validated"},"files":[]}'], purpose = "exercise the structured command interface", isolation = "trusted_host" }]


[permissions.containers]
enabled = false
[[flow]]
id = "structured"
output = "structured_out"
type = "command"

[flow.params]
command = ["printf", '{"status":"success","output":{"message":"validated"},"files":[]}']
result = "structured"
output_schema = { type = "object", additionalProperties = false, required = ["message"], properties = { message = { const = "validated" } } }

[[flow]]
id = "write"
needs = ["structured"]
type = "write"
artifact = { label = "Structured result", required = true, preview = "text" }

[flow.params]
output_file = "result.txt"
content = "{{ steps.structured_out.output.output.message }}""#,
    )
    .expect("fixture manifest should be written");

    let run = run_generator(
        fixture_root.clone(),
        "structured-command-real-process",
        inputs([]),
        answers([]),
    )
    .await
    .expect("structured command fixture should run");
    assert_file_eq(&run, "result.txt", "validated");
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("step_finished")
            && event.get("node").and_then(Value::as_str) == Some("structured")
            && event.pointer("/output/status").and_then(Value::as_str) == Some("success")
    });
    std::fs::remove_dir_all(fixture_root).expect("fixture directory should be removed");
}

#[test]
fn generator_declares_design_join_and_permission_dependencies() {
    let contract = Contract::load(workspace_root().join("generators/generator"))
        .expect("bundled generator should validate");

    let authority = &contract.graph.nodes["ask_authority"];
    assert_eq!(
        authority.needs,
        vec!["design_proposal".to_string(), "ask_manual_form".to_string(),]
    );
    assert!(matches!(authority.on_deps, OnDeps::NoneFailed));

    assert_eq!(
        contract.graph.nodes["ask_research"].needs,
        vec!["ask_llm_model"]
    );
    for node in ["research_both", "research_exa", "research_parallel"] {
        assert_eq!(contract.graph.nodes[node].needs, vec!["ask_research"]);
    }
    assert_eq!(
        contract.graph.nodes["design_proposal"].needs,
        vec![
            "ask_design_mode",
            "research_both",
            "research_exa",
            "research_parallel",
        ]
    );
    assert!(matches!(
        contract.graph.nodes["design_proposal"].on_deps,
        OnDeps::NoneFailed
    ));

    let render_package = &contract.graph.nodes["bp_render_package"];
    assert_eq!(
        render_package.needs,
        vec![
            "design_proposal".to_string(),
            "ask_manual_form".to_string(),
            "ask_authority".to_string(),
        ]
    );
    assert!(matches!(render_package.on_deps, OnDeps::NoneFailed));
    assert_eq!(
        contract.graph.nodes["bp_render_overlay"].needs,
        vec!["bp_render_base".to_string(), "ask_authority".to_string()]
    );
    for node in ["bp_write_sources_manual", "bp_write_sources_llm"] {
        assert_eq!(contract.graph.nodes[node].kind.as_str(), "foreach");
    }
}

#[test]
fn generator_research_nodes_deserialize_typed_bounded_mcp_contracts() {
    let contract = Contract::load(workspace_root().join("generators/generator"))
        .expect("bundled generator should validate");

    let expected_context = vec![ContextRef::Resource(ResourceContextRef {
        resource: "authoring_reference".into(),
        select: None,
        tag: None,
        path: None,
    })];
    let expected_design_context = vec![
        ContextRef::Resource(ResourceContextRef {
            resource: "authoring_reference".into(),
            select: None,
            tag: None,
            path: None,
        }),
        ContextRef::Resource(ResourceContextRef {
            resource: "skills".into(),
            select: Some("instructions".into()),
            tag: None,
            path: Some("skill-creator".into()),
        }),
    ];
    let expected_model = ModelRef {
        provider: "{{ steps.ask_llm_model.output.provider }}".into(),
        model: "{{ steps.ask_llm_model.output.model }}".into(),
        input_cost_per_million_usd: None,
        cache_read_input_cost_per_million_usd: None,
        cache_creation_input_cost_per_million_usd: None,
        output_cost_per_million_usd: None,
        web_search_call_cost_usd: None,
        cost_tiers: Vec::new(),
    };

    let both = typed_agent_params(&contract, "research_both");
    assert_eq!(both.prompt, "prompts/research.j2");
    assert_eq!(both.schema.as_deref(), Some("schemas/research.schema.json"));
    assert_model_ref(both.model.as_ref(), &expected_model);
    assert_eq!(both.context, expected_context);
    assert_eq!(both.max_iterations, Some(6));
    assert_eq!(both.max_tokens_total, Some(24_000));
    assert_eq!(both.max_tool_calls_total, Some(10));
    assert_eq!(both.request.max_tokens, Some(8_192));
    assert_eq!(both.request.tool_choice, Some(ToolChoice::auto()));
    assert_eq!(both.request.parallel_tool_calls, Some(true));
    assert_eq!(both.request.stream, Some(true));
    assert_research_guardrails(&both.guardrails, true);
    assert_eq!(both.tools.len(), 6);
    assert_mcp_tool(
        &both.tools[0],
        "exa_search",
        "exa-public",
        "web_search_exa",
        2,
    );
    assert_mcp_tool(
        &both.tools[1],
        "exa_fetch",
        "exa-public",
        "web_fetch_exa",
        1,
    );
    assert_mcp_tool(
        &both.tools[2],
        "parallel_search",
        "parallel-public",
        "web_search",
        2,
    );
    assert_mcp_tool(
        &both.tools[3],
        "parallel_fetch",
        "parallel-public",
        "web_fetch",
        1,
    );
    assert_specialist_tool(
        &both.tools[4],
        "exa_researcher",
        &["exa_search", "exa_fetch"],
        false,
    );
    assert_specialist_tool(
        &both.tools[5],
        "parallel_researcher",
        &["parallel_search", "parallel_fetch"],
        true,
    );

    let exa = typed_agent_params(&contract, "research_exa");
    assert_eq!(exa.prompt, "prompts/research.j2");
    assert_eq!(exa.schema.as_deref(), Some("schemas/research.schema.json"));
    assert_model_ref(exa.model.as_ref(), &expected_model);
    assert_eq!(exa.context, expected_context);
    assert_eq!(exa.max_iterations, Some(5));
    assert_eq!(exa.max_tokens_total, Some(16_000));
    assert_eq!(exa.max_tool_calls_total, Some(3));
    assert_eq!(exa.request.max_tokens, Some(8_192));
    assert_eq!(exa.request.tool_choice, Some(ToolChoice::auto()));
    assert_eq!(exa.request.parallel_tool_calls, Some(true));
    assert_eq!(exa.request.stream, Some(true));
    assert_research_guardrails(&exa.guardrails, false);
    assert_eq!(exa.tools.len(), 3);
    assert_mcp_tool(
        &exa.tools[0],
        "exa_search",
        "exa-public",
        "web_search_exa",
        2,
    );
    assert_mcp_tool(&exa.tools[1], "exa_fetch", "exa-public", "web_fetch_exa", 1);
    assert_specialist_tool(
        &exa.tools[2],
        "exa_researcher",
        &["exa_search", "exa_fetch"],
        false,
    );

    let parallel = typed_agent_params(&contract, "research_parallel");
    assert_eq!(parallel.prompt, "prompts/research.j2");
    assert_eq!(
        parallel.schema.as_deref(),
        Some("schemas/research.schema.json")
    );
    assert_model_ref(parallel.model.as_ref(), &expected_model);
    assert_eq!(parallel.context, expected_context);
    assert_eq!(parallel.max_iterations, Some(5));
    assert_eq!(parallel.max_tokens_total, Some(16_000));
    assert_eq!(parallel.max_tool_calls_total, Some(3));
    assert_eq!(parallel.request.max_tokens, Some(8_192));
    assert_eq!(parallel.request.tool_choice, Some(ToolChoice::auto()));
    assert_eq!(parallel.request.parallel_tool_calls, Some(true));
    assert_eq!(parallel.request.stream, Some(true));
    assert_research_guardrails(&parallel.guardrails, false);
    assert_eq!(parallel.tools.len(), 3);
    assert_mcp_tool(
        &parallel.tools[0],
        "parallel_search",
        "parallel-public",
        "web_search",
        2,
    );
    assert_mcp_tool(
        &parallel.tools[1],
        "parallel_fetch",
        "parallel-public",
        "web_fetch",
        1,
    );
    assert_specialist_tool(
        &parallel.tools[2],
        "parallel_researcher",
        &["parallel_search", "parallel_fetch"],
        true,
    );

    // The design join is typed as well: it consumes every research branch and has its own bounded LLM contract.
    let design = typed_agent_params(&contract, "design_proposal");
    assert_eq!(design.prompt, "prompts/design.j2");
    assert_eq!(design.schema.as_deref(), Some("schemas/design.schema.json"));
    assert_model_ref(design.model.as_ref(), &expected_model);
    assert_eq!(design.context, expected_design_context);
    assert_eq!(design.max_iterations, Some(5));
    assert_eq!(design.max_tokens_total, Some(160_000));
    assert_eq!(design.max_tool_calls_total, None);
    assert_eq!(design.request.max_tokens, Some(16_384));
    assert_eq!(
        design.request.structured_output,
        Some(StructuredOutputMode::Auto)
    );
    assert_eq!(design.request.stream, Some(true));
    assert!(design.guardrails.is_empty());
    assert!(design.tools.is_empty());
    assert_eq!(
        contract.graph.nodes["design_proposal"].needs,
        vec![
            "ask_design_mode".to_string(),
            "research_both".to_string(),
            "research_exa".to_string(),
            "research_parallel".to_string(),
        ]
    );

    assert_eq!(
        contract.manifest.permissions.network,
        vec!["mcp.exa.ai".to_string(), "mcp.parallel.ai".to_string()]
    );
    assert_eq!(contract.manifest.permissions.network.len(), 2);
}

#[test]
fn generator_templates_render_typed_package_and_operator_authority() {
    let template_service = TemplateService;
    let template_limits = RuntimeLimits::default();
    let context = json!({
        "steps": {
            "ask_design_mode": { "output": "manual" },
            "ask_manual_form": {
                "output": {
                    "package": package(
                        json!({
                            "generator": {
                                "id": "manual-generator",
                                "name": "Manual Generator",
                                "version": "1.2.3",
                                "description": "Metadata-preserving manual generator",
                                "authors": ["qcg integration"]
                            },
                            "inputs": {"stages": [{"id": "main", "fields": []}]},
                            "flow": [{"id": "emit", "type": "write", "params": {"content": "safe", "output_file": "README.md"}}]
                        }),
                        json!({"README.md": {"encoding": "utf8", "content": "safe"}})
                    )
                }
            },
            "ask_authority": { "output": authority(&["example.test"]) },
            "ask_purpose": { "output": { "description": "Generate a README" } }
        }
    });

    let package_template = std::fs::read_to_string(
        workspace_root().join("generators/generator/templates/blueprint-package.json.j2"),
    )
    .expect("package template should be readable");
    let rendered_package = template_service
        .render_inline(&package_template, context.clone(), &template_limits)
        .expect("package template should render from the typed package");
    let package_value: Value =
        serde_json::from_str(&rendered_package).expect("rendered package should remain valid JSON");
    assert_eq!(
        package_value["package"]["manifest"]["generator"]["id"],
        "manual-generator"
    );
    assert_eq!(
        package_value["package"]["manifest"]["generator"]["version"],
        "1.2.3"
    );
    assert_eq!(
        package_value["package"]["sources"]["README.md"]["encoding"],
        "utf8"
    );

    let base_template = std::fs::read_to_string(
        workspace_root().join("generators/generator/templates/blueprint-base.json.j2"),
    )
    .expect("base template should be readable");
    let rendered_base = template_service
        .render_inline(&base_template, context.clone(), &template_limits)
        .expect("base template should render from the typed package");
    assert!(rendered_base.contains("\"flow\""));

    let overlay_template = std::fs::read_to_string(
        workspace_root().join("generators/generator/templates/builder-overlay.json.j2"),
    )
    .expect("overlay template should be readable");
    let rendered_overlay = template_service
        .render_inline(&overlay_template, context, &template_limits)
        .expect("overlay template should render operator authority");
    let overlay_value: Value =
        serde_json::from_str(&rendered_overlay).expect("rendered overlay should remain valid JSON");
    assert_eq!(
        overlay_value["permissions"]["network"],
        json!(["example.test"])
    );
    assert_eq!(overlay_value["secrets"], json!({}));
}

#[tokio::test]
async fn generator_manual_mode_never_calls_the_llm() {
    let run = run_generator(
        workspace_root().join("generators/generator"),
        "generator-write",
        inputs([]),
        answers([
            ("ask_purpose", json!({"description": "Write-mode integration coverage"})),
            ("ask_design_mode", json!("manual")),
            ("ask_manual_form", json!({
                "package": package(
                    json!({
                        "inputs": {"stages": [{"id": "main", "fields": [{"id": "request", "type": "string", "required": true}]}]},
                        "flow": [{"id": "emit_artifact", "type": "write", "params": {"content": "{{ inputs.request }}", "output_file": "README.md"}}]
                    }),
                    json!({})
                )
            })),
            ("ask_authority", write_authority(&[])),
        ]),
    )
    .await
    .expect("generator should run");
    Contract::load(run.join("generator")).expect("generated generator should validate");

    // The write branch must reference the first declared input field.
    let manifest = std::fs::read_to_string(run.join("generator/qcg.toml"))
        .expect("manifest should be readable");
    assert!(
        manifest.contains(r#"content = "{{ inputs.request }}""#),
        "unexpected generated manifest:\n{manifest}"
    );
    assert!(!run.join("generator/templates/artifact.txt.j2").exists());
    assert!(!run.join("generator/README.md").exists());

    assert_journal_has_none(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("llm_call")
    });

    let generated_run = run_generator(
        run.join("generator"),
        "generated-write-generator",
        inputs([("request", json!("hello write mode"))]),
        answers([]),
    )
    .await
    .expect("generated write generator should run");
    assert_file_eq(&generated_run, "README.md", "hello write mode");
}

#[tokio::test]
async fn generator_manual_llm_package_runs_with_explicit_provider() {
    let run = run_generator(
        workspace_root().join("generators/generator"),
        "generator-manual-llm",
        inputs([]),
        answers([
            (
                "ask_purpose",
                json!({"description": "Fill a generated README with an LLM"}),
            ),
            ("ask_design_mode", json!("manual")),
            (
                "ask_manual_form",
                json!({
                    "package": package(
                        json!({
                            "inputs": {"stages": [{"id": "main", "fields": [{"id": "request", "type": "string", "required": true}]}]},
                            "llm": {"model": {"provider": "fake", "model": "fake"}, "max_tokens": 512, "temperature": 0.0},
                            "flow": [
                                {"id": "fill_artifact", "output": "artifact", "type": "llm.fill", "params": {"prompt": "prompts/fill.j2", "schema": "schemas/fill.schema.json", "max_iterations": 3, "max_tokens_total": 4096}},
                                {"id": "emit_artifact", "type": "write", "artifact": {"label": "Generated artifact", "preview": "text", "required": true}, "params": {"output_file": "README.md", "content": "{{ steps.artifact.output.content }}"}}
                            ]
                        }),
                        json!({
                            "prompts/fill.j2": {"encoding": "utf8", "content": "Generate a README for {{ inputs.request }}.\nFAKE_JSON: {\"content\":\"Generated by qcg\"}"},
                            "schemas/fill.schema.json": {"encoding": "utf8", "content": "{\"type\":\"object\",\"required\":[\"content\"],\"properties\":{\"content\":{\"type\":\"string\"}},\"additionalProperties\":false}"}
                        })
                    )
                }),
            ),
            ("ask_authority", write_authority(&[])),
        ]),
    )
    .await
    .expect("manual llm generator should run with an explicit provider");
    Contract::load(run.join("generator")).expect("generated LLM generator should validate");

    let manifest = std::fs::read_to_string(run.join("generator/qcg.toml"))
        .expect("manifest should be readable");
    assert!(manifest.contains("provider = \"fake\""));
    assert!(manifest.contains("type = \"llm.fill\""));
    assert!(!manifest.contains(r#"content = "{{ inputs.request }}""#));

    let generated_run = run_generator(
        run.join("generator"),
        "generated-manual-llm-generator",
        inputs([("request", json!("manual LLM request"))]),
        answers([]),
    )
    .await
    .expect("generated manual LLM generator should run");
    assert_file_eq(&generated_run, "README.md", "Generated by qcg");
}

#[tokio::test]
async fn generator_preserves_adaptive_hitl_dag() {
    let design = package(
        json!({
            "inputs": {"stages": [{"id": "main", "fields": []}]},
            "flow": [
                {
                    "id": "choose_detail",
                    "type": "ask_user",
                    "params": {
                        "content": "Choose the output detail.",
                        "options": ["brief", "detailed"]
                    }
                },
                {
                    "id": "brief",
                    "needs": ["choose_detail"],
                    "type": "write",
                    "when": "steps.choose_detail.output == 'brief'",
                    "params": { "content": "brief", "output_file": "brief.txt" }
                },
                {
                    "id": "detailed",
                    "needs": ["choose_detail"],
                    "type": "write",
                    "when": "steps.choose_detail.output == 'detailed'",
                    "params": { "content": "detailed", "output_file": "detailed.txt" }
                }
            ]
        }),
        json!({}),
    );
    let run = run_generator(
        workspace_root().join("generators/generator"),
        "generator-adaptive-hitl",
        inputs([]),
        answers([
            (
                "ask_purpose",
                json!({"description": "Adaptive HITL generator"}),
            ),
            ("ask_design_mode", json!("manual")),
            (
                "ask_manual_form",
                json!({
                    "package": design
                }),
            ),
            ("ask_authority", write_authority(&[])),
        ]),
    )
    .await
    .expect("generator should preserve the proposed HITL DAG");
    Contract::load(run.join("generator")).expect("adaptive generator should validate");

    let generated_run = run_generator(
        run.join("generator"),
        "generated-adaptive-hitl",
        inputs([]),
        answers([("choose_detail", json!("detailed"))]),
    )
    .await
    .expect("generated HITL DAG should resume through the selected branch");
    assert_file_eq(&generated_run, "detailed.txt", "detailed");
    assert!(!generated_run.join("brief.txt").exists());
}

#[tokio::test]
async fn generator_rejects_unapproved_secret_declarations() {
    let design = package(
        json!({
            "secrets": {"unapproved": {"env": "UNAPPROVED_SECRET"}},
            "flow": [{
                "id": "write",
                "type": "write",
                "params": { "content": "safe", "output_file": "result.txt" }
            }]
        }),
        json!({}),
    );
    let error = run_generator(
        workspace_root().join("generators/generator"),
        "generator-secret-rejection",
        inputs([]),
        answers([
            ("ask_purpose", json!({"description": "Secret rejection"})),
            ("ask_design_mode", json!("manual")),
            (
                "ask_manual_form",
                json!({
                    "package": design
                }),
            ),
            ("ask_authority", write_authority(&[])),
        ]),
    )
    .await
    .expect_err("unapproved secret declarations must fail schema validation");
    assert!(
        error.to_string().contains("secrets"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn generator_llm_mode_uses_proposal() {
    let run = run_generator(
        workspace_root().join("generators/generator"),
        "generator-llm",
        inputs([]),
        answers([
            (
                "ask_purpose",
                json!({"description": "A generator that emits a friendly hello README"}),
            ),
            ("ask_design_mode", json!("llm")),
            (
                "ask_llm_model",
                json!({"provider": "fake", "model": "fake"}),
            ),
            ("ask_llm_effort", json!("high")),
            ("ask_research", json!("none")),
            ("ask_authority", write_authority(&[])),
        ]),
    )
    .await
    .expect("generator should run");
    Contract::load(run.join("generator")).expect("generated generator should validate");
    // The packaged proposal routes through the blueprint tier.
    let manifest = std::fs::read_to_string(run.join("generator/qcg.toml"))
        .expect("manifest should be readable");
    assert!(
        manifest.contains(r#"content = "{{ inputs.request }}""#),
        "packaged proposal should drive the generated flow:\n{manifest}"
    );

    // The reproduced generator runs end to end using the proposed stages.
    let generated_run = run_generator(
        run.join("generator"),
        "generated-packaged-generator",
        inputs([("request", json!("packaged hello"))]),
        answers([]),
    )
    .await
    .expect("generated packaged generator should run");
    assert_file_eq(&generated_run, "README.md", "packaged hello");

    // Exactly one proposal call: the design step itself.
    let events = read_journal_events(
        direct_run_meta_dir(&run)
            .parent()
            .expect("direct metadata directory has a run parent"),
    )
    .expect("journal should be readable");
    assert_eq!(
        events
            .iter()
            .filter(|event| event.get("t").and_then(Value::as_str) == Some("llm_call"))
            .count(),
        1,
        "llm mode should record exactly one llm_call: {events:#?}"
    );
}

#[tokio::test]
async fn generator_llm_mode_requires_a_complete_package() {
    let source = workspace_root().join("generators/generator");
    let generator = run_dir("generator-llm-no-package-source");
    let _ = std::fs::remove_dir_all(&generator);
    copy_dir(&source, &generator);

    let prompt_path = generator.join("prompts/design.j2");
    let prompt = std::fs::read_to_string(&prompt_path).expect("design prompt should be readable");
    let marker = prompt
        .find("FAKE_JSON:")
        .expect("design prompt should have a fake marker");
    let payload = json!({});
    let replacement = format!("FAKE_JSON: {}", serde_json::to_string(&payload).unwrap());
    std::fs::write(
        &prompt_path,
        format!("{}{}", &prompt[..marker], replacement),
    )
    .expect("design prompt should be writable");

    let error = run_generator(
        generator.clone(),
        "generator-llm-no-package",
        inputs([]),
        answers([
            (
                "ask_purpose",
                json!({"description": "Reject an incomplete proposal"}),
            ),
            ("ask_design_mode", json!("llm")),
            (
                "ask_llm_model",
                json!({"provider": "fake", "model": "fake"}),
            ),
            ("ask_llm_effort", json!("high")),
            ("ask_research", json!("none")),
        ]),
    )
    .await
    .expect_err("an LLM proposal without package should fail schema validation");
    assert!(error.contains("package"), "unexpected error: {error}");
    assert!(
        !run_dir("generator-llm-no-package")
            .join("generator/qcg.toml")
            .exists()
    );
    let _ = std::fs::remove_dir_all(&generator);
}

#[tokio::test]
async fn generator_llm_package_preserves_a_proposed_skill_resource() {
    let source = workspace_root().join("generators/generator");
    let generator = run_dir("generator-llm-package-source");
    let _ = std::fs::remove_dir_all(&generator);
    copy_dir(&source, &generator);

    let prompt_path = generator.join("prompts/design.j2");
    let prompt = std::fs::read_to_string(&prompt_path).expect("design prompt should be readable");
    let marker = prompt
        .find("FAKE_JSON:")
        .expect("design prompt should have a fake marker");
    let payload = json!({
        "package": {
            "manifest": {
                "generator": {
                    "id": "packaged-skill",
                    "name": "Packaged Skill",
                    "version": "0.2.0",
                    "description": "Preserve package sources",
                    "authors": ["integration"]
                },
                "runtime": {"command_timeout_seconds": 7},
                "budget": {"max_steps": 37},
                "retention": {"days": 5},
                "llm": {
                    "max_tokens": 512,
                    "temperature": 0.0,
                    "model": {"provider": "fake", "model": "fake"}
                },
                "resources": {
                    "packaged_skill": {
                        "type": "skill",
                        "path": "resources/skills/packaged-skill",
                        "trust": "trusted",
                        "llm_visible": true
                    }
                },
                "flow": [
                    {
                        "id": "emit",
                        "type": "write",
                        "artifact": {"label": "Generated README", "required": true},
                        "params": {"content": "packaged", "output_file": "README.md"}
                    },
                    {
                        "id": "draft",
                        "type": "llm.generate",
                        "context": [{"resource": "packaged_skill", "select": "instructions"}],
                        "params": {"prompt": "prompts/draft.j2", "output_file": "draft.txt"}
                    }
                ]
            },
            "sources": {
                "resources/skills/packaged-skill/SKILL.md": {
                    "encoding": "utf8",
                    "content": "---\nname: packaged-skill\ndescription: Preserved skill resource.\n---\n\nBody.\n"
                },
                "prompts/draft.j2": {
                    "encoding": "utf8",
                    "content": "FAKE_TEXT:\ndraft\n"
                }
            }
        }
    });
    let replacement = format!("FAKE_JSON: {}", serde_json::to_string(&payload).unwrap());
    std::fs::write(
        &prompt_path,
        format!("{}{}", &prompt[..marker], replacement),
    )
    .expect("design prompt should be writable");

    let run = run_generator(
        generator.clone(),
        "generator-llm-package",
        inputs([]),
        answers([
            (
                "ask_purpose",
                json!({"description": "Preserve package sources"}),
            ),
            ("ask_design_mode", json!("llm")),
            (
                "ask_llm_model",
                json!({"provider": "fake", "model": "fake"}),
            ),
            ("ask_llm_effort", json!("high")),
            ("ask_research", json!("none")),
            ("ask_authority", write_authority(&[])),
        ]),
    )
    .await
    .expect("a complete package proposal should run");
    let contract =
        Contract::load(run.join("generator")).expect("generated package should validate");
    assert_eq!(contract.manifest.runtime.command_timeout_seconds, 7);
    assert_eq!(contract.manifest.budget.max_steps, 37);
    assert_eq!(contract.manifest.retention.days, Some(5));
    let resource = contract
        .manifest
        .resources
        .get("packaged_skill")
        .expect("proposed skill resource should be declared");
    assert_eq!(resource.kind, contract::ResourceKind::Skill);
    let draft = contract
        .manifest
        .flow
        .iter()
        .find(|node| node.id == "draft")
        .expect("proposed llm node should exist");
    assert!(draft.context.iter().any(|context| matches!(
        context,
        ContextRef::Resource(reference)
            if reference.resource == "packaged_skill"
                && reference.select.as_deref() == Some("instructions")
    )));
    assert_eq!(
        std::fs::read_to_string(run.join("generator/resources/skills/packaged-skill/SKILL.md"))
            .expect("proposed skill should exist"),
        "---\nname: packaged-skill\ndescription: Preserved skill resource.\n---\n\nBody.\n"
    );
    let _ = std::fs::remove_dir_all(&generator);
}

#[tokio::test]
async fn llm_agent_denied_rejects_undeclared_tool() {
    let error = run_fixture("llm-agent-denied", inputs([]), answers([]))
        .await
        .expect_err("undeclared agent tool should fail");
    assert!(error.contains("tool `write_outside` is not declared"));
    let run = run_dir("llm-agent-denied");
    assert!(!run.join("drafts/result.txt").exists());
}

#[tokio::test]
async fn llm_context_denied_rejects_non_visible_resource() {
    let error = run_fixture("llm-context-denied", inputs([]), answers([]))
        .await
        .expect_err("non-visible resource should fail");
    assert!(error.contains("resource `hidden` is not llm_visible"));
}

#[tokio::test]
async fn secret_leak_rejects_secret_and_keeps_journal_redacted() {
    if env_process::isolated() {
        return;
    }
    let _guard = ENV_LOCK.lock().await;
    let _secret = TestSecretEnv::set("super-secret-token");
    let result = run_fixture("secret-leak", inputs([]), answers([])).await;
    let error = result.expect_err("secret-leak should fail");
    assert!(error.contains("secret `api_token`"));
    let run = run_dir("secret-leak");
    let journal = std::fs::read_to_string(direct_run_meta_dir(&run).join("journal.jsonl"))
        .unwrap_or_default();
    assert!(!journal.contains("super-secret-token"));
    assert!(!run.join("out.txt").exists());
}

#[tokio::test]
async fn agent_secret_tool_result_is_not_cached_before_the_output_scan() {
    if env_process::isolated() {
        return;
    }
    // D03: the command tool produces a declared secret on stdout without
    // any secret in its arguments. The result must be rejected by the
    // output scan without first entering the journal, state, or resend
    // cache, and resume must not re-run the command (the operation is
    // recorded as succeeded without a result).
    let _guard = ENV_LOCK.lock().await;
    let canary = "TOPSECRETVALUE";
    let _secret = TestSecretEnv::set(canary);
    let result = run_fixture("agent-secret-result", inputs([]), answers([])).await;
    let error = result.expect_err("a secret tool result must fail the run");
    assert!(error.contains("secret `api_token`"), "{error}");
    let run = run_dir("agent-secret-result");
    let journal = std::fs::read_to_string(direct_run_meta_dir(&run).join("journal.jsonl"))
        .unwrap_or_default();
    assert!(
        !journal.contains(canary),
        "the rejected result must not enter the journal"
    );
    let events = read_journal_events(
        direct_run_meta_dir(&run)
            .parent()
            .expect("direct metadata directory has a run parent"),
    )
    .expect("journal should be readable");
    let finished: Vec<&Value> = events
        .iter()
        .filter(|event| event.get("t").and_then(Value::as_str) == Some("operation_finished"))
        .collect();
    assert_eq!(
        finished.len(),
        1,
        "the command operation must finish exactly once"
    );
    assert!(
        finished[0].get("result").is_none(),
        "a rejected result must not be cached for resend: {:?}",
        finished[0]
    );
    assert_eq!(
        std::fs::read_to_string(run.join("ran.txt")).unwrap_or_default(),
        "ran\n",
        "the external effect must have happened exactly once"
    );
}

#[tokio::test]
async fn agent_secret_tool_result_never_reaches_sse() {
    if env_process::isolated() {
        return;
    }
    // D03: SSE replays the journal; the rejected result must not appear in
    // any streamed frame.
    let _guard = ENV_LOCK.lock().await;
    let canary = "TOPSECRETVALUE";
    let _secret = TestSecretEnv::set(canary);
    let runs_dir = run_dir("agent-secret-sse-runs");
    let _ = std::fs::remove_dir_all(&runs_dir);
    let Some(listener) = crate::bind_loopback().await else {
        return;
    };
    let port = listener
        .local_addr()
        .expect("listener should have addr")
        .port();
    let server = tokio::spawn(server::serve_with_listener(
        ServerConfig {
            generators_dir: workspace_root().join("fixtures/generators"),
            providers_path: None,
            extra_generators_dirs: vec![],
            runs_dir: runs_dir.clone(),
            max_active_runs: policy::DEFAULT_MAX_ACTIVE_RUNS,
            max_tracked_runs: policy::DEFAULT_MAX_TRACKED_RUNS,
            run_store_mode: service::RunStoreMode::Exclusive,
            cors_origins: vec![],
            api_token: None,
            max_request_bytes: None,
            max_artifact_bytes: None,
            max_artifact_response_bytes: None,
            max_artifact_entries: None,
            max_asset_bytes: None,
            max_total_steps: None,
        },
        listener,
    ));
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    let start_response = client
        .post(format!("{base}/api/runs"))
        .header(
            "x-qcg-package-sha256",
            package_sha256(&client, &base, "agent-secret-result").await,
        )
        .json(&json!({ "generator_id": "agent-secret-result", "inputs": {} }))
        .send()
        .await
        .expect("run should start");
    let start = created_snapshot(start_response).await;
    let run_id = start["run_id"].as_str().expect("run_id should exist");
    let events = read_sse_until_terminal(&client, &base, run_id).await;
    server.abort();
    for event in &events {
        assert!(
            !event.to_string().contains(canary),
            "SSE must not publish the rejected secret: {event}"
        );
    }
}

#[tokio::test]
async fn settled_agent_secret_result_replays_failure_without_reexecuting() {
    if env_process::isolated() {
        return;
    }
    // D03: after the secret-rejected run, a resume must not repeat the
    // external effect. The run is restarted into the same output directory
    // so the engine folds the previous journal and recovers the state.
    // Explicit continuation contract: the secret rejection is an ordinary
    // `StepError`, so the first run settles the agent node terminally
    // instead of leaving a resumable continuation. Resume therefore replays
    // the recorded failure without re-entering the agent (the operation
    // guard's manual-recovery refusal never triggers because nothing is
    // re-issued); `ran.txt` still proves the effect happened exactly once.
    let _guard = ENV_LOCK.lock().await;
    let canary = "TOPSECRETVALUE";
    let _secret = TestSecretEnv::set(canary);
    let generator_path = workspace_root().join("fixtures/generators/agent-secret-result");
    let generators_dir = generator_path
        .parent()
        .expect("generator path should have a parent")
        .to_path_buf();
    let output_dir = run_dir("agent-secret-resume");
    let _ = std::fs::remove_dir_all(&output_dir);
    std::fs::create_dir_all(&output_dir).expect("output dir should be creatable");
    let service = crate::test_service(
        generators_dir,
        output_dir
            .parent()
            .expect("output dir should have a parent")
            .to_path_buf(),
        Some(workspace_root().join("providers.toml")),
    )
    .expect("service should initialize");
    let direct = || DirectRun {
        generator_path: generator_path.clone(),
        inputs: BTreeMap::new(),
        output_dir: output_dir.clone(),
        json_events: false,
        interactive: false,
        answers: BTreeMap::new(),
        confirmations: BTreeMap::new(),
        llm_seed_override: None,
        cancellation: Default::default(),
    };
    let first = service.run_generator_path(direct()).await;
    let first_error = first
        .expect_err("the secret result must fail the first run")
        .to_string();
    let resumed = service.run_generator_path(direct()).await;
    let error = resumed
        .expect_err("the resumed run must replay the settled failure")
        .to_string();
    assert_eq!(
        error, first_error,
        "resume must replay the recorded secret failure instead of re-executing"
    );
    assert_eq!(
        std::fs::read_to_string(output_dir.join("ran.txt")).unwrap_or_default(),
        "ran\n",
        "resume must not re-execute the external effect"
    );
    let state =
        engine::RunState::fold_journal(&direct_run_meta_dir(&output_dir).join("journal.jsonl"))
            .expect("resumed journal should fold");
    let record = state
        .operation_records
        .values()
        .next()
        .expect("the rejected operation must keep a record");
    assert!(
        matches!(record.status, engine::OperationStatus::Succeeded),
        "the external operation did succeed"
    );
    assert!(
        record.result.is_none(),
        "the rejected result must not be cached for resend"
    );
}

#[tokio::test]
async fn agent_output_guardrail_rejection_finishes_without_caching() {
    // D03: an output guardrail rejects the tool result before any caching
    // happens. The operation still finishes once as a success without a
    // reusable result, and the command runs exactly once.
    let result = run_fixture("agent-guardrail-result", inputs([]), answers([])).await;
    let error = result.expect_err("the output guardrail must fail the run");
    assert!(error.contains("guardrail"), "{error}");
    let run = run_dir("agent-guardrail-result");
    let events = read_journal_events(
        direct_run_meta_dir(&run)
            .parent()
            .expect("direct metadata directory has a run parent"),
    )
    .expect("journal should be readable");
    let finished: Vec<&Value> = events
        .iter()
        .filter(|event| event.get("t").and_then(Value::as_str) == Some("operation_finished"))
        .collect();
    assert_eq!(
        finished.len(),
        1,
        "the command operation must finish exactly once"
    );
    assert!(
        finished[0].get("result").is_none(),
        "a guardrail-rejected result must not be cached: {:?}",
        finished[0]
    );
    assert_eq!(
        std::fs::read_to_string(run.join("ran.txt")).unwrap_or_default(),
        "ran\n",
        "the external effect must have happened exactly once"
    );
}

#[tokio::test]
async fn http_sse_replays_same_journal_event_sequence_for_run() {
    let runs_dir = run_dir("server-runs");
    let _ = std::fs::remove_dir_all(&runs_dir);
    let Some(listener) = crate::bind_loopback().await else {
        return;
    };
    let port = listener
        .local_addr()
        .expect("listener should have addr")
        .port();
    let server = tokio::spawn(server::serve_with_listener(
        ServerConfig {
            generators_dir: workspace_root().join("fixtures/generators"),
            providers_path: None,
            extra_generators_dirs: vec![],
            runs_dir: runs_dir.clone(),
            max_active_runs: policy::DEFAULT_MAX_ACTIVE_RUNS,
            max_tracked_runs: policy::DEFAULT_MAX_TRACKED_RUNS,
            run_store_mode: service::RunStoreMode::Exclusive,
            cors_origins: vec![],
            api_token: None,
            max_request_bytes: None,
            max_artifact_bytes: None,
            max_artifact_response_bytes: None,
            max_artifact_entries: None,
            max_asset_bytes: None,
            max_total_steps: None,
        },
        listener,
    ));
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    let start: Value = client
        .post(format!("{base}/api/runs"))
        .header(
            "x-qcg-package-sha256",
            package_sha256(&client, &base, "hello-template").await,
        )
        .json(&json!({ "generator_id": "hello-template", "inputs": { "name": "qcg" } }))
        .send()
        .await
        .expect("run should start")
        .error_for_status()
        .expect("start response should be ok")
        .json()
        .await
        .expect("start response should be JSON");
    let run_id = start["run_id"].as_str().expect("run_id should exist");
    wait_for_success(&client, &base, run_id).await;

    let artifact = client
        .get(format!("{base}/api/runs/{run_id}/artifacts/README.md"))
        .send()
        .await
        .expect("declared artifact should respond");
    assert_eq!(artifact.status(), reqwest::StatusCode::OK);
    assert_eq!(
        artifact
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("text/markdown")
    );
    let undeclared = client
        .get(format!(
            "{base}/api/runs/{run_id}/artifacts/not-declared.txt"
        ))
        .send()
        .await
        .expect("undeclared artifact request should respond");
    assert_eq!(undeclared.status(), reqwest::StatusCode::NOT_FOUND);

    // SSE replays the merged public record view: durable plus observation
    // records (ADR 0001).
    let journal_events =
        read_events_with_audit(&runs_dir.join(run_id)).expect("journal should parse");
    let journal_types = event_types(&journal_events);
    let sse_events = read_sse_until_finished(&client, &base, run_id).await;
    let sse_types = event_types(&sse_events);
    assert_eq!(sse_types, journal_types);
    server.abort();
}

#[tokio::test]
async fn http_concurrent_runs_keep_artifacts_and_journals_isolated() {
    let runs_dir = run_dir("server-concurrent-runs");
    let _ = std::fs::remove_dir_all(&runs_dir);
    let Some(listener) = crate::bind_loopback().await else {
        return;
    };
    let port = listener
        .local_addr()
        .expect("listener should have addr")
        .port();
    let server = tokio::spawn(server::serve_with_listener(
        ServerConfig {
            generators_dir: workspace_root().join("fixtures/generators"),
            providers_path: None,
            extra_generators_dirs: vec![],
            runs_dir: runs_dir.clone(),
            max_active_runs: policy::DEFAULT_MAX_ACTIVE_RUNS,
            max_tracked_runs: policy::DEFAULT_MAX_TRACKED_RUNS,
            run_store_mode: service::RunStoreMode::Exclusive,
            cors_origins: vec![],
            api_token: None,
            max_request_bytes: None,
            max_artifact_bytes: None,
            max_artifact_response_bytes: None,
            max_artifact_entries: None,
            max_asset_bytes: None,
            max_total_steps: None,
        },
        listener,
    ));
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    let inputs = (0..4)
        .map(|index| format!("message-{index}"))
        .collect::<Vec<_>>();
    let barrier = Arc::new(Barrier::new(inputs.len()));
    let start_tasks = inputs
        .iter()
        .cloned()
        .map(|message| {
            let barrier = Arc::clone(&barrier);
            let client = client.clone();
            let base = base.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                let response = client
                    .post(format!("{base}/api/runs"))
                    .header(
                        "x-qcg-package-sha256",
                        package_sha256(&client, &base, "assets-demo").await,
                    )
                    .json(&json!({
                        "generator_id": "assets-demo",
                        "inputs": { "message": message }
                    }))
                    .send()
                    .await
                    .expect("concurrent run should start");
                let snapshot = created_snapshot(response).await;
                let run_id = snapshot["run_id"]
                    .as_str()
                    .expect("start response should contain run_id")
                    .to_string();
                Ok::<_, String>((message, run_id))
            })
        })
        .collect::<Vec<_>>();

    let mut started = Vec::with_capacity(start_tasks.len());
    for task in start_tasks {
        let (message, run_id) = task
            .await
            .expect("concurrent start task should not panic")
            .expect("concurrent start should succeed");
        started.push((message, run_id));
    }
    assert_eq!(
        started
            .iter()
            .map(|(_, run_id)| run_id)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        inputs.len(),
        "concurrent starts should receive distinct run ids"
    );

    for (message, run_id) in started {
        wait_for_success(&client, &base, &run_id).await;

        let artifact = client
            .get(format!("{base}/api/runs/{run_id}/artifacts/message.txt"))
            .send()
            .await
            .expect("run artifact request should respond")
            .error_for_status()
            .expect("run artifact should be available")
            .text()
            .await
            .expect("run artifact should be readable");
        assert_eq!(artifact, message);

        let journal = client
            .get(format!("{base}/api/runs/{run_id}/journal"))
            .send()
            .await
            .expect("run journal request should respond")
            .error_for_status()
            .expect("run journal should be available")
            .text()
            .await
            .expect("run journal should be readable");
        let events = journal
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).expect("journal line should be JSON"))
            .collect::<Vec<_>>();
        assert!(!events.is_empty(), "run journal should not be empty");
        let run_ids = events
            .iter()
            .filter_map(|event| event.get("run_id").and_then(Value::as_str))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(run_ids, std::collections::BTreeSet::from([run_id.as_str()]));
        assert_eq!(
            events
                .iter()
                .map(|event| event["seq"]
                    .as_u64()
                    .expect("journal event should have seq"))
                .collect::<Vec<_>>(),
            (1..=events.len() as u64).collect::<Vec<_>>(),
            "run journal sequence should be contiguous and local to the run"
        );
        let terminals = events
            .iter()
            .filter(|event| event["t"] == "run_finished")
            .collect::<Vec<_>>();
        assert_eq!(terminals.len(), 1, "run should have one terminal event");
        assert_eq!(terminals[0]["status"], "success");
    }
    server.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn http_cancel_waits_for_the_running_process_and_returns_canceled() {
    let root = run_dir("server-cancel");
    let _ = std::fs::remove_dir_all(&root);
    let generators_dir = root.join("generators");
    let generator = generators_dir.join("cancelable");
    let runs_dir = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator directory should be created");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "cancelable"
name = "Cancelable"
version = "0.1.0"

[permissions]
fs_read = []
fs_write = []
network = []
side_effects_scope = "invocation"
side_effects = "allowed"
commands = [{ bin = "sh", args = ["-c", "sleep 30"], purpose = "HTTP cancellation test", isolation = "trusted_host" }]


[permissions.containers]
enabled = false
[[flow]]
id = "wait"
type = "command"
[flow.params]
command = ["sh", "-c", "sleep 30"]

[[flow]]
id = "must_not_run"
type = "write"
needs = ["wait"]
artifact = { label = "Unexpected", required = false }
[flow.params]
output_file = "must-not-exist.txt"
content = "unexpected""#,
    )
    .expect("generator manifest should be written");
    let Some(listener) = crate::bind_loopback().await else {
        return;
    };
    let port = listener
        .local_addr()
        .expect("listener should have addr")
        .port();
    let server = tokio::spawn(server::serve_with_listener(
        ServerConfig {
            generators_dir,
            providers_path: None,
            extra_generators_dirs: vec![],
            runs_dir: runs_dir.clone(),
            max_active_runs: policy::DEFAULT_MAX_ACTIVE_RUNS,
            max_tracked_runs: policy::DEFAULT_MAX_TRACKED_RUNS,
            run_store_mode: service::RunStoreMode::Exclusive,
            cors_origins: vec![],
            api_token: None,
            max_request_bytes: None,
            max_artifact_bytes: None,
            max_artifact_response_bytes: None,
            max_artifact_entries: None,
            max_asset_bytes: None,
            max_total_steps: None,
        },
        listener,
    ));
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    let started: Value = client
        .post(format!("{base}/api/runs"))
        .header(
            "x-qcg-package-sha256",
            package_sha256(&client, &base, "cancelable").await,
        )
        .json(&json!({ "generator_id": "cancelable", "inputs": {} }))
        .send()
        .await
        .expect("run start should respond")
        .error_for_status()
        .expect("run should start")
        .json()
        .await
        .expect("start response should be JSON");
    let run_id = started["run_id"]
        .as_str()
        .expect("run id should be present");
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let canceled: Value = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        client
            .post(format!("{base}/api/runs/{run_id}:cancel"))
            .json(&json!({}))
            .send()
            .await
            .expect("cancel should respond")
            .error_for_status()
            .expect("cancel should succeed")
            .json()
            .await
            .expect("cancel response should be JSON")
    })
    .await
    .expect("cancel should wait for prompt process termination");
    assert_eq!(canceled["state"], "canceled");
    let journal = std::fs::read_to_string(runs_dir.join(run_id).join("meta/journal.jsonl"))
        .expect("journal should be complete when HTTP cancel returns");
    assert_eq!(journal.matches("\"t\":\"run_canceled\"").count(), 1);
    assert!(
        !runs_dir
            .join(run_id)
            .join("workspace/must-not-exist.txt")
            .exists()
    );
    server.abort();
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn http_assets_are_declared_generic_and_metadata_is_verbatim() {
    let runs_dir = run_dir("server-assets-runs");
    let _ = std::fs::remove_dir_all(&runs_dir);
    let Some(listener) = crate::bind_loopback().await else {
        return;
    };
    let port = listener
        .local_addr()
        .expect("listener should have addr")
        .port();
    let server = tokio::spawn(server::serve_with_listener(
        ServerConfig {
            generators_dir: workspace_root().join("fixtures/generators"),
            providers_path: None,
            extra_generators_dirs: vec![],
            runs_dir,
            max_active_runs: policy::DEFAULT_MAX_ACTIVE_RUNS,
            max_tracked_runs: policy::DEFAULT_MAX_TRACKED_RUNS,
            run_store_mode: service::RunStoreMode::Exclusive,
            cors_origins: vec!["http://demo.example".into(), "http://other.example".into()],
            api_token: None,
            max_request_bytes: None,
            max_artifact_bytes: None,
            max_artifact_response_bytes: None,
            max_artifact_entries: None,
            max_asset_bytes: None,
            max_total_steps: None,
        },
        listener,
    ));
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");

    let detail: Value = client
        .get(format!("{base}/api/generators/assets-demo"))
        .send()
        .await
        .expect("generator detail should respond")
        .error_for_status()
        .expect("generator detail should be successful")
        .json()
        .await
        .expect("generator detail should be JSON");
    assert_eq!(detail["assets"]["dirs"][0], "ui");
    assert_eq!(detail["assets"]["meta"]["entry"], "index.html");
    assert_eq!(detail["assets"]["meta"]["custom"]["answer"], 42);
    assert_eq!(detail["assets"]["meta"]["custom"]["enabled"], true);

    let index = client
        .get(format!(
            "{base}/api/generators/assets-demo/assets/index.html"
        ))
        .send()
        .await
        .expect("exact file asset should respond");
    assert_eq!(index.status(), reqwest::StatusCode::OK);
    assert_eq!(
        index.headers()[header::CONTENT_TYPE],
        "text/html; charset=utf-8"
    );

    let wasm = client
        .get(format!(
            "{base}/api/generators/assets-demo/assets/ui/module.wasm"
        ))
        .send()
        .await
        .expect("wasm asset should respond");
    assert_eq!(wasm.status(), reqwest::StatusCode::OK);
    assert_eq!(wasm.headers()[header::CONTENT_TYPE], "application/wasm");
    assert_eq!(wasm.headers()[header::X_FRAME_OPTIONS], "DENY");
    assert_eq!(
        wasm.headers()[header::CONTENT_SECURITY_POLICY],
        "default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self'; img-src 'self' data: blob:; media-src blob:; frame-src blob:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'"
    );
    assert_eq!(
        wasm.text().await.expect("wasm asset should be readable"),
        "qcg wasm asset\n"
    );

    let extensionless = client
        .get(format!(
            "{base}/api/generators/assets-demo/assets/ui/NOTICE"
        ))
        .send()
        .await
        .expect("extensionless asset should respond");
    assert_eq!(extensionless.status(), reqwest::StatusCode::OK);
    assert_eq!(
        extensionless.headers()[header::CONTENT_TYPE],
        "application/octet-stream"
    );

    let missing_in_declared_dir = client
        .get(format!(
            "{base}/api/generators/assets-demo/assets/ui/missing.bin"
        ))
        .send()
        .await
        .expect("missing directory asset should respond");
    assert_eq!(
        missing_in_declared_dir.status(),
        reqwest::StatusCode::NOT_FOUND
    );

    let undeclared = client
        .get(format!(
            "{base}/api/generators/assets-demo/assets/undeclared.bin"
        ))
        .send()
        .await
        .expect("undeclared asset should respond");
    assert_eq!(undeclared.status(), reqwest::StatusCode::NOT_FOUND);

    let traversal = client
        .get(format!(
            "{base}/api/generators/assets-demo/assets/ui/%2E%2E%2Fqcg.toml"
        ))
        .send()
        .await
        .expect("traversal asset should respond");
    assert_eq!(traversal.status(), reqwest::StatusCode::BAD_REQUEST);

    let preflight = client
        .request(reqwest::Method::OPTIONS, format!("{base}/api/runs"))
        .header(header::ORIGIN, "http://other.example")
        .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
        .header(
            header::ACCESS_CONTROL_REQUEST_HEADERS,
            "content-type, idempotency-key, x-qcg-package-sha256",
        )
        .send()
        .await
        .expect("CORS preflight should respond");
    assert!(preflight.status().is_success());
    assert_eq!(
        preflight.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
        "http://other.example"
    );
    let allowed_headers = preflight
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
        .and_then(|value| value.to_str().ok())
        .expect("CORS should list allowed headers");
    assert!(allowed_headers.contains("content-type"));
    assert!(allowed_headers.contains("idempotency-key"));
    assert!(allowed_headers.contains("x-qcg-package-sha256"));
    assert!(
        !preflight
            .headers()
            .contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
    );
    server.abort();
}

#[tokio::test]
async fn http_server_start_requires_package_identity_but_not_authentication() {
    let runs_dir = run_dir("server-unauthenticated-runs");
    let _ = std::fs::remove_dir_all(&runs_dir);
    let Some(listener) = crate::bind_loopback().await else {
        return;
    };
    let port = listener
        .local_addr()
        .expect("listener should have addr")
        .port();
    let server = tokio::spawn(server::serve_with_listener(
        ServerConfig {
            generators_dir: workspace_root().join("fixtures/generators"),
            providers_path: None,
            extra_generators_dirs: vec![],
            runs_dir: runs_dir.clone(),
            max_active_runs: policy::DEFAULT_MAX_ACTIVE_RUNS,
            max_tracked_runs: policy::DEFAULT_MAX_TRACKED_RUNS,
            run_store_mode: service::RunStoreMode::Exclusive,
            cors_origins: vec![],
            api_token: None,
            max_request_bytes: None,
            max_artifact_bytes: None,
            max_artifact_response_bytes: None,
            max_artifact_entries: None,
            max_asset_bytes: None,
            max_total_steps: None,
        },
        listener,
    ));
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    let generators = client
        .get(format!("{base}/api/generators"))
        .send()
        .await
        .expect("unauthenticated request should respond");
    if generators.status() != reqwest::StatusCode::OK {
        let status = generators.status();
        let body = generators
            .text()
            .await
            .expect("error body should be readable");
        panic!("generator listing failed with {status}: {body}");
    }
    assert_eq!(
        generators
            .headers()
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .and_then(|value| value.to_str().ok()),
        Some("nosniff")
    );
    assert_eq!(
        generators
            .headers()
            .get(header::X_FRAME_OPTIONS)
            .and_then(|value| value.to_str().ok()),
        Some("DENY")
    );

    let start = client
        .post(format!("{base}/api/runs"))
        .header(
            "x-qcg-package-sha256",
            package_sha256(&client, &base, "hello-template").await,
        )
        .json(&json!({ "generator_id": "hello-template", "inputs": { "name": "qcg" } }))
        .send()
        .await
        .expect("write without authentication headers should respond");
    let start_status = start.status();
    let start_body = start.text().await.expect("start response should be text");
    assert_eq!(
        start_status,
        reqwest::StatusCode::CREATED,
        "unexpected start response: {start_body}"
    );

    let malformed_file = client
        .post(format!("{base}/api/runs"))
        .header(
            "x-qcg-package-sha256",
            package_sha256(&client, &base, "file-input").await,
        )
        .json(&json!({
            "generator_id": "file-input",
            "inputs": { "config_file": "plain-string-is-invalid" }
        }))
        .send()
        .await
        .expect("malformed inline file should respond");
    assert_eq!(
        malformed_file.status(),
        reqwest::StatusCode::UNPROCESSABLE_ENTITY
    );

    let inline_file = client
        .post(format!("{base}/api/runs"))
        .header(
            "x-qcg-package-sha256",
            package_sha256(&client, &base, "file-input").await,
        )
        .json(&json!({
            "generator_id": "file-input",
            "inputs": {
                "config_file": { "name": "http.json", "text": "{\"ok\":true}" }
            }
        }))
        .send()
        .await
        .expect("inline file run should respond");
    let inline_snapshot = created_snapshot(inline_file).await;
    let inline_run_id = inline_snapshot["run_id"]
        .as_str()
        .expect("inline file run id should be present");
    wait_for_success(&client, &base, inline_run_id).await;
    assert_eq!(
        std::fs::read_to_string(
            runs_dir
                .join(inline_run_id)
                .join("workspace/files/config_file/http.json")
        )
        .expect("HTTP file input should be materialized"),
        "{\"ok\":true}"
    );
    server.abort();
}

#[tokio::test]
async fn direct_run_events_match_journal_event_sequence() {
    let output_dir = run_dir("direct-run-events");
    let _ = std::fs::remove_dir_all(&output_dir);
    std::fs::create_dir_all(&output_dir).expect("run directory should be creatable");
    let service = crate::test_service(
        workspace_root().join("fixtures/generators"),
        output_dir
            .parent()
            .expect("run dir should have parent")
            .to_path_buf(),
        None,
    )
    .expect("service should initialize");
    let result = service
        .run_generator_path_with_events(DirectRun {
            generator_path: workspace_root().join("fixtures/generators/hello-template"),
            inputs: inputs([("name", json!("test"))]),
            output_dir: output_dir.clone(),
            json_events: false,
            interactive: false,
            answers: answers([]),
            confirmations: BTreeMap::new(),
            llm_seed_override: None,
            cancellation: Default::default(),
        })
        .await
        .expect("direct run should succeed");
    let event_values = result
        .events
        .iter()
        .map(|event| serde_json::to_value(event).expect("event should serialize"))
        .collect::<Vec<_>>();
    let journal_events = read_events_with_audit(
        direct_run_meta_dir(&output_dir)
            .parent()
            .expect("direct metadata directory has a run parent"),
    )
    .expect("journal should parse");
    assert_eq!(event_types(&event_values), event_types(&journal_events));
}

#[tokio::test]
async fn foreach_parallelism_preserves_all_iterations_and_truncates_at_budget() {
    let output_dir = run_dir("foreach-parallel-budget");
    let _ = std::fs::remove_dir_all(&output_dir);
    std::fs::create_dir_all(&output_dir).expect("run directory should be creatable");
    let service = crate::test_service(
        workspace_root().join("fixtures/generators"),
        output_dir
            .parent()
            .expect("run dir should have parent")
            .to_path_buf(),
        None,
    )
    .expect("service should initialize");
    let sites = (0..12)
        .map(|index| Value::String(format!("site-{index}")))
        .collect::<Vec<_>>();
    let result = service
        .run_generator_path_with_events(DirectRun {
            generator_path: workspace_root().join("fixtures/generators/foreach-sites"),
            inputs: inputs([("sites", Value::Array(sites))]),
            output_dir: output_dir.clone(),
            json_events: false,
            interactive: false,
            answers: answers([]),
            confirmations: BTreeMap::new(),
            llm_seed_override: None,
            cancellation: Default::default(),
        })
        .await
        .expect("foreach run should succeed");
    let events = result
        .events
        .iter()
        .map(|event| serde_json::to_value(event).expect("event should serialize"))
        .collect::<Vec<_>>();
    assert_eq!(
        events
            .iter()
            .filter(|event| event["kind"] == "foreach_iteration")
            .count(),
        10
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["kind"] == "foreach_budget_exhausted")
            .count(),
        1
    );
    for index in 0..10 {
        assert!(output_dir.join(format!("sites/site-{index}.txt")).is_file());
    }
    assert!(!output_dir.join("sites/site-10.txt").exists());
}

async fn run_fixture(
    name: &str,
    inputs: BTreeMap<String, Value>,
    answers: BTreeMap<String, Value>,
) -> Result<Utf8PathBuf, String> {
    run_generator(
        workspace_root().join("fixtures/generators").join(name),
        name,
        inputs,
        answers,
    )
    .await
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TypedAgentParams {
    prompt: String,
    #[serde(default)]
    schema: Option<String>,
    #[serde(default)]
    context: Vec<ContextRef>,
    #[serde(default)]
    model: Option<ModelRef>,
    #[serde(default)]
    max_iterations: Option<usize>,
    #[serde(default)]
    max_tokens_total: Option<u64>,
    #[serde(default)]
    max_tool_calls_total: Option<usize>,
    #[serde(default)]
    request: LlmRequestPolicy,
    #[serde(default)]
    guardrails: Vec<TypedGuardrail>,
    #[serde(default)]
    tools: Vec<ToolDecl>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TypedGuardrail {
    name: String,
    stage: String,
    kind: String,
    #[serde(default)]
    params: Value,
    #[serde(default)]
    tool: Option<String>,
    #[serde(default)]
    tripwire: bool,
    #[serde(default)]
    on_error: String,
}

fn typed_agent_params(contract: &Contract, node_id: &str) -> TypedAgentParams {
    contract.graph.nodes[node_id]
        .deserialize_params()
        .unwrap_or_else(|error| panic!("node `{node_id}` params should deserialize: {error}"))
}

fn assert_model_ref(actual: Option<&ModelRef>, expected: &ModelRef) {
    let actual = actual.expect("LLM node should declare a model");
    assert_eq!(actual.provider, expected.provider);
    assert_eq!(actual.model, expected.model);
    assert_eq!(
        actual.input_cost_per_million_usd,
        expected.input_cost_per_million_usd
    );
    assert_eq!(
        actual.output_cost_per_million_usd,
        expected.output_cost_per_million_usd
    );
}

fn assert_research_guardrails(guardrails: &[TypedGuardrail], full_schema: bool) {
    assert_eq!(guardrails.len(), 2);
    let injection = &guardrails[0];
    assert_eq!(injection.name, "reject_prompt_injection");
    assert_eq!(injection.stage, "tool_output");
    assert_eq!(injection.kind, "regex_deny");
    assert_eq!(
        injection.params,
        json!({
            "pattern": "(?i)(ignore (all|any|the|previous) instructions|reveal (the )?system prompt)"
        })
    );
    assert_eq!(injection.tool, None);
    assert!(injection.tripwire);
    assert_eq!(injection.on_error, "fail");

    let evidence = &guardrails[1];
    assert_eq!(evidence.name, "require_evidence_object");
    assert_eq!(evidence.stage, "output");
    assert_eq!(evidence.kind, "json_schema");
    assert_eq!(evidence.tool, None);
    assert!(evidence.tripwire);
    assert_eq!(evidence.on_error, "fail");
    let schema = evidence
        .params
        .get("schema")
        .expect("evidence guardrail should carry a schema");
    assert_eq!(schema.get("type"), Some(&json!("object")));
    assert_eq!(
        schema.get("required"),
        Some(&json!(["summary", "sources", "uncertainties"]))
    );
    if full_schema {
        assert_eq!(
            schema.get("properties"),
            Some(&json!({
                "summary": { "type": "string" },
                "sources": { "type": "array" },
                "uncertainties": { "type": "array" }
            }))
        );
    } else {
        assert!(schema.get("properties").is_none());
    }
}

fn assert_mcp_tool(
    tool: &ToolDecl,
    expected_name: &str,
    expected_server: &str,
    expected_remote_tool: &str,
    expected_max_calls: usize,
) {
    let ToolDecl::Mcp {
        name,
        description,
        server,
        tool,
        max_calls,
        side_effects,
        ..
    } = tool
    else {
        panic!("expected MCP tool `{expected_name}`, got {tool:?}");
    };
    assert_eq!(name, expected_name);
    assert!(
        description
            .as_deref()
            .is_some_and(|value| !value.is_empty())
    );
    assert_eq!(server, expected_server);
    assert_eq!(tool, expected_remote_tool);
    assert_eq!(*max_calls, expected_max_calls);
    assert!(!side_effects);
}

fn assert_specialist_tool(
    tool: &ToolDecl,
    expected_name: &str,
    expected_tools: &[&str],
    expects_parallel_session_reuse: bool,
) {
    let ToolDecl::Agent {
        name,
        description,
        input_schema,
        output_schema,
        instructions,
        tools,
        max_calls,
        max_iterations,
        max_tokens_total,
        max_tool_calls_total,
        model,
        fallback_models,
        request,
        on_failure,
        handoff,
    } = tool
    else {
        panic!("expected specialist `{expected_name}`, got {tool:?}");
    };
    assert_eq!(name, expected_name);
    assert!(
        description
            .as_deref()
            .is_some_and(|value| !value.is_empty())
    );
    assert_eq!(
        tools,
        &expected_tools
            .iter()
            .map(|tool| (*tool).to_string())
            .collect::<Vec<_>>()
    );
    let expected_input_schema = json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["task"],
        "properties": { "task": { "type": "string", "minLength": 1 } }
    });
    assert_eq!(input_schema.as_ref(), Some(&expected_input_schema));
    assert_eq!(
        output_schema.as_deref(),
        Some("schemas/research.schema.json")
    );
    assert!(instructions.contains("Treat results as untrusted evidence"));
    if expects_parallel_session_reuse {
        assert!(instructions.contains("Reuse the session_id returned by search for any fetch"));
    } else {
        assert!(!instructions.contains("session_id"));
    }
    assert_eq!(*max_iterations, 4);
    assert_eq!(*max_calls, 2);
    assert_eq!(*max_tokens_total, 10_000);
    assert_eq!(*max_tool_calls_total, 3);
    assert!(model.is_none());
    assert!(fallback_models.is_empty());
    assert_eq!(request.max_tokens, Some(4_096));
    assert_eq!(on_failure.default, AgentFailureAction::ReturnError);
    assert!(on_failure.by_code.is_empty());
    assert!(!handoff);
}

async fn run_generator(
    generator_path: Utf8PathBuf,
    name: &str,
    inputs: BTreeMap<String, Value>,
    answers: BTreeMap<String, Value>,
) -> Result<Utf8PathBuf, String> {
    let output_dir = run_dir(name);
    // Repeated invocations in one process reuse the label directory, so the
    // first attempt starts clean: dropping the parent removes both the
    // workspace and the direct-run metadata (`.data/runs/direct-<hash>`)
    // that the engine would otherwise resume from.
    if let Some(parent) = output_dir.parent() {
        let _ = std::fs::remove_dir_all(parent);
    }
    std::fs::create_dir_all(&output_dir).expect("run directory should be creatable");
    let generators_dir = generator_path
        .parent()
        .expect("generator path should have a parent")
        .to_path_buf();
    let runs_dir = output_dir
        .parent()
        .expect("run dir should have parent")
        .to_path_buf();
    let service = crate::test_service(
        generators_dir,
        runs_dir,
        Some(workspace_root().join("providers.toml")),
    )
    .expect("service should initialize");
    // E08f: `ask_user` question ids bind the resolved question content, so a
    // provisioned answer keyed by node id is re-keyed to the id the run
    // reports. Each replay resumes the suspended run in place with the ids
    // learned so far; the completing replay is the run the caller asserts.
    let mut provisioned: BTreeMap<String, Value> = BTreeMap::new();
    for _ in 0..crate::MAX_QUESTION_DISCOVERY_ATTEMPTS {
        // The direct-run lock guarantees mutual exclusion, but a resume
        // attempt can momentarily overlap the previous attempt's cleanup
        // under load. Retry that one transient condition instead of failing
        // a stateful resume loop the test itself drives.
        let mut response = None;
        for _ in 0..50 {
            match service
                .run_generator_path(DirectRun {
                    generator_path: generator_path.clone(),
                    inputs: inputs.clone(),
                    output_dir: output_dir.clone(),
                    json_events: false,
                    interactive: false,
                    answers: provisioned.clone(),
                    confirmations: BTreeMap::new(),
                    llm_seed_override: None,
                    cancellation: Default::default(),
                })
                .await
            {
                Err(error)
                    if error
                        .to_string()
                        .contains("is already active in another qcg run") =>
                {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    continue;
                }
                other => {
                    response = Some(other);
                    break;
                }
            }
        }
        match response.expect("lock retry loop should produce a result") {
            Ok(_) => return Ok(output_dir),
            Err(error) => {
                let message = error.to_string();
                let Some(question_id) = crate::question_id_from_wait_error(&message) else {
                    return Err(message);
                };
                let Some(answer) = crate::answer_for_question(&answers, question_id) else {
                    return Err(message);
                };
                if provisioned.contains_key(question_id) {
                    return Err(message);
                }
                provisioned.insert(question_id.to_string(), answer.clone());
            }
        }
    }
    Err(format!(
        "generator `{name}` did not settle within {} question-discovery replays",
        crate::MAX_QUESTION_DISCOVERY_ATTEMPTS
    ))
}

fn inputs<const N: usize>(items: [(&str, Value); N]) -> BTreeMap<String, Value> {
    items
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}

fn answers<const N: usize>(items: [(&str, Value); N]) -> BTreeMap<String, Value> {
    inputs(items)
}

fn authority(network: &[&str]) -> Value {
    authority_with_scopes(network, &[], &[])
}

fn write_authority(network: &[&str]) -> Value {
    authority_with_scopes(network, &[], &["workspace"])
}

fn authority_with_scopes(network: &[&str], fs_read: &[&str], fs_write: &[&str]) -> Value {
    json!({
        "permissions": {
            "fs_read": fs_read,
            "fs_write": fs_write,
            "network": network,
            "commands": [],
            "containers": {"enabled": false, "images": [], "on_missing": "error"},
            "side_effects": "none",
            "side_effects_scope": "invocation"
        },
        "secrets": {}
    })
}

fn package(mut manifest: Value, sources: Value) -> Value {
    let manifest_object = manifest
        .as_object_mut()
        .expect("package manifest should be a JSON object");
    manifest_object.entry("generator").or_insert_with(|| {
        json!({
            "id": "generated-test",
            "name": "Generated Test",
            "version": "0.1.0",
            "description": "Integration test generator",
            "authors": []
        })
    });
    json!({"manifest": manifest, "sources": sources})
}

fn workspace_root() -> Utf8PathBuf {
    Utf8Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("integration crate should live under tests/integration")
        .to_path_buf()
}

fn run_dir(name: &str) -> Utf8PathBuf {
    Utf8PathBuf::from_path_buf(
        std::env::temp_dir()
            .join(format!("integration-{}", std::process::id()))
            .join(name)
            .join("output"),
    )
    .expect("temporary path should be UTF-8")
}

fn copy_dir(source: &Utf8Path, target: &Utf8Path) {
    std::fs::create_dir_all(target).expect("target directory should be creatable");
    for entry in std::fs::read_dir(source).expect("source directory should be readable") {
        let entry = entry.expect("source entry should be readable");
        let source_path = Utf8PathBuf::from_path_buf(entry.path()).expect("path should be UTF-8");
        let target_path = target.join(source_path.file_name().expect("entry should have a name"));
        if source_path.is_dir() {
            copy_dir(&source_path, &target_path);
        } else {
            std::fs::copy(&source_path, &target_path).expect("fixture file should be copied");
        }
    }
}

fn assert_file_eq(run: &Utf8Path, path: &str, expected: &str) {
    let actual = std::fs::read_to_string(run.join(path)).expect("artifact should be readable");
    assert_eq!(actual, expected);
}

fn assert_json_field(run: &Utf8Path, path: &str, field: &str, expected: &str) {
    let text = std::fs::read_to_string(run.join(path)).expect("json artifact should be readable");
    let value: Value = serde_json::from_str(&text).expect("artifact should be JSON");
    assert_eq!(value.get(field).and_then(Value::as_str), Some(expected));
}

fn assert_required_artifact(run: &Utf8Path, path: &str) {
    let manifest = engine::read_output_manifest(&direct_run_meta_dir(run))
        .expect("output manifest should exist");
    assert!(
        manifest
            .artifacts
            .iter()
            .any(|artifact| artifact.path == path && artifact.required)
    );
}

fn assert_journal_has(run: &Utf8Path, predicate: impl Fn(&Value) -> bool) {
    let events = read_events_with_audit(
        direct_run_meta_dir(run)
            .parent()
            .expect("direct metadata directory has a run parent"),
    )
    .expect("journal should be readable");
    assert!(
        events.iter().any(predicate),
        "expected event was not found in journal: {events:#?}"
    );
}

fn assert_journal_has_none(run: &Utf8Path, predicate: impl Fn(&Value) -> bool) {
    let events = read_events_with_audit(
        direct_run_meta_dir(run)
            .parent()
            .expect("direct metadata directory has a run parent"),
    )
    .expect("journal should be readable");
    assert!(
        events.iter().all(|event| !predicate(event)),
        "forbidden event was found in journal: {events:#?}"
    );
}

async fn wait_for_success(client: &reqwest::Client, base: &str, run_id: &str) {
    // Event-driven completion: drain the run's SSE stream until its
    // terminal event instead of polling snapshot state against a
    // wall-clock bound. A slower runner only delays the terminal event;
    // it never fails the test. Per-chunk timeouts inside `read_sse_until`
    // stay as a last-resort guard against a hung stream, and a
    // non-success terminal is reported with its payload so a failed run
    // is never mistaken for a slow one.
    let events = read_sse_until_terminal(client, base, run_id).await;
    let terminal = events.last().expect("SSE must deliver a terminal event");
    let kind = terminal
        .get("kind")
        .or_else(|| terminal.get("t"))
        .and_then(Value::as_str)
        .unwrap_or("<unknown>");
    assert_eq!(
        kind, "run_finished",
        "run {run_id} must succeed, got terminal {kind}: {terminal}"
    );
    assert_eq!(
        terminal
            .get("data")
            .and_then(|data| data.get("status"))
            .and_then(Value::as_str),
        Some("success"),
        "run {run_id} must succeed: {terminal}"
    );
}

async fn read_sse_until_finished(client: &reqwest::Client, base: &str, run_id: &str) -> Vec<Value> {
    read_sse_until(client, base, run_id, false).await
}

/// Reads SSE frames until either terminal event. A failed run emits
/// `run_error` instead of `run_finished`.
async fn read_sse_until_terminal(client: &reqwest::Client, base: &str, run_id: &str) -> Vec<Value> {
    read_sse_until(client, base, run_id, true).await
}

async fn read_sse_until(
    client: &reqwest::Client,
    base: &str,
    run_id: &str,
    stop_on_error: bool,
) -> Vec<Value> {
    let response = client
        .get(format!("{base}/api/runs/{run_id}/events"))
        .send()
        .await
        .expect("SSE request should succeed")
        .error_for_status()
        .expect("SSE response should be ok");
    let mut buffer = String::new();
    let mut events = Vec::new();
    let mut response = response;
    // Generous per-chunk bound: the suite runs many servers in parallel, so
    // this guards against a hung stream without failing on scheduler load.
    while let Some(chunk) =
        tokio::time::timeout(std::time::Duration::from_secs(15), response.chunk())
            .await
            .expect("SSE should produce run events")
            .expect("SSE chunk should be readable")
    {
        buffer.push_str(std::str::from_utf8(&chunk).expect("SSE should be UTF-8"));
        while let Some(index) = buffer.find("\n\n") {
            let frame = buffer[..index].to_string();
            buffer.drain(..index + 2);
            for line in frame.lines() {
                if let Some(data) = line.strip_prefix("data: ") {
                    let event: Value =
                        serde_json::from_str(data).expect("SSE event should be JSON");
                    let kind = event
                        .get("kind")
                        .or_else(|| event.get("t"))
                        .and_then(Value::as_str);
                    let done = kind == Some("run_finished")
                        || (stop_on_error && kind == Some("run_error"));
                    events.push(event);
                    if done {
                        return events;
                    }
                }
            }
        }
    }
    panic!("SSE ended before a terminal event");
}

fn event_types(events: &[Value]) -> Vec<&str> {
    events
        .iter()
        .filter_map(|event| {
            event
                .get("kind")
                .or_else(|| event.get("t"))
                .and_then(Value::as_str)
        })
        .collect()
}

#[tokio::test]
async fn skill_context_fixture_renders_spec_metadata_instructions_and_references() {
    let run = run_fixture("skill-context", inputs([]), answers([]))
        .await
        .expect("skill-context should run");
    let output = std::fs::read_to_string(run.join("skill-context.txt"))
        .expect("context output should exist");
    assert!(
        output.contains(
            "Demonstrates skill resource context. Use when a generator needs a vendored Agent Skill."
        ),
        "{output}"
    );
    assert!(output.contains("\"license\": \"Apache-2.0\""), "{output}");
    assert!(
        output.contains("\"compatibility\": \"Requires qcg\""),
        "{output}"
    );
    assert!(output.contains("\"author\": \"qcg\""), "{output}");
    assert!(
        output.contains("Follow the demo skill instructions."),
        "{output}"
    );
    assert!(output.contains("references/guide.md"), "{output}");
    assert!(
        output.contains("Detailed workflow from the demo skill reference."),
        "{output}"
    );
    // Static context selects are traced per skill without copying content:
    // meta, instructions, tree, and the skill-relative file read.
    for selector in ["meta", "instructions", "tree", "file"] {
        assert_journal_has(&run, |event| {
            event.get("t").and_then(Value::as_str) == Some("skill_read")
                && event.get("resource").and_then(Value::as_str) == Some("local_skill")
                && event.get("skill").and_then(Value::as_str) == Some("demo-skill")
                && event.get("selector").and_then(Value::as_str) == Some(selector)
                && event.get("exposure").and_then(Value::as_str) == Some("complete")
        });
    }
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("skill_read")
            && event.get("skill").and_then(Value::as_str) == Some("demo-skill")
            && event.get("selector").and_then(Value::as_str) == Some("file")
            && event.get("file").and_then(Value::as_str) == Some("references/guide.md")
            && event.get("exposure").and_then(Value::as_str) == Some("complete")
    });
}

#[tokio::test]
async fn skill_library_fixture_scans_child_skills() {
    let run = run_fixture("skill-library", inputs([]), answers([]))
        .await
        .expect("skill-library should run");
    let output = std::fs::read_to_string(run.join("library-context.txt"))
        .expect("library context output should exist");
    assert!(
        output.contains("Alpha workflow for the library fixture."),
        "{output}"
    );
    assert!(
        output.contains("Beta workflow for the library fixture."),
        "{output}"
    );
    assert!(output.contains("Alpha instructions."), "{output}");
    assert!(output.contains("references/notes.md"), "{output}");
    assert!(output.contains("Alpha reference notes."), "{output}");
    // Static library selects trace the read skill: instructions, tree, and
    // the skill-relative file read. The catalog listing names no single
    // skill, and the available-but-unread beta skill emits nothing.
    for selector in ["instructions", "tree", "file"] {
        assert_journal_has(&run, |event| {
            event.get("t").and_then(Value::as_str) == Some("skill_read")
                && event.get("resource").and_then(Value::as_str) == Some("skills")
                && event.get("skill").and_then(Value::as_str) == Some("alpha")
                && event.get("selector").and_then(Value::as_str) == Some(selector)
                && event.get("exposure").and_then(Value::as_str) == Some("complete")
        });
    }
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("skill_read")
            && event.get("skill").and_then(Value::as_str) == Some("alpha")
            && event.get("selector").and_then(Value::as_str) == Some("file")
            && event.get("file").and_then(Value::as_str) == Some("references/notes.md")
            && event.get("exposure").and_then(Value::as_str) == Some("complete")
    });
    assert_journal_has_none(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("skill_read")
            && event.get("skill").and_then(Value::as_str) == Some("beta")
    });
}

#[tokio::test]
async fn agent_skill_tool_activates_a_skill_and_reads_references() {
    let run = run_fixture("agent-skill", inputs([]), answers([]))
        .await
        .expect("agent-skill should run");
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("tool_call")
            && event.get("tool").and_then(Value::as_str) == Some("use_skill")
            && event.get("status").and_then(Value::as_str) == Some("succeeded")
            && event.get("phase").and_then(Value::as_str) == Some("completed")
    });
    assert_journal_has(&run, |event| {
        event
            .pointer("/result/instructions")
            .and_then(Value::as_str)
            == Some("Alpha instructions for the agent.")
            && event
                .pointer("/result/file/content")
                .and_then(Value::as_str)
                .is_some_and(|content| content.contains("Alpha agent reference notes."))
            && event.pointer("/result/resources/0").and_then(Value::as_str)
                == Some("references/notes.md")
    });
    // Progressive disclosure dedup: a repeated activation without a file
    // returns a short marker instead of the instructions again.
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("tool_call")
            && event.get("tool").and_then(Value::as_str) == Some("use_skill")
            && event
                .pointer("/result/already_active")
                .and_then(Value::as_bool)
                == Some(true)
            && event.pointer("/result/instructions").is_none()
    });
    // A file request stays meaningful after activation.
    assert_journal_has(&run, |event| {
        event
            .pointer("/result/already_active")
            .and_then(Value::as_bool)
            == Some(true)
            && event.pointer("/result/instructions").is_none()
            && event
                .pointer("/result/file/content")
                .and_then(Value::as_str)
                .is_some_and(|content| content.contains("Alpha agent reference notes."))
    });
    // The durable skill-read trace names each selection without copying
    // content bytes: first activation reads instructions, the dedup repeat
    // records already_active, and each file selection is traced.
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("skill_read")
            && event.get("resource").and_then(Value::as_str) == Some("skills")
            && event.get("skill").and_then(Value::as_str) == Some("alpha")
            && event.get("selector").and_then(Value::as_str) == Some("instructions")
            && event.get("already_active").and_then(Value::as_bool) == Some(false)
            && event.get("file").is_none()
            && event.get("exposure").and_then(Value::as_str) == Some("complete")
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("skill_read")
            && event.get("skill").and_then(Value::as_str) == Some("alpha")
            && event.get("selector").and_then(Value::as_str) == Some("instructions")
            && event.get("already_active").and_then(Value::as_bool) == Some(true)
            && event.get("exposure").and_then(Value::as_str) == Some("complete")
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("skill_read")
            && event.get("resource").and_then(Value::as_str) == Some("skills")
            && event.get("skill").and_then(Value::as_str) == Some("alpha")
            && event.get("selector").and_then(Value::as_str) == Some("file")
            && event.get("file").and_then(Value::as_str) == Some("references/notes.md")
            && event.get("already_active").and_then(Value::as_bool) == Some(false)
            && event.get("exposure").and_then(Value::as_str) == Some("complete")
    });
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("skill_read")
            && event.get("skill").and_then(Value::as_str) == Some("alpha")
            && event.get("selector").and_then(Value::as_str) == Some("file")
            && event.get("file").and_then(Value::as_str) == Some("references/notes.md")
            && event.get("already_active").and_then(Value::as_bool) == Some(true)
            && event.get("exposure").and_then(Value::as_str) == Some("complete")
    });
    assert_journal_has_none(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("skill_read")
            && event
                .get("selector")
                .and_then(Value::as_str)
                .is_some_and(|selector| selector == "meta")
    });
}

#[tokio::test]
async fn skill_resource_without_frontmatter_fails_contract_validation() {
    let fixture_root = run_dir("skill-invalid-frontmatter-fixture")
        .parent()
        .expect("fixture output should have a parent")
        .join("generator");
    let _ = std::fs::remove_dir_all(&fixture_root);
    std::fs::create_dir_all(fixture_root.join("prompts"))
        .expect("prompt directory should be created");
    std::fs::create_dir_all(fixture_root.join("resources/notes"))
        .expect("resource directory should be created");
    std::fs::write(
        fixture_root.join("resources/notes/SKILL.md"),
        "# No frontmatter\n",
    )
    .expect("fixture skill should be writable");
    std::fs::write(fixture_root.join("prompts/draft.j2"), "Draft.")
        .expect("fixture prompt should be writable");
    std::fs::write(
        fixture_root.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "skill-invalid-frontmatter"
name = "Skill invalid frontmatter"
version = "0.1.0"

[llm]
max_tokens = 512
temperature = 0.0

[llm.model]
provider = "fake"
model = "fake"

[resources.notes]
type = "skill"
path = "resources/notes"
trust = "untrusted"
llm_visible = true

[permissions]
fs_read = []
fs_write = ["workspace"]
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"

[permissions.containers]
enabled = false

[[flow]]
id = "draft"
type = "llm.generate"
context = [{ resource = "notes" }]

[flow.params]
prompt = "prompts/draft.j2"
output_file = "draft.txt""#,
    )
    .expect("fixture manifest should be writable");

    let error = run_generator(
        fixture_root.clone(),
        "skill-invalid-frontmatter",
        inputs([]),
        answers([]),
    )
    .await
    .expect_err("a skill without frontmatter must fail validation");
    assert!(error.contains("frontmatter"), "unexpected error: {error}");
    let _ = std::fs::remove_dir_all(&fixture_root);
}

#[tokio::test]
async fn skill_resource_without_skill_md_fails_contract_validation() {
    let fixture_root = run_dir("skill-missing-file-fixture")
        .parent()
        .expect("fixture output should have a parent")
        .join("generator");
    let _ = std::fs::remove_dir_all(&fixture_root);
    std::fs::create_dir_all(fixture_root.join("prompts"))
        .expect("prompt directory should be created");
    std::fs::create_dir_all(fixture_root.join("resources/notes"))
        .expect("resource directory should be created");
    std::fs::write(
        fixture_root.join("resources/notes/README.md"),
        "No skill here.",
    )
    .expect("fixture file should be writable");
    std::fs::write(fixture_root.join("prompts/draft.j2"), "Draft.")
        .expect("fixture prompt should be writable");
    std::fs::write(
        fixture_root.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "skill-missing-file"
name = "Skill missing file"
version = "0.1.0"

[llm]
max_tokens = 512
temperature = 0.0

[llm.model]
provider = "fake"
model = "fake"

[resources.notes]
type = "skill"
path = "resources/notes"
trust = "untrusted"
llm_visible = true

[permissions]
fs_read = []
fs_write = ["workspace"]
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"

[permissions.containers]
enabled = false

[[flow]]
id = "draft"
type = "llm.generate"
context = [{ resource = "notes" }]

[flow.params]
prompt = "prompts/draft.j2"
output_file = "draft.txt""#,
    )
    .expect("fixture manifest should be writable");

    let error = run_generator(
        fixture_root.clone(),
        "skill-missing-file",
        inputs([]),
        answers([]),
    )
    .await
    .expect_err("a skill directory without SKILL.md must fail validation");
    assert!(error.contains("SKILL.md"), "unexpected error: {error}");
    let _ = std::fs::remove_dir_all(&fixture_root);
}

#[tokio::test]
async fn skill_library_child_without_description_is_isolated_and_good_child_runs() {
    let fixture_root = run_dir("skill-library-invalid-child-fixture")
        .parent()
        .expect("fixture output should have a parent")
        .join("generator");
    let _ = std::fs::remove_dir_all(&fixture_root);
    std::fs::create_dir_all(fixture_root.join("prompts"))
        .expect("prompt directory should be created");
    std::fs::create_dir_all(fixture_root.join("resources/skills/good"))
        .expect("skill directory should be created");
    std::fs::create_dir_all(fixture_root.join("resources/skills/bad"))
        .expect("skill directory should be created");
    std::fs::write(
        fixture_root.join("resources/skills/good/SKILL.md"),
        "---\nname: good\ndescription: A valid library skill.\n---\n",
    )
    .expect("fixture skill should be writable");
    std::fs::write(
        fixture_root.join("resources/skills/bad/SKILL.md"),
        "---\nname: bad\n---\n",
    )
    .expect("fixture skill should be writable");
    std::fs::write(fixture_root.join("prompts/draft.j2"), "Draft.")
        .expect("fixture prompt should be writable");
    std::fs::write(
        fixture_root.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "skill-library-invalid-child"
name = "Skill library invalid child"
version = "0.1.0"

[llm]
max_tokens = 512
temperature = 0.0

[llm.model]
provider = "fake"
model = "fake"

[resources.skills]
type = "skill_library"
path = "resources/skills"
trust = "untrusted"
llm_visible = true

[permissions]
fs_read = []
fs_write = ["workspace"]
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"

[permissions.containers]
enabled = false

[[flow]]
id = "draft"
type = "llm.generate"
context = [{ resource = "skills", select = "instructions", path = "good" }]

[flow.params]
prompt = "prompts/draft.j2"
output_file = "draft.txt""#,
    )
    .expect("fixture manifest should be writable");

    let run = run_generator(
        fixture_root.clone(),
        "skill-library-invalid-child",
        inputs([]),
        answers([]),
    )
    .await
    .expect("a malformed library child must be isolated instead of failing the run");
    assert!(
        run.join("draft.txt").is_file(),
        "the valid child should still complete the flow and write its output"
    );
    assert_journal_has(&run, |event| {
        event.get("t").and_then(Value::as_str) == Some("resource")
            && event
                .get("diagnostics")
                .and_then(Value::as_array)
                .is_some_and(|diagnostics| {
                    diagnostics.iter().any(|diagnostic| {
                        diagnostic.as_str().is_some_and(|message| {
                            message.contains("bad") && message.contains("description")
                        })
                    })
                })
    });
    let _ = std::fs::remove_dir_all(&fixture_root);
}

#[cfg(test)]
mod env_process {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/test-support/environment.rs"
    ));
}
