use super::support::*;
use crate::*;
use api::ConfirmDecision;
use api::ConfirmationDecision;
use api::{AnswerPayload, RunStatus, StartRun};
use camino::Utf8PathBuf;
use policy::DEFAULT_MAX_TRACKED_RUNS;
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[tokio::test]
async fn start_run_rejects_preprovisioned_mcp_url_consent() {
    let service = test_service(vec![], temp_run_dir("mcp-url-consent"));
    let error = service
        .start_run(StartRun {
            generator_id: "unused".into(),
            answers: BTreeMap::from([("mcp-url:reserved".into(), json!({"response_0":"accept"}))]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("MCP URL questions require an explicit answer")
    );
}

#[cfg(unix)]
#[tokio::test]
async fn resume_after_confirmation_replays_prior_steps_and_runs_side_effect_once() {
    let service = test_service(
        vec![Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators")],
        temp_run_dir("confirmation-resume"),
    );
    let id = service
        .start_run(StartRun {
            generator_id: "side-effect-confirm".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let snapshot = wait_for_snapshot(&service, &id, RunStatus::Confirming).await;
    let confirm = snapshot.confirm.expect("run should request confirmation");
    let confirmation_events = read_journal_string(&service, id.clone())
        .await
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| event.get("t").and_then(Value::as_str) == Some("confirm_request"))
        .collect::<Vec<_>>();
    assert_eq!(
        confirmation_events.len(),
        1,
        "the engine's file-bearing confirmation event must not be duplicated by lifecycle settlement"
    );
    assert!(
        confirmation_events[0]
            .get("files")
            .and_then(Value::as_array)
            .is_some()
    );
    service
        .confirm(
            id.clone(),
            confirm.id.clone(),
            ConfirmDecision {
                decision: ConfirmationDecision::Approve,
            },
        )
        .await
        .expect("confirmation should resume run");
    let snapshot = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(snapshot.state, RunStatus::Succeeded);
    let journal = read_journal_string(&service, id).await;
    let approved_effects = journal
        .lines()
        .filter(|line| {
            line.contains("\"t\":\"side_effect\"")
                && line.contains("\"node\":\"effect\"")
                && line.contains("\"decision\":\"approved_by_user\"")
        })
        .count();
    assert_eq!(
        approved_effects, 1,
        "confirmed side effect must execute once"
    );
    assert!(!confirm.id.is_empty());
}

#[tokio::test]
async fn foreach_items_accepts_expressions() {
    let root = temp_run_dir("foreach-expression");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator dir should be created");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[blocks.site]]
id = "write_site"
type = "write"

[blocks.site.params]
content = "site={{ item }}"
output_file = "sites/{{ item }}.txt"

[[flow]]
id = "emit_sites"
type = "foreach"

[flow.params]
items = "reverse(inputs.sites)"
max_iterations = 10
subflow = "site"
parallel = 1

[[inputs.stages]]
id = "basic"

[[inputs.stages.fields]]
id = "sites"
item_type = "string"
required = true
type = "list"

[permissions]
fs_read = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest should be written");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::from([("sites".into(), json!(["a", "b"]))]),
            ..Default::default()
        })
        .await
        .expect("expression foreach should start");
    let snapshot = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(snapshot.state, RunStatus::Succeeded);
    for path in ["emit_sites[0]/write_site", "emit_sites[1]/write_site"] {
        assert_eq!(
            snapshot.step_summaries[path].status,
            api::StepSummaryStatus::Success,
            "each foreach iteration must keep its canonical child path"
        );
        assert!(snapshot.step_summaries[path].reason.is_none());
    }
    assert_eq!(
        snapshot
            .step_summaries
            .keys()
            .filter(|path| path.starts_with("emit_sites["))
            .count(),
        2,
        "the two foreach children must not collapse to one node id"
    );
    let workspace = run_workspace_dir(&runs.join(&id));
    assert_eq!(
        std::fs::read_to_string(workspace.join("sites/a.txt")).expect("site a should render"),
        "site=a"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("sites/b.txt")).expect("site b should render"),
        "site=b"
    );
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn agent_ask_user_questions_are_scoped_per_call() {
    // E08: the same ask_user tool asked twice yields two question
    // identities; the first answer must not satisfy the second
    // question.
    let root = temp_run_dir("agent-ask-twice");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "agent"
output = "agent_result"
type = "llm.agent"

[flow.params]
max_iterations = 4
max_tokens_total = 4096
prompt = "prompts/agent.j2"

[[flow.params.tools]]
kind = "ask_user"
name = "ask_mode"

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest");
    std::fs::write(
            generator.join("prompts/agent.j2"),
            r#"Ask two questions, then finish.

FAKE_TOOL_SEQUENCE: [{"name":"ask_mode","args":{"question":"City?","options":["tokyo","osaka"]}},{"name":"ask_mode","args":{"question":"Postal code?","options":["100","200"]}}]
FAKE_AGENT_FINAL:
done
"#,
        )
        .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("agent run should start");
    let first = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
    let question1 = first.question.expect("first question");
    service
        .answer(
            id.clone(),
            question1.id.clone(),
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("tokyo"))]),
            },
        )
        .await
        .expect("first answer");
    let mut question2 = None;
    for _ in 0..400 {
        let snapshot = service.snapshot(id.clone()).await.expect("snapshot");
        if snapshot.state.is_terminal() {
            break;
        }
        if let Some(question) = snapshot.question
            && question.id != question1.id
        {
            question2 = Some(question);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let question2 = question2.expect("a distinct second question must be asked");
    // A late answer addressed to the first question must not complete
    // the second one (E08).
    let late = service
        .answer(
            id.clone(),
            question1.id.clone(),
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("osaka"))]),
            },
        )
        .await;
    assert!(
        late.is_err(),
        "a late answer for the first question must be rejected"
    );
    service
        .answer(
            id.clone(),
            question2.id.clone(),
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("100"))]),
            },
        )
        .await
        .expect("second answer");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(terminal.state, RunStatus::Succeeded);
    let run_dir = service.run_dir_for(&id).await.expect("run dir");
    let events = read_events_from_meta(&run_meta_dir(&run_dir)).expect("journal");
    let answered: Vec<&serde_json::Value> = events
        .iter()
        .filter(|event| event.get("t").and_then(serde_json::Value::as_str) == Some("user_answered"))
        .collect();
    assert_eq!(answered.len(), 2, "both questions must be answered");
    assert_ne!(
        answered[0].get("question_id"),
        answered[1].get("question_id"),
        "each call must have its own question identity"
    );
    assert_eq!(answered[0]["values"]["answer"], json!("tokyo"));
    assert_eq!(answered[1]["values"]["answer"], json!("100"));
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

/// The step-level seam of the agent's write reporting: a file the agent's
/// own fs.write tool wrote must reach the run's journal as a pin with its
/// digest, because that pin is what a container-isolated workspace is
/// rebuilt from and what a resume verifies. A file the step never produced
/// must not be recorded, so the journal cannot claim an output the
/// workspace does not hold.
#[tokio::test]
async fn an_agents_written_file_is_journaled_as_a_step_output() {
    let root = temp_run_dir("agent-write-journaled");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "agent"
output = "agent_result"
type = "llm.agent"

[flow.params]
max_iterations = 4
max_tokens_total = 4096
prompt = "prompts/agent.j2"

[[flow.params.tools]]
kind = "fs.write"
name = "write_note"
path_prefix = "out/"

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = []
network = []
commands = []
side_effects = "allowed"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest");
    std::fs::write(
        generator.join("prompts/agent.j2"),
        r#"Write the note, then finish.

FAKE_TOOL_SEQUENCE: [{"name":"write_note","args":{"path":"out/note.txt","content":"written by the agent"}}]
FAKE_AGENT_FINAL:
done
"#,
    )
    .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("agent run should start");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    let run_dir = service.run_dir_for(&id).await.expect("run dir");
    let events = read_events_from_meta(&run_meta_dir(&run_dir)).expect("journal");
    assert_eq!(
        terminal.state,
        RunStatus::Succeeded,
        "the agent run must succeed: {terminal:?}"
    );
    let finished = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("node").and_then(Value::as_str) == Some("agent")
        })
        .expect("the agent step must finish");
    let files = finished
        .get("files")
        .and_then(Value::as_array)
        .expect("the agent step must journal its files");
    let pinned = files
        .iter()
        .find(|file| file.get("path").and_then(Value::as_str) == Some("out/note.txt"))
        .expect("the file the agent wrote must be journaled as a step output");
    assert!(
        pinned
            .get("sha256")
            .and_then(Value::as_str)
            .is_some_and(|digest| {
                digest.len() == 64 && digest.chars().all(|c| c.is_ascii_hexdigit())
            }),
        "the journaled pin must carry the file's digest: {pinned}"
    );
    // The step produced exactly the file it wrote: a file it never produced
    // must not appear among the journaled outputs.
    assert_eq!(
        files.len(),
        1,
        "only the file the agent wrote may be journaled: {files:?}"
    );
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

/// The negative case of the write reporting: a call the model got wrong
/// is not a write, so the file it names must not be journaled as the
/// step's output. The journal must not claim an output the workspace
/// does not hold, because that is what a resume would then fail to
/// restore.
#[tokio::test]
async fn a_rejected_agent_call_files_no_step_output() {
    let root = temp_run_dir("agent-write-rejected");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "agent"
output = "agent_result"
type = "llm.agent"

[flow.params]
max_iterations = 4
max_tokens_total = 4096
prompt = "prompts/agent.j2"

[[flow.params.tools]]
kind = "fs.write"
name = "write_note"
path_prefix = "out/"

[[flow.params.tools]]
kind = "fs.patch"
name = "patch_note"
path_prefix = "out/"

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = ["workspace"]
network = []
commands = []
side_effects = "allowed"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest");
    // The patch names a file the agent never wrote and an edit the model
    // got wrong, so the call comes back to the model as a rejection. The
    // rejection names the file it would have written, which is the case
    // the old shape-based classification reported as a write. The path is
    // distinct from the write's, so the absence below is a statement
    // about that file rather than a count over one path. The anchor is
    // malformed, so the call is rejected before the file is opened and
    // the file stays unwritten.
    std::fs::write(
        generator.join("prompts/agent.j2"),
        r#"Patch the note, then finish.

FAKE_TOOL_SEQUENCE: [{"name":"write_note","args":{"path":"out/note.txt","content":"written by the agent"}},{"name":"patch_note","args":{"path":"out/never-written.txt","expected_base_sha256":"0000000000000000000000000000000000000000000000000000000000000000","edits":[{"op":"replace","anchor":"not-an-anchor","lines":["x"]}]}}]
FAKE_AGENT_FINAL:
done
"#,
    )
    .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("agent run should start");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(
        terminal.state,
        RunStatus::Succeeded,
        "a rejected call must not fail the run: {terminal:?}"
    );
    let run_dir = service.run_dir_for(&id).await.expect("run dir");
    // The merged view: the rejected call is an observation record, so it
    // lives in the audit stream beside the durable one.
    let events =
        crate::summaries::read_merged_events_from_meta(&run_meta_dir(&run_dir)).expect("journal");
    let finished = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("node").and_then(Value::as_str) == Some("agent")
        })
        .expect("the agent step must finish");
    let files = finished
        .get("files")
        .and_then(Value::as_array)
        .expect("the agent step must journal its files");
    assert_eq!(
        files.len(),
        1,
        "the write produced one file and the rejected patch none: {files:?}"
    );
    assert_eq!(
        files[0].get("path").and_then(Value::as_str),
        Some("out/note.txt"),
        "the journaled output is the file the write produced"
    );
    assert!(
        !files
            .iter()
            .any(|file| file.get("path").and_then(Value::as_str) == Some("out/never-written.txt")),
        "the rejected call's file must not be journaled as an output: {files:?}"
    );
    // The premise the negative case depends on: the rejected call
    // happened and came back as a rejection. Without this the test would
    // pass even if the agent never issued the patch at all.
    let rejected = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("tool_call")
                && event.get("tool").and_then(Value::as_str) == Some("patch_note")
        })
        .unwrap_or_else(|| {
            let calls: Vec<Value> = events
                .iter()
                .filter(|event| event.get("t").and_then(Value::as_str) == Some("tool_call"))
                .cloned()
                .collect();
            let kinds: Vec<&str> = events
                .iter()
                .filter_map(|event| event.get("t").and_then(Value::as_str))
                .collect();
            panic!("the rejected patch call must be journaled; calls={calls:?} kinds={kinds:?}");
        });
    assert_eq!(
        rejected
            .get("result")
            .and_then(|result| result.get("ok"))
            .and_then(Value::as_bool),
        Some(false),
        "the patch call must have been rejected: {rejected:?}"
    );
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

/// The delegated path reaches the step's outputs through a different
/// call site than the parent's own tools, so it needs its own regression:
/// the specialist's file must be journaled as a step output with its
/// digest, exactly like the parent's write is.
#[tokio::test]
async fn a_delegated_specialists_write_is_journaled_as_a_step_output() {
    let root = temp_run_dir("specialist-write-journaled");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "agent"
output = "agent_result"
type = "llm.agent"

[flow.params]
max_iterations = 4
max_tokens_total = 4096
prompt = "prompts/agent.j2"

[[flow.params.tools]]
kind = "fs.write"
name = "write_note"
path_prefix = "out/"

[[flow.params.tools]]
kind = "agent"
name = "helper"
instructions = """
FAKE_TOOL_SEQUENCE: [{"name":"write_note","args":{"path":"out/note.txt","content":"written by the specialist"}}]
FAKE_AGENT_FINAL:
done
"""
tools = ["write_note"]
max_iterations = 4
max_tokens_total = 4096
max_tool_calls_total = 4

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = []
network = []
commands = []
side_effects = "allowed"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest");
    // The parent delegates to the specialist, and the specialist writes the
    // file with the parent's own write tool. The specialist is scripted
    // through its instructions, which reach the model as the system prompt.
    std::fs::write(
        generator.join("prompts/agent.j2"),
        r#"Delegate the write to the helper, then finish.

FAKE_TOOL_SEQUENCE: [{"name":"helper","args":{"task":"write the note"}}]
FAKE_AGENT_FINAL:
done
"#,
    )
    .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("agent run should start");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    let run_dir = service.run_dir_for(&id).await.expect("run dir");
    let events = read_events_from_meta(&run_meta_dir(&run_dir)).expect("journal");
    let failure = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("status").and_then(Value::as_str) == Some("failed")
        })
        .map(|event| event.get("reason").cloned().unwrap_or(Value::Null));
    let all: Vec<Value> = events.clone();
    assert_eq!(
        terminal.state,
        RunStatus::Succeeded,
        "the delegated run must succeed: {terminal:?} {failure:?} {all:?}"
    );
    let finished = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("node").and_then(Value::as_str) == Some("agent")
        })
        .expect("the agent step must finish");
    let files = finished
        .get("files")
        .and_then(Value::as_array)
        .expect("the agent step must journal its files");
    let pinned = files
        .iter()
        .find(|file| file.get("path").and_then(Value::as_str) == Some("out/note.txt"))
        .expect("the file the specialist wrote must be journaled as a step output");
    assert!(
        pinned
            .get("sha256")
            .and_then(Value::as_str)
            .is_some_and(|digest| {
                digest.len() == 64 && digest.chars().all(|c| c.is_ascii_hexdigit())
            }),
        "the journaled pin must carry the file's digest: {pinned}"
    );
    assert_eq!(
        files.len(),
        1,
        "the specialist wrote exactly one file: {files:?}"
    );
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

/// The premise every removal test depends on: the agent wrote the file
/// and its own command removed it. A test that only asserts the file is
/// absent would otherwise pass even when no removal ever happened.
fn assert_the_agent_wrote_and_removed_the_note(events: &[Value]) {
    let statuses = |tool: &str| -> Vec<String> {
        events
            .iter()
            .filter(|event| {
                event.get("t").and_then(Value::as_str) == Some("tool_call")
                    && event.get("tool").and_then(Value::as_str) == Some(tool)
            })
            .map(|event| {
                event
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string()
            })
            .collect()
    };
    let kinds: Vec<&str> = events
        .iter()
        .filter_map(|event| event.get("t").and_then(Value::as_str))
        .collect();
    let writes = statuses("write_note");
    assert!(
        !writes.is_empty() && writes.iter().all(|status| status == "succeeded"),
        "the agent must write the file it removes: {writes:?} kinds={kinds:?}"
    );
    let removals = statuses("remove_note");
    assert!(
        !removals.is_empty() && removals.iter().all(|status| status == "succeeded"),
        "the agent's own command must remove the file: {removals:?} kinds={kinds:?}"
    );
}

/// The agent wrote a scratch file and then removed it again with its own
/// command tool. The file is not an output of the step: the agent deleted
/// it, so the step left nothing behind for the engine to pin, and the run
/// succeeds instead of failing the pin step on a file the agent
/// deliberately cleaned up.
#[tokio::test]
async fn a_file_the_agents_own_command_removed_is_not_a_step_output() {
    let root = temp_run_dir("agent-removed-file");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "agent"
output = "agent_result"
type = "llm.agent"

[flow.params]
max_iterations = 4
max_tokens_total = 4096
prompt = "prompts/agent.j2"

[[flow.params.tools]]
kind = "fs.write"
name = "write_note"
path_prefix = "out/"

[[flow.params.tools]]
kind = "command"
name = "remove_note"
command = ["sh", "-c", "rm -f out/note.txt"]

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = []
network = []
commands = [{ bin = "sh", args = ["-c", "rm -f out/note.txt"], isolation = "trusted_host" }]
side_effects = "allowed"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest");
    // The agent writes the file, then removes it with its own command.
    std::fs::write(
        generator.join("prompts/agent.j2"),
        r#"Write the note, then remove it again.

FAKE_TOOL_SEQUENCE: [{"name":"write_note","args":{"path":"out/note.txt","content":"scratch"}},{"name":"remove_note","args":{}}]
FAKE_AGENT_FINAL:
done
"#,
    )
    .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("agent run should start");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    let run_dir = service.run_dir_for(&id).await.expect("run dir");
    // The merged view: a tool call is an observation record, so it lives
    // in the audit stream beside the durable one.
    let events =
        crate::summaries::read_merged_events_from_meta(&run_meta_dir(&run_dir)).expect("journal");
    assert_eq!(
        terminal.state,
        RunStatus::Succeeded,
        "the run must succeed: {terminal:?}"
    );
    let finished = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("node").and_then(Value::as_str) == Some("agent")
        })
        .expect("the agent step must finish");
    let files = finished
        .get("files")
        .and_then(Value::as_array)
        .expect("the agent step must journal its files");
    assert!(
        !files
            .iter()
            .any(|file| file.get("path").and_then(Value::as_str) == Some("out/note.txt")),
        "a file the agent removed is not an output of the step: {files:?}"
    );
    // The premise: the agent wrote the file and its own command removed
    // it, so the absence above is the agent's deliberate cleanup and not
    // a write that never landed.
    assert_the_agent_wrote_and_removed_the_note(&events);
    assert!(
        !run_workspace_dir(&run_dir).join("out/note.txt").exists(),
        "the workspace must not hold the file the agent removed"
    );
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn a_removal_survives_the_resume_so_a_replayed_write_is_not_reported() {
    // The agent writes a file, removes it with its own command, asks the
    // user, and after the answer repeats the write with the same call id.
    // The guard replays that write, so the file is not written again, and
    // the removal the earlier attempt recorded must still exclude it from
    // the step's outputs. Without the removal crossing the checkpoint the
    // run fails at the pin step with a file the workspace does not hold.
    let root = temp_run_dir("agent-removed-file-resume");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "agent"
output = "agent_result"
type = "llm.agent"

[flow.params]
max_iterations = 6
max_tokens_total = 4096
prompt = "prompts/agent.j2"

[[flow.params.tools]]
kind = "fs.write"
name = "write_note"
path_prefix = "out/"

[[flow.params.tools]]
kind = "command"
name = "remove_note"
command = ["sh", "-c", "rm -f out/note.txt"]

[[flow.params.tools]]
kind = "ask_user"
name = "ask_ok"

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = []
network = []
commands = [{ bin = "sh", args = ["-c", "rm -f out/note.txt"], isolation = "trusted_host" }]
side_effects = "allowed"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest");
    // The last entry repeats the first call id, the way a model replay
    // does: the guard replays the recorded write instead of writing the
    // file again.
    std::fs::write(
        generator.join("prompts/agent.j2"),
        r#"Write the note, remove it, ask me, then write it again.

FAKE_TOOL_SEQUENCE: [{"name":"write_note","args":{"path":"out/note.txt","content":"scratch"},"id":"call-1"},{"name":"remove_note","args":{},"id":"call-2"},{"name":"ask_ok","args":{"question":"Continue?","options":["yes"]},"id":"call-3"},{"name":"write_note","args":{"path":"out/note.txt","content":"scratch"},"id":"call-1"}]
FAKE_AGENT_FINAL:
done
"#,
    )
    .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("agent run should start");
    let waiting = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
    let question = waiting.question.expect("the agent must ask the user");
    service
        .answer(
            id.clone(),
            question.id.clone(),
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("yes"))]),
            },
        )
        .await
        .expect("the answer should be accepted");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    let run_dir = service.run_dir_for(&id).await.expect("run dir");
    // The merged view: a tool call is an observation record, so it lives
    // in the audit stream beside the durable one.
    let events =
        crate::summaries::read_merged_events_from_meta(&run_meta_dir(&run_dir)).expect("journal");
    assert_eq!(
        terminal.state,
        RunStatus::Succeeded,
        "the run must succeed: {terminal:?}"
    );
    // The write was attempted twice under one call id, so the guard
    // replayed it: the file was written once and removed once.
    let writes: Vec<&serde_json::Value> = events
        .iter()
        .filter(|event| {
            event.get("t").and_then(Value::as_str) == Some("tool_call")
                && event.get("tool").and_then(Value::as_str) == Some("write_note")
        })
        .collect();
    assert_eq!(
        writes.len(),
        2,
        "the write must be attempted again under the same call id: {writes:?}"
    );
    // The step finishes twice: once when it suspends for the answer and
    // once when the resumed attempt ends. Only the last one carries the
    // step's outputs.
    let finished = events
        .iter()
        .rfind(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("node").and_then(Value::as_str) == Some("agent")
        })
        .expect("the agent step must finish");
    let files = finished
        .get("files")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    assert!(
        !files
            .iter()
            .any(|file| file.get("path").and_then(Value::as_str) == Some("out/note.txt")),
        "a file the agent removed is not an output of the step, even when a later attempt replays its write: {files:?}"
    );
    // The premise: the write landed and the agent's own command removed
    // the file, so the absence above is the agent's deliberate cleanup.
    assert_the_agent_wrote_and_removed_the_note(&events);
    assert!(
        !run_workspace_dir(&run_dir).join("out/note.txt").exists(),
        "the workspace must not hold the file the agent removed"
    );
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn an_agent_command_removes_an_earlier_steps_pin_and_resumes_after_an_answer() {
    // This file was already pinned by another node, not written by this agent.
    let root = temp_run_dir("earlier-step-removed-file-resume");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "producer"
type = "write"
[flow.params]
output_file = "out/note.txt"
content = "scratch"

[[flow]]
id = "agent"
needs = ["producer"]
output = "agent_result"
type = "llm.agent"

[flow.params]
max_iterations = 6
max_tokens_total = 4096
prompt = "prompts/agent.j2"

[[flow.params.tools]]
kind = "command"
name = "remove_note"
command = ["sh", "-c", "rm -f out/note.txt"]

[[flow.params.tools]]
kind = "ask_user"
name = "ask_ok"

[audit]
level = "minimal"

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = []
network = []
commands = [{ bin = "sh", args = ["-c", "rm -f out/note.txt"], isolation = "trusted_host" }]
side_effects = "allowed"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest");
    std::fs::write(
        generator.join("prompts/agent.j2"),
        r#"Remove the earlier output, then ask me before finishing.

FAKE_TOOL_SEQUENCE: [{"name":"remove_note","args":{},"id":"call-1"},{"name":"ask_ok","args":{"question":"Continue?","options":["yes"]},"id":"call-2"}]
FAKE_AGENT_FINAL:
done
"#,
    )
    .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("agent run should start");
    let waiting = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
    let question = waiting.question.expect("the agent must ask the user");
    let run_dir = service.run_dir_for(&id).await.expect("run dir");
    let journal_path = run_meta_dir(&run_dir).join("journal.jsonl");
    let waiting_state = engine::RunState::fold_journal(&journal_path).expect("waiting fold");
    assert_eq!(
        waiting_state.removed_files,
        std::collections::BTreeSet::from(["out/note.txt".into()])
    );
    assert!(!waiting_state.latest_file_pins.contains_key("out/note.txt"));
    assert_eq!(waiting_state.historical_file_pins["out/note.txt"].len(), 1);
    let producer = &waiting_state.nodes[&model::NodePath::root("producer")];
    assert!(
        matches!(producer, engine::NodeOutcome::Success { files, .. } if files.len() == 1 && files[0].path == "out/note.txt")
    );
    assert!(!run_workspace_dir(&run_dir).join("out/note.txt").exists());
    service
        .answer(
            id.clone(),
            question.id.clone(),
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("yes"))]),
            },
        )
        .await
        .expect("the answer should be accepted");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    // The removal must remain durable even with minimal observation audit.
    let events =
        crate::summaries::read_merged_events_from_meta(&run_meta_dir(&run_dir)).expect("journal");
    assert_eq!(
        terminal.state,
        RunStatus::Succeeded,
        "the run must succeed: {terminal:?}"
    );
    let final_state = engine::RunState::fold_journal(&journal_path).expect("resumed fold");
    assert_eq!(final_state.removed_files, waiting_state.removed_files);
    assert!(!final_state.latest_file_pins.contains_key("out/note.txt"));
    assert!(final_state.checkpoints.is_empty());
    assert_eq!(
        final_state.node_executions.get("producer"),
        Some(&1),
        "the producer must be replayed, not executed again"
    );
    let removals: Vec<_> = events
        .iter()
        .filter(|event| {
            event["t"] == "agent_file_changes" && event["removed_files"] == json!(["out/note.txt"])
        })
        .collect();
    assert_eq!(
        removals.len(),
        1,
        "the command must durably record the removal exactly once"
    );
    assert_eq!(removals[0]["node"], "agent");
    assert!(!run_workspace_dir(&run_dir).join("out/note.txt").exists());
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

/// The engine clears a node's checkpoint when the step finishes, but a
/// removal the agent's own tools made outlives that checkpoint: the run's
/// own state holds the removal, so the record is still there after the
/// engine deleted the checkpoint it rode in.
#[tokio::test]
async fn a_removal_outlives_the_checkpoint_the_engine_clears() {
    let root = temp_run_dir("agent-removed-file-outlives-checkpoint");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "agent"
output = "agent_result"
type = "llm.agent"

[flow.params]
max_iterations = 4
max_tokens_total = 4096
prompt = "prompts/agent.j2"

[[flow.params.tools]]
kind = "fs.write"
name = "write_note"
path_prefix = "out/"

[[flow.params.tools]]
kind = "command"
name = "remove_note"
command = ["sh", "-c", "rm -f out/note.txt"]

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = []
network = []
commands = [{ bin = "sh", args = ["-c", "rm -f out/note.txt"], isolation = "trusted_host" }]
side_effects = "allowed"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest");
    // The agent writes the file, then removes it with its own command.
    std::fs::write(
        generator.join("prompts/agent.j2"),
        r#"Write the note, then remove it again.

FAKE_TOOL_SEQUENCE: [{"name":"write_note","args":{"path":"out/note.txt","content":"scratch"}},{"name":"remove_note","args":{}}]
FAKE_AGENT_FINAL:
done
"#,
    )
    .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("agent run should start");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(
        terminal.state,
        RunStatus::Succeeded,
        "the run must succeed: {terminal:?}"
    );
    let run_dir = service.run_dir_for(&id).await.expect("run dir");
    let state_path = run_meta_dir(&run_dir).join("state.json");
    // The persisted state follows the journal by one append, so the run
    // being terminal does not mean the state file already carries the
    // last events. Wait for the state that holds both halves of the
    // claim, then assert on it.
    let mut state: Value;
    let deadline = tokio::time::Instant::now() + REMOVAL_STATE_SYNC_BUDGET;
    loop {
        state = std::fs::read(&state_path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .unwrap_or(Value::Null);
        let cleared = state
            .get("checkpoints")
            .and_then(Value::as_object)
            .is_some_and(|checkpoints| checkpoints.is_empty());
        let recorded = state
            .get("removed_files")
            .and_then(Value::as_array)
            .is_some_and(|removals| {
                removals
                    .iter()
                    .any(|removal| removal.as_str() == Some("out/note.txt"))
            });
        if (cleared && recorded) || tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        state
            .get("checkpoints")
            .and_then(Value::as_object)
            .is_some_and(|checkpoints| checkpoints.is_empty()),
        "the engine clears the node's checkpoint when the step finishes: {state:?}"
    );
    let removals: Vec<String> = state
        .get("removed_files")
        .and_then(Value::as_array)
        .map(|removals| {
            removals
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    assert_eq!(
        removals,
        vec!["out/note.txt".to_string()],
        "the removal must outlive the checkpoint the engine cleared: {state:?}"
    );
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn removal_fact_survives_tool_output_guardrail_failure_before_checkpoint() {
    let root = temp_run_dir("agent-removal-before-checkpoint");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "agent"
type = "llm.agent"
retry = { max_attempts = 2, backoff_ms = 0, timeout_secs = 15, on_indeterminate = "fail" }

[flow.params]
max_iterations = 4
max_tokens_total = 4096
prompt = "prompts/agent.j2"
guardrails = [{ name = "reject_remove_result", stage = "tool_output", kind = "regex_deny", tool = "remove_note", params = { pattern = ".+" } }]

[[flow.params.tools]]
kind = "fs.write"
name = "write_note"
path_prefix = "out/"

[[flow.params.tools]]
kind = "command"
name = "remove_note"
command = ["sh", "-c", "rm -f out/note.txt"]

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = []
network = []
commands = [{ bin = "sh", args = ["-c", "rm -f out/note.txt"], isolation = "trusted_host" }]
side_effects = "allowed"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest");
    std::fs::write(
        generator.join("prompts/agent.j2"),
        r#"Write the note and remove it.

FAKE_TOOL_SEQUENCE: [{"name":"write_note","args":{"path":"out/note.txt","content":"scratch"}},{"name":"remove_note","args":{}}]
FAKE_AGENT_FINAL:
done
"#,
    )
    .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("agent run should start");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(
        terminal.state,
        RunStatus::Failed,
        "guardrail must fail the attempt: {terminal:?}"
    );
    let run_dir = service.run_dir_for(&id).await.expect("run dir");
    let events =
        crate::summaries::read_merged_events_from_meta(&run_meta_dir(&run_dir)).expect("journal");
    let removal = events
        .iter()
        .position(|event| {
            event.get("t").and_then(Value::as_str) == Some("agent_file_changes")
                && event
                    .get("removed_files")
                    .and_then(Value::as_array)
                    .is_some_and(|paths| {
                        paths
                            .iter()
                            .any(|path| path.as_str() == Some("out/note.txt"))
                    })
        })
        .expect("removal must be a durable run event");
    let write = events
        .iter()
        .position(|event| {
            event.get("t").and_then(Value::as_str) == Some("agent_file_changes")
                && event
                    .get("written_files")
                    .and_then(Value::as_array)
                    .is_some_and(|paths| {
                        paths
                            .iter()
                            .any(|path| path.as_str() == Some("out/note.txt"))
                    })
        })
        .expect("successful fs.write must be a durable file-change event");
    assert!(
        write < removal,
        "write precedes the command removal: {events:?}"
    );
    let retry = events
        .iter()
        .position(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_retry")
                && event.get("node").and_then(Value::as_str) == Some("agent")
        })
        .expect("the failed attempt must retry");
    assert!(
        removal < retry,
        "the removal must be journaled before retry: {events:?}"
    );
    assert!(
        !events[removal + 1..retry]
            .iter()
            .any(|event| { event.get("t").and_then(Value::as_str) == Some("agent_checkpoint") }),
        "the first attempt must fail before its next agent checkpoint"
    );
    let state: Value = serde_json::from_slice(
        &std::fs::read(run_meta_dir(&run_dir).join("state.json")).expect("state file"),
    )
    .expect("state should decode");
    assert!(
        state
            .get("removed_files")
            .and_then(Value::as_array)
            .is_some_and(|files| files
                .iter()
                .any(|path| path.as_str() == Some("out/note.txt"))),
        "the removal must be folded into run state without waiting for a checkpoint: {state}"
    );
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

/// A file the agent removed and then wrote again is not a removal: the
/// write supersedes it, so the run's own record must not keep the path
/// and the rewritten file must still be a pinned output.
#[tokio::test]
async fn a_write_after_a_removal_supersedes_the_removal() {
    let root = temp_run_dir("agent-rewrote-removed-file");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "agent"
output = "agent_result"
type = "llm.agent"

[flow.params]
max_iterations = 6
max_tokens_total = 4096
prompt = "prompts/agent.j2"

[[flow.params.tools]]
kind = "fs.write"
name = "write_note"
path_prefix = "out/"

[[flow.params.tools]]
kind = "command"
name = "remove_note"
command = ["sh", "-c", "rm -f out/note.txt"]

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = []
network = []
commands = [{ bin = "sh", args = ["-c", "rm -f out/note.txt"], isolation = "trusted_host" }]
side_effects = "allowed"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest");
    // The agent writes the file, removes it, and writes it again: the
    // last write supersedes the removal, exactly as the agent's own
    // rule says.
    std::fs::write(
        generator.join("prompts/agent.j2"),
        r#"Write the note, remove it, then write it again.

FAKE_TOOL_SEQUENCE: [{"name":"write_note","args":{"path":"out/note.txt","content":"scratch"}},{"name":"remove_note","args":{}},{"name":"write_note","args":{"path":"out/note.txt","content":"scratch"}}]
FAKE_AGENT_FINAL:
done
"#,
    )
    .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("agent run should start");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(
        terminal.state,
        RunStatus::Succeeded,
        "the run must succeed: {terminal:?}"
    );
    let run_dir = service.run_dir_for(&id).await.expect("run dir");
    let state_path = run_meta_dir(&run_dir).join("state.json");
    // The persisted state follows the journal by one append, so the run
    // being terminal does not mean the state file already carries the
    // last events. Wait for the state that holds both halves of the
    // claim, then assert on it.
    let mut state: Value;
    let deadline = tokio::time::Instant::now() + REMOVAL_STATE_SYNC_BUDGET;
    loop {
        state = std::fs::read(&state_path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .unwrap_or(Value::Null);
        let pinned = state
            .get("latest_file_pins")
            .and_then(|value| value.get("out/note.txt"))
            .is_some();
        let removed = state
            .get("removed_files")
            .and_then(Value::as_array)
            .is_some_and(|removals| {
                removals
                    .iter()
                    .any(|removal| removal.as_str() == Some("out/note.txt"))
            });
        if (pinned && !removed) || tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        state
            .get("latest_file_pins")
            .and_then(|value| value.get("out/note.txt"))
            .is_some(),
        "the file the agent wrote again is a pinned output: {state:?}"
    );
    let removals: Vec<String> = state
        .get("removed_files")
        .and_then(Value::as_array)
        .map(|removals| {
            removals
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    assert!(
        removals.is_empty(),
        "a write supersedes the removal the agent made earlier: {state:?}"
    );
    // The premise: the agent really removed the file between the two
    // writes, so the record had a removal to supersede.
    let events =
        crate::summaries::read_merged_events_from_meta(&run_meta_dir(&run_dir)).expect("journal");
    assert_the_agent_wrote_and_removed_the_note(&events);
    let finished = events
        .iter()
        .find(|event| {
            event.get("t").and_then(Value::as_str) == Some("step_finished")
                && event.get("node").and_then(Value::as_str) == Some("agent")
        })
        .expect("the agent step must finish");
    let files = finished
        .get("files")
        .and_then(Value::as_array)
        .expect("the agent step must journal its files");
    assert_eq!(
        files.len(),
        1,
        "the step reports each written path once: {files:?}"
    );
    assert_eq!(
        files[0].get("path").and_then(Value::as_str),
        Some("out/note.txt"),
        "the journal records the path written twice exactly once"
    );
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn resume_does_not_restore_updated_file_inputs() {
    // E06: a completed step may legitimately update a file input; the
    // resume must not overwrite it with the original upload bytes.
    let root = temp_run_dir("resume-file-input");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator dir");
    std::fs::write(
            generator.join(contract::MANIFEST_FILE),
            r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "update"
type = "command"

[flow.params]
command = ["sh", "-c", "echo updated > files/note/note.txt; printf '%s' '{\"status\":\"success\",\"output\":null,\"files\":[\"files/note/note.txt\"],\"findings\":[]}'"]
result = "structured"

[[flow]]
id = "ask"
type = "ask_user"
needs = ["update"]

[flow.params]
content = "Continue?"
options = ["yes"]

[permissions]
fs_write = []
network = []
side_effects_scope = "invocation"
fs_read = ["workspace"]
side_effects = "allowed"
commands = [{ bin = "sh", args = ["-c", "echo updated > files/note/note.txt; printf '%s' '{\"status\":\"success\",\"output\":null,\"files\":[\"files/note/note.txt\"],\"findings\":[]}'"], purpose = "update input", isolation = "trusted_host" }]


[permissions.containers]
enabled = false
[[inputs.stages]]
id = "basic"

[[inputs.stages.fields]]
id = "note"
required = true
type = "file""#,
        )
        .expect("generator manifest");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::from([(
                "note".into(),
                json!({ "name": "note.txt", "text": "original" }),
            )]),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let waiting = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
    let question = waiting.question.expect("question");
    let run_dir = service.run_dir_for(&id).await.expect("run dir");
    assert_eq!(
        std::fs::read_to_string(run_workspace_dir(&run_dir).join("files/note/note.txt"))
            .expect("input should exist"),
        "updated\n"
    );
    service
        .answer(
            id.clone(),
            question.id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("yes"))]),
            },
        )
        .await
        .expect("answer");
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(terminal.state, RunStatus::Succeeded);
    assert_eq!(
        std::fs::read_to_string(run_workspace_dir(&run_dir).join("files/note/note.txt"))
            .expect("input should survive resume"),
        "updated\n",
        "resume must not roll the input back to the upload bytes"
    );
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn agent_unanswered_question_id_survives_restart() {
    // E08: restarting while an agent AskUser question is pending must
    // re-issue the stored call with the same question identity, without
    // depending on the model regenerating an identical call.
    let root = temp_run_dir("agent-ask-restart");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "agent"
output = "agent_result"
type = "llm.agent"

[flow.params]
max_iterations = 3
max_tokens_total = 4096
prompt = "prompts/agent.j2"

[[flow.params.tools]]
kind = "ask_user"
name = "ask_mode"

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest");
    std::fs::write(
            generator.join("prompts/agent.j2"),
            r#"Ask once, then finish.

FAKE_TOOL_SEQUENCE: [{"name":"ask_mode","args":{"question":"Choose mode","options":["brief","detailed"]}}]
FAKE_AGENT_FINAL:
done
"#,
        )
        .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("agent run should start");
    let first = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
    let question_id = first.question.expect("pending question").id;
    drop(service);
    // Rehydrate the same store; the pending call is re-issued verbatim.
    let restored = loop {
        match try_service(vec![root.clone()], runs.clone()) {
            Ok(service) => break service,
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
        }
    };
    let second = wait_for_snapshot(&restored, &id, RunStatus::Waiting).await;
    assert_eq!(
        second
            .question
            .as_ref()
            .map(|question| question.id.as_str()),
        Some(question_id.as_str()),
        "the restarted run must present the same question identity"
    );
    restored
        .answer(
            id.clone(),
            question_id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("brief"))]),
            },
        )
        .await
        .expect("answer after restart");
    let terminal = wait_for_terminal_snapshot(&restored, &id).await;
    assert_eq!(terminal.state, RunStatus::Succeeded);
    drop(restored);
    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[tokio::test]
async fn priority_preempts_in_order_and_refuses_indeterminate_command_replay() {
    let root = temp_run_dir("priority-preemption");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator dir should be created");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "nap"
type = "command"

[flow.params]
command = ["sleep", "60"]

[permissions]
fs_read = []
network = []
side_effects_scope = "invocation"
fs_write = ["workspace"]
side_effects = "allowed"

[[permissions.commands]]
bin = "sleep"
args = ["60"]
purpose = "priority scheduling test"
isolation = "trusted_host"


[permissions.containers]
enabled = false
[runtime]
command_timeout_seconds = 300"#,
    )
    .expect("generator manifest should be written");
    let service = LocalService::with_generator_roots_policy_and_store_mode(
        vec![root.clone()],
        runs.clone(),
        None,
        1,
        DEFAULT_MAX_TRACKED_RUNS,
        RunStoreMode::Exclusive,
        ServiceDeploymentPolicy {
            preemption_mode: policy::PreemptionMode::Interrupt,
            preemption_queue_position: policy::PreemptionQueuePosition::Tail,
            ..ServiceDeploymentPolicy::default()
        },
    )
    .expect("service should initialize");
    let start_prioritized = async |service: &LocalService, priority: i32| {
        service
            .start_run(StartRun {
                generator_id: "generator".into(),
                inputs: BTreeMap::new(),
                priority: Some(priority),
                ..Default::default()
            })
            .await
            .expect("prioritized run should start")
    };
    let running = start_prioritized(&service, 0).await;
    assert_eq!(
        wait_for_snapshot(&service, &running, RunStatus::Running)
            .await
            .state,
        RunStatus::Running
    );
    let queued_equal = start_prioritized(&service, 0).await;
    assert_eq!(
        wait_for_snapshot(&service, &queued_equal, RunStatus::Queued)
            .await
            .state,
        RunStatus::Queued
    );
    // A higher-priority arrival preempts the running run instead of
    // waiting behind it.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !read_journal_string(&service, running.clone())
            .await
            .contains("operation_started")
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("command must have started before preemption");
    let urgent = start_prioritized(&service, 5).await;
    assert_eq!(
        wait_for_snapshot(&service, &urgent, RunStatus::Running)
            .await
            .state,
        RunStatus::Running
    );
    // The durable fail-closed Started operation is rejected at re-entry
    // before the preempted run can wait as a queue member.
    assert_eq!(
        wait_for_snapshot(&service, &running, RunStatus::Failed)
            .await
            .state,
        RunStatus::Failed
    );
    let snapshot = service
        .snapshot(queued_equal.clone())
        .await
        .expect("queued snapshot should load");
    assert_eq!(snapshot.queue_position, Some(1));
    let snapshot = service
        .snapshot(running.clone())
        .await
        .expect("preempted snapshot should load");
    assert_eq!(snapshot.state, RunStatus::Failed);
    assert_eq!(snapshot.queue_position, None);
    // The preempted writer must have exited before the requeue append:
    // seqs stay unique and monotonic across the handoff.
    let journal = read_journal_string(&service, running.clone()).await;
    let journal_events: Vec<Value> = journal
        .lines()
        .map(|line| serde_json::from_str(line).expect("journal event should be JSON"))
        .collect();
    assert_eq!(
        journal_events
            .iter()
            .filter(|event| event["t"] == "operation_started")
            .count(),
        1,
        "the interrupted command must not be replayed"
    );
    let refusal = journal_events
        .iter()
        .find(|event| event["t"] == "run_error")
        .expect("re-entry refusal must be journaled");
    assert_eq!(
        refusal["error"],
        "run ownership re-entry refused; journal retained"
    );
    assert_eq!(
        journal_events
            .iter()
            .filter(|event| event["t"] == "operation_finished")
            .count(),
        0,
        "the interrupted operation must remain unresolved"
    );
    assert!(
        engine::RunState::fold_values(&journal_events)
            .unwrap()
            .ensure_no_inflight_operations()
            .is_err(),
        "the Started operation must continue blocking replay"
    );
    let seqs: Vec<u64> = journal
        .lines()
        .map(|line| {
            serde_json::from_str::<Value>(line)
                .expect("journal line should be JSON")
                .get("seq")
                .and_then(Value::as_u64)
                .expect("event should carry seq")
        })
        .collect();
    assert!(!seqs.is_empty());
    let mut deduped = seqs.clone();
    deduped.sort_unstable();
    deduped.dedup();
    assert_eq!(
        deduped.len(),
        seqs.len(),
        "preempted journal seqs must be unique across the writer handoff"
    );
    assert!(
        seqs.windows(2).all(|pair| pair[0] < pair[1]),
        "preempted journal seqs must stay monotonic"
    );
    // Finishing the urgent run resumes equals in FIFO order.
    service
        .cancel(urgent.clone())
        .await
        .expect("urgent run should cancel");
    assert_eq!(
        wait_for_snapshot(&service, &queued_equal, RunStatus::Running)
            .await
            .state,
        RunStatus::Running
    );
    service
        .cancel(queued_equal.clone())
        .await
        .expect("queued run should cancel");
    assert_eq!(
        wait_for_snapshot(&service, &running, RunStatus::Failed)
            .await
            .state,
        RunStatus::Failed
    );
    let final_events: Vec<Value> = read_journal_string(&service, running.clone())
        .await
        .lines()
        .map(|line| serde_json::from_str(line).expect("journal event should be JSON"))
        .collect();
    assert_eq!(
        final_events
            .iter()
            .filter(|event| event["t"] == "operation_started")
            .count(),
        1,
        "an external command must never be blindly replayed after preemption"
    );
    assert!(
        engine::RunState::fold_values(&final_events)
            .unwrap()
            .ensure_no_inflight_operations()
            .is_err(),
        "the external command must remain unresolved after preemption"
    );
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn await_node_joins_sibling_runs() {
    let root = temp_run_dir("await-join");
    let _ = std::fs::remove_dir_all(&root);
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let runs = root.join("runs");
    let service = LocalService::with_generator_roots_policy_and_store_mode(
        vec![root.clone(), generators],
        runs.clone(),
        None,
        8,
        DEFAULT_MAX_TRACKED_RUNS,
        RunStoreMode::Exclusive,
        ServiceDeploymentPolicy::default(),
    )
    .expect("service should initialize");
    let child = start_ask_user_and_answer(&service, "brief").await;
    assert_eq!(
        wait_for_terminal_snapshot(&service, &child).await.state,
        RunStatus::Succeeded
    );
    let waiter_root = root.join("waiter");
    std::fs::create_dir_all(&waiter_root).expect("waiter dir should be created");
    std::fs::write(
        waiter_root.join(contract::MANIFEST_FILE),
        format!(
            r#"
[generator]
id = "waiter"
name = "Waiter"
version = "0.1.0"

[[flow]]
id = "join_children"
type = "await"

[flow.params]
runs = ["{child}"]
timeout_secs = 30

[[flow]]
id = "done"
type = "write"
needs = ["join_children"]
artifact = {{ label = "Done", required = true }}

[flow.params]
content = "joined"
output_file = "done.txt"

[permissions]
fs_read = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
        ),
    )
    .expect("waiter manifest should be written");
    let waiter = service
        .start_run(StartRun {
            generator_id: "waiter".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("waiter run should start");
    let snapshot = wait_for_terminal_snapshot(&service, &waiter).await;
    assert_eq!(snapshot.state, RunStatus::Succeeded);
    let unknown_root = root.join("waiter-unknown");
    std::fs::create_dir_all(&unknown_root).expect("waiter dir should be created");
    std::fs::write(
        unknown_root.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "waiter-unknown"
name = "Waiter Unknown"
version = "0.1.0"

[[flow]]
id = "join_missing"
type = "await"

[flow.params]
runs = ["does-not-exist"]

[permissions]
fs_read = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("waiter manifest should be written");
    let unknown = service
        .start_run(StartRun {
            generator_id: "waiter-unknown".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("waiter run should start");
    assert_eq!(
        wait_for_terminal_snapshot(&service, &unknown).await.state,
        RunStatus::Failed
    );
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn delete_run_removes_terminal_runs_and_rejects_active_ones() {
    let runs = temp_run_dir("delete-run");
    let _ = std::fs::remove_dir_all(&runs);
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let service = test_service(vec![generators], runs.clone());
    let finished = start_ask_user_and_answer(&service, "brief").await;
    assert_eq!(
        wait_for_terminal_snapshot(&service, &finished).await.state,
        RunStatus::Succeeded
    );
    let waiting = service
        .start_run(StartRun {
            generator_id: "side-effect-confirm".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("confirming run should start");
    assert_eq!(
        wait_for_snapshot(&service, &waiting, RunStatus::Confirming)
            .await
            .state,
        RunStatus::Confirming
    );
    let conflict = service
        .delete_run(&waiting)
        .await
        .expect_err("active runs must not be deletable");
    assert!(conflict.to_string().contains("still active"));
    service
        .delete_run(&finished)
        .await
        .expect("terminal runs should be deletable");
    assert!(!runs.join(&finished).exists());
    assert!(runs.join(&waiting).exists());
    let missing = service
        .delete_run(&finished)
        .await
        .expect_err("repeated deletes must report not-found");
    assert!(missing.to_string().contains("was not found"));
    let _ = std::fs::remove_dir_all(&runs);
}

#[tokio::test]
async fn run_bundle_contains_snapshot_journal_and_artifacts() {
    let runs = temp_run_dir("run-bundle");
    let _ = std::fs::remove_dir_all(&runs);
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let service = test_service(vec![generators], runs.clone());
    let id = start_ask_user_and_answer(&service, "brief").await;
    assert_eq!(
        wait_for_terminal_snapshot(&service, &id).await.state,
        RunStatus::Succeeded
    );
    let parts = service
        .run_bundle_parts(&id, &ArtifactZipLimits::default())
        .await
        .expect("bundle parts should assemble");
    let mut bundle = Vec::new();
    write_run_bundle_stream_with_limits(&parts, &mut bundle, &ArtifactZipLimits::default())
        .expect("bundle should write");
    let mut archive =
        zip::ZipArchive::new(std::io::Cursor::new(bundle)).expect("bundle should be a valid zip");
    let mut names = archive
        .file_names()
        .map(|name| {
            name.expect("generated bundle entry name should be valid")
                .into_owned()
        })
        .collect::<Vec<_>>();
    names.sort();
    assert!(names.contains(&"snapshot.json".to_string()), "{names:?}");
    assert!(names.contains(&"inputs.json".to_string()), "{names:?}");
    assert!(names.contains(&"journal.jsonl".to_string()), "{names:?}");
    assert!(names.contains(&"outputs.json".to_string()), "{names:?}");
    assert!(
        names.contains(&"artifacts/answer.txt".to_string()),
        "{names:?}"
    );
    assert_eq!(
        archive
            .by_name("snapshot.json")
            .expect("snapshot entry")
            .unix_mode()
            .expect("snapshot permissions")
            & 0o777,
        0o644
    );
    assert_eq!(
        archive
            .by_name("artifacts/answer.txt")
            .expect("artifact entry")
            .unix_mode()
            .expect("artifact permissions")
            & 0o777,
        0o644
    );
    let _ = std::fs::remove_dir_all(&runs);
}

#[tokio::test]
async fn api_answers_complete_run_without_interaction() {
    // Admission-time answers keyed by bare node id are never honored
    // (question ids bind the full resolved content, E08f), so this
    // covers the interactive path: the run waits, the returned prompt
    // id is answered, and the run completes with the answered artifact.
    let runs = temp_run_dir("preprovisioned-answers");
    let _ = std::fs::remove_dir_all(&runs);
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let service = test_service(vec![generators], runs.clone());
    let id = start_ask_user_and_answer(&service, "brief").await;
    let snapshot = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(snapshot.state, RunStatus::Succeeded);
    assert!(snapshot.question.is_none());
    let workspace = run_workspace_dir(&runs.join(&id));
    assert!(
        std::fs::read_to_string(workspace.join("answer.txt"))
            .expect("answer artifact should exist")
            .contains("mode=brief")
    );
    let _ = std::fs::remove_dir_all(&runs);
}

#[tokio::test]
async fn digest_bound_confirmation_authorizes_the_exact_operation() {
    let runs = temp_run_dir("preprovisioned-confirmations");
    let _ = std::fs::remove_dir_all(&runs);
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let service = test_service(vec![generators], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "side-effect-confirm".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("run should start");
    // Only the digest-bound confirmation journaled for this exact
    // operation authorizes it.
    let snapshot = wait_for_snapshot(&service, &id, RunStatus::Confirming).await;
    let confirm = snapshot.confirm.expect("run should request confirmation");
    assert!(
        confirm.id.starts_with("effect:command:"),
        "confirmation must bind the operation digest"
    );
    service
        .confirm(
            id.clone(),
            confirm.id.clone(),
            ConfirmDecision {
                decision: ConfirmationDecision::Approve,
            },
        )
        .await
        .expect("confirmation should resume run");
    let snapshot = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(snapshot.state, RunStatus::Succeeded);
    assert!(snapshot.confirm.is_none());
    let journal = read_journal_string(&service, id).await;
    assert!(
        journal
            .lines()
            .any(|line| line.contains("\"t\":\"side_effect\"")
                && line.contains("\"node\":\"effect\"")
                && line.contains("\"decision\":\"approved_by_user\"")
                && !line.contains("approved_by_bulk")),
        "approved side effect must execute"
    );
    let _ = std::fs::remove_dir_all(&runs);
}

#[cfg(unix)]
#[tokio::test]
async fn foreach_questions_and_confirmations_are_scoped_per_iteration() {
    let root = temp_run_dir("foreach-interactions");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator directory should be created");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "foreach-interactions"
name = "Foreach Interactions"
version = "0.1.0"

[[inputs.stages]]
id = "basic"

[[inputs.stages.fields]]
id = "items"
type = "list"
item_type = "string"
required = true
min_items = 1

[[flow]]
id = "each"
type = "foreach"

[flow.params]
items = "inputs.items"
subflow = "item"
max_iterations = 10
parallel = 1

[[flow]]
id = "done"
type = "write"
artifact = { label = "Done", required = true }

[flow.params]
output_file = "done.txt"
content = "done"

[[blocks.item]]
id = "ask"
type = "ask_user"

[blocks.item.params]
content = "Approve {{ item }}"
options = ["yes"]

[[blocks.item]]
id = "effect"
type = "command"

[blocks.item.params]
command = ["echo", "{{ item }}"]

[permissions]
fs_read = []
network = []
side_effects_scope = "invocation"
fs_write = ["workspace"]
side_effects = "confirm"

[[permissions.commands]]
bin = "echo"
args = ["*"]
purpose = "record each confirmed iteration"
isolation = "trusted_host"

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest should be written");
    let service = test_service(vec![root.clone()], runs);
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::from([("items".into(), json!(["alpha", "beta"]))]),
            ..Default::default()
        })
        .await
        .expect("foreach run should start");

    // Per-iteration question ids stay distinct: same node, different
    // resolved content per item, so no iteration can consume another's
    // answer (E08f).
    let mut asked = Vec::new();
    for (index, item) in ["alpha", "beta"].into_iter().enumerate() {
        let snapshot = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
        let question = snapshot.question.expect("iteration should ask a question");
        // Question ids scope the iteration AND bind the resolved
        // content (E08f): the bare node id is never honored.
        assert!(
            question
                .id
                .starts_with(&format!("each[{index}]/ask:ask_user:")),
            "iteration question id must scope the iteration and bind content, got `{}`",
            question.id
        );
        asked.push(question.id.clone());
        service
            .answer(
                id.clone(),
                question.id,
                AnswerPayload {
                    values: BTreeMap::from([("answer".into(), json!("yes"))]),
                },
            )
            .await
            .expect("iteration answer should resume the run");

        let snapshot = wait_for_snapshot(&service, &id, RunStatus::Confirming).await;
        let confirm = snapshot
            .confirm
            .expect("iteration should request side-effect confirmation");
        assert!(
            confirm
                .id
                .starts_with(&format!("each[{index}]/effect:command:")),
            "confirm id must bind the operation digest, got `{}`",
            confirm.id
        );
        assert_eq!(confirm.target, format!("echo {item}"));
        assert!(
            !confirm.operation_digest.is_empty(),
            "confirm must carry the operation digest"
        );
        service
            .confirm(
                id.clone(),
                confirm.id,
                ConfirmDecision {
                    decision: ConfirmationDecision::Approve,
                },
            )
            .await
            .expect("iteration confirmation should resume the run");
    }

    asked.sort();
    asked.dedup();
    assert_eq!(
        asked.len(),
        2,
        "each iteration must ask a distinct content-bound question"
    );
    let snapshot = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(snapshot.state, RunStatus::Succeeded);
    let journal = read_journal_string(&service, id).await;
    for index in 0..2 {
        let node = format!("\"node\":\"each[{index}]/effect\"");
        assert_eq!(
            journal
                .lines()
                .filter(|line| {
                    line.contains("\"t\":\"side_effect\"")
                        && line.contains(&node)
                        && line.contains("\"decision\":\"approved_by_user\"")
                })
                .count(),
            1,
            "each iteration side effect must be approved exactly once"
        );
    }
}

#[tokio::test]
async fn nested_foreach_restores_parent_item_and_addresses_every_iteration() {
    let root = temp_run_dir("nested-foreach");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator directory should be created");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "nested-foreach"
name = "Nested Foreach"
version = "0.1.0"

[permissions]
fs_read = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]


[permissions.containers]
enabled = false
[[inputs.stages]]
id = "basic"

[[inputs.stages.fields]]
id = "outer"
type = "list"
item_type = "string"
required = true
min_items = 1

[[inputs.stages.fields]]
id = "inner"
type = "list"
item_type = "string"
required = true
min_items = 1

[[flow]]
id = "outer"
type = "foreach"

[flow.params]
items = "inputs.outer"
subflow = "outer_body"
max_iterations = 4
parallel = 1

[[blocks.outer_body]]
id = "inner"
type = "foreach"

[blocks.outer_body.params]
items = "inputs.inner"
subflow = "inner_body"
parallel = 1
max_iterations = 4

[[blocks.outer_body]]
id = "write_outer"
type = "write"

[blocks.outer_body.params]
output_file = "outer-{{ item }}.txt"
content = "{{ item }}"

[[blocks.inner_body]]
id = "write_inner"
type = "write"

[blocks.inner_body.params]
output_file = "inner-{{ item }}.txt"
content = "{{ item }}""#,
    )
    .expect("generator manifest should be written");
    let service = test_service(vec![root], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::from([
                ("outer".into(), json!(["a", "b"])),
                ("inner".into(), json!(["x", "y"])),
            ]),
            ..Default::default()
        })
        .await
        .expect("nested foreach run should start");
    let snapshot = wait_for_snapshot(&service, &id, RunStatus::Succeeded).await;
    assert_eq!(snapshot.state, RunStatus::Succeeded);
    let workspace = run_workspace_dir(&runs.join(&id));
    assert_eq!(
        std::fs::read_to_string(workspace.join("outer-a.txt")).unwrap(),
        "a"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("outer-b.txt")).unwrap(),
        "b"
    );
    let journal = std::fs::read_to_string(run_meta_dir(&runs.join(&id)).join("journal.jsonl"))
        .expect("journal should be readable");
    assert!(journal.contains("outer[0]/inner[0]/write_inner"));
    assert!(journal.contains("outer[1]/inner[1]/write_inner"));
}

#[tokio::test]
async fn run_labels_and_audit_raise_are_admitted_and_journaled() {
    let runs = temp_run_dir("run-labels");
    let _ = std::fs::remove_dir_all(&runs);
    let generators = runs.join("generators");
    write_generator_package(&generators, "labeled-gen");
    let service = test_service(vec![generators], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "labeled-gen".into(),
            inputs: BTreeMap::from([("name".into(), json!("test"))]),
            labels: BTreeMap::from([("owner".into(), "team-a".into())]),
            audit_level: Some(policy::AuditLevel::Standard),
            ..Default::default()
        })
        .await
        .expect("labeled run should start");
    let snapshot = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(
        snapshot.labels.get("owner").map(String::as_str),
        Some("team-a"),
        "labels are returned with the run"
    );
    let journal = std::fs::read_to_string(
        run_meta_dir(&service.run_dir_for(&id).await.unwrap()).join("journal.jsonl"),
    )
    .expect("journal should read");
    assert!(
        journal.contains("\"audit_raise\":\"standard\""),
        "the requested audit raise is journaled: {journal}"
    );
    let _ = std::fs::remove_dir_all(&runs);
}

#[tokio::test]
async fn rehydrate_restores_accepted_answers_from_journal() {
    let root = temp_run_dir("hitl-rehydrate");
    let _ = std::fs::remove_dir_all(&root);
    let run_id = format!("synth-{}", uuid::Uuid::now_v7());
    let record = synthetic_hitl_record(&root, &run_id);
    let question = synthetic_question();
    write_run_event(
        &record,
        "run_waiting",
        json!({ "question_id": "q1", "question": question }),
    )
    .expect("waiting event should append");
    let runs_dir = root.join("runs");
    let pending = rehydrate_runs(
        &runs_dir,
        DEFAULT_MAX_TRACKED_RUNS,
        policy::DEFAULT_MAX_DIRECTORY_SCAN_ENTRIES,
        policy::LIVE_EVENT_CHANNEL_CAPACITY,
    )
    .expect("rehydrate should succeed");
    let waiting = pending.get(&run_id).expect("run should rehydrate");
    assert_eq!(waiting.state, RunStatus::Waiting);
    assert!(waiting.answers.is_empty());
    write_run_event(
        &record,
        "user_answered",
        json!({ "question_id": "q1", "values": { "answer": "brief" } }),
    )
    .expect("answer event should append");
    let pending = rehydrate_runs(
        &runs_dir,
        DEFAULT_MAX_TRACKED_RUNS,
        policy::DEFAULT_MAX_DIRECTORY_SCAN_ENTRIES,
        policy::LIVE_EVENT_CHANNEL_CAPACITY,
    )
    .expect("rehydrate should succeed");
    let queued = pending.get(&run_id).expect("run should rehydrate");
    assert_eq!(queued.state, RunStatus::Queued);
    assert_eq!(
        queued.answers.get("q1"),
        Some(&json!({ "answer": "brief" })),
        "accepted answer must survive a restart before the engine consumes it"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn rehydrated_live_events_use_the_configured_channel_capacity() {
    let root = temp_run_dir("rehydrate-event-capacity");
    let _guard = TempGuard(root.clone());
    let run_id = format!("synth-{}", uuid::Uuid::now_v7());
    drop(synthetic_hitl_record(&root, &run_id));
    let runs_dir = root.join("runs");
    // Both capacities are powers of two, so tokio's internal rounding cannot
    // hide an off-by-one in the lag probe below.
    let configured = policy::MIN_LIVE_EVENT_CHANNEL_CAPACITY * 2;
    let events = crate::summaries::read_journal_events(&runs_dir.join(&run_id))
        .expect("synthetic journal should be readable");
    let event = api::RunEvent::from_flat(&events[0]).expect("journal event should parse");
    let assert_capacity = |record: &crate::types::RunRecord, capacity: usize| {
        let mut receiver = record.events.subscribe();
        for _ in 0..=capacity {
            record.events.send(event.clone()).expect("receiver is live");
        }
        assert!(
            matches!(
                receiver.try_recv(),
                Err(tokio::sync::broadcast::error::TryRecvError::Lagged(1))
            ),
            "capacity {capacity} must overflow by exactly one message"
        );
        for _ in 0..capacity {
            assert!(
                receiver.try_recv().is_ok(),
                "capacity {capacity} messages must be retained"
            );
        }
        assert!(matches!(
            receiver.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
    };
    let recovered = rehydrate_runs(
        &runs_dir,
        DEFAULT_MAX_TRACKED_RUNS,
        policy::DEFAULT_MAX_DIRECTORY_SCAN_ENTRIES,
        configured,
    )
    .expect("rehydrate should succeed");
    assert_capacity(&recovered[&run_id], configured);

    let default = rehydrate_runs(
        &runs_dir,
        DEFAULT_MAX_TRACKED_RUNS,
        policy::DEFAULT_MAX_DIRECTORY_SCAN_ENTRIES,
        policy::LIVE_EVENT_CHANNEL_CAPACITY,
    )
    .expect("rehydrate should succeed");
    assert_capacity(&default[&run_id], policy::LIVE_EVENT_CHANNEL_CAPACITY);
}

#[tokio::test]
async fn mcp_url_bundle_excludes_live_private_question_and_state() {
    use std::io::Read as _;

    let root = temp_run_dir("mcp-url-bundle");
    let id = uuid::Uuid::now_v7().to_string();
    let record = synthetic_hitl_record(&root, &id);
    let meta = run_meta_dir(&record.run_dir);
    let path = meta.join("journal.jsonl");
    let private = meta.join("mcp-url/pending.json");
    let journal = engine::JournalWriter::create(&path, &id, false, None).unwrap();
    let request = json!({"method":"elicitation/create","params":{
        "mode":"url", "message":"synthetic-bundle-message",
        "url":"https://example.test/?token=synthetic-bundle-url",
    }});
    let elicitation = engine::McpElicitation::new(
        "server/tool",
        &[(&"synthetic-bundle-binding".into(), &request)],
    )
    .unwrap();
    journal
        .mcp_input_pending(
            json!({"pending_key":"test-pending","node":"ask"}),
            &elicitation,
            Some("synthetic-bundle-state".into()),
        )
        .unwrap();
    journal
        .event(
            "run_waiting",
            json!({"node":"ask", "question_id":elicitation.question.id,
        "question":engine::journal_question(&elicitation.question)}),
        )
        .unwrap();
    drop(journal);

    let service = test_service(vec![], root.join("runs"));
    let question = service
        .snapshot(id.clone())
        .await
        .unwrap()
        .question
        .unwrap();
    assert!(
        question.mcp_urls.unwrap()[0]
            .url
            .contains("synthetic-bundle-url")
    );
    assert!(private.exists());
    let limits = ArtifactZipLimits::default();
    let parts = service.run_bundle_parts(&id, &limits).await.unwrap();
    let mut bundle = Vec::new();
    write_run_bundle_stream_with_limits(&parts, &mut bundle, &limits).unwrap();
    let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bundle)).unwrap();
    for entry in 0..archive.len() {
        let mut file = archive.by_index(entry).unwrap();
        assert!(!file.name().unwrap().contains("mcp-url/"));
        let mut content = String::new();
        file.read_to_string(&mut content).unwrap();
        assert!(!content.contains("synthetic-bundle-"));
        if file.name().unwrap() == "snapshot.json" {
            assert!(content.contains(&elicitation.question.id));
        }
    }
    // Cancellation must clear an unanswered private interaction too.
    write_run_event(
        &record,
        "run_canceled",
        json!({"reason":model::FailureDetail::new(
        model::FailureCode::Canceled, "test canceled") }),
    )
    .unwrap();
    assert!(!private.exists());
    drop(service);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn mcp_form_bundle_excludes_private_prompt_and_schema() {
    use std::io::Read as _;

    let root = temp_run_dir("mcp-form-private-bundle");
    let id = uuid::Uuid::now_v7().to_string();
    let record = synthetic_hitl_record(&root, &id);
    let meta = run_meta_dir(&record.run_dir);
    let path = meta.join("journal.jsonl");
    let private = meta.join("mcp-url/pending.json");
    let prompt = "synthetic-private-form-prompt";
    let schema = "synthetic-private-form-schema";
    let request = json!({"method":"elicitation/create","params":{
        "message":prompt,
        "requestedSchema":{"type":"object","description":schema},
    }});
    let elicitation =
        engine::McpElicitation::new("server/tool", &[(&"private-form-binding".into(), &request)])
            .unwrap();
    let journal = engine::JournalWriter::create(&path, &id, false, None).unwrap();
    journal
        .mcp_input_pending(
            json!({"pending_key":"private-form-pending","node":"ask"}),
            &elicitation,
            Some("synthetic-private-form-state".into()),
        )
        .unwrap();
    journal
        .event(
            "run_waiting",
            json!({
                "node":"ask",
                "question_id":elicitation.question.id,
                "question":engine::journal_question(&elicitation.question),
            }),
        )
        .unwrap();
    drop(journal);

    let journal_bytes = std::fs::read_to_string(&path).unwrap();
    let state_bytes = std::fs::read_to_string(meta.join("state.json")).unwrap();
    for public in [&journal_bytes, &state_bytes] {
        assert!(!public.contains(prompt));
        assert!(!public.contains(schema));
        assert!(!public.contains("synthetic-private-form-state"));
    }
    assert!(private.exists());

    let service = test_service(vec![], root.join("runs"));
    let question = service
        .snapshot(id.clone())
        .await
        .unwrap()
        .question
        .unwrap();
    assert_eq!(question.fields[0].label.as_deref(), Some(prompt));
    assert_eq!(
        question.fields[0].schema.as_ref().unwrap()["description"],
        schema
    );
    let limits = ArtifactZipLimits::default();
    let parts = service.run_bundle_parts(&id, &limits).await.unwrap();
    let mut bundle = Vec::new();
    write_run_bundle_stream_with_limits(&parts, &mut bundle, &limits).unwrap();
    let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bundle)).unwrap();
    for entry in 0..archive.len() {
        let mut file = archive.by_index(entry).unwrap();
        assert!(!file.name().unwrap().contains("mcp-url/"));
        let mut content = String::new();
        file.read_to_string(&mut content).unwrap();
        assert!(!content.contains(prompt));
        assert!(!content.contains(schema));
        assert!(!content.contains("synthetic-private-form-state"));
    }
    write_run_event(
        &record,
        "run_canceled",
        json!({"reason":model::FailureDetail::new(
        model::FailureCode::Canceled, "test canceled") }),
    )
    .unwrap();
    assert!(!private.exists());
    drop(service);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn mcp_url_mixed_answer_is_private_and_exact_retries_survive_restart() {
    let target = "https://example.test/external?token=synthetic-same-round";
    let root = temp_run_dir("mcp-mixed-answer");
    let id = uuid::Uuid::now_v7().to_string();
    let record = synthetic_hitl_record(&root, &id);
    let meta = run_meta_dir(&record.run_dir);
    let path = meta.join("journal.jsonl");
    let journal = engine::JournalWriter::create(&path, &id, false, None).unwrap();
    let url = json!({"method":"elicitation/create","params":{"mode":"url","message":"Consent","url":target}});
    let form = json!({"method":"elicitation/create","params":{"requestedSchema":{"type":"object", "required":["chosen"],
        "properties":{"chosen":{"const":target}}}}});
    let elicitation = engine::McpElicitation::new(
        "server/tool",
        &[(&"url".into(), &url), (&"form".into(), &form)],
    )
    .unwrap();
    let qid = elicitation.question.id.clone();
    journal
        .mcp_input_pending(
            json!({"pending_key":"pending", "node":"ask"}),
            &elicitation,
            None,
        )
        .unwrap();
    drop(journal);
    let runs_dir = root.join("runs");
    let service = test_service(vec![], runs_dir.clone());
    let question = service
        .snapshot(id.clone())
        .await
        .unwrap()
        .question
        .unwrap();
    assert_eq!(question.mcp_urls.unwrap()[0].url, target);
    assert_eq!(
        question.fields[0].schema.as_ref().unwrap()["properties"]["chosen"]["const"],
        target
    );
    let payload = |chosen: &str| AnswerPayload {
        values: BTreeMap::from([
            ("response_0".into(), json!("accept")),
            ("response_1".into(), json!({"chosen":chosen})),
        ]),
    };
    let error = service
        .answer(id.clone(), qid.clone(), payload("not the required value"))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("invalid private MCP interaction answer")
    );
    assert!(!error.to_string().contains(target));

    // Hold dispatch while inspecting the accepted event and replay state.
    let _lease = crate::run_dirs::try_lock_run_execution(&record.run_dir)
        .unwrap()
        .unwrap();
    let mut events = service.inner.runs.read().await[&id].events.subscribe();
    let answering = tokio::spawn({
        let (service, id, qid, payload) =
            (service.clone(), id.clone(), qid.clone(), payload(target));
        async move { service.answer(id, qid, payload).await }
    });
    let event = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event.kind, "user_answered");
    assert!(!serde_json::to_string(&event).unwrap().contains(target));
    let state = engine::RunState::fold_journal(&path).unwrap();
    for file in [&path, &meta.join("state.json")] {
        assert!(!std::fs::read_to_string(file).unwrap().contains(target));
    }
    assert_eq!(state.answers[&qid]["response_1"]["chosen"], "[redacted]");
    let resumed = engine::mcp_resume_input(
        &state,
        "pending",
        &state.mcp_pending["pending"],
        &qid,
        &state.answers,
        &meta,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        resumed.input_responses.unwrap()["form"]["content"],
        json!({"chosen":target})
    );
    service
        .answer(id.clone(), qid.clone(), payload(target))
        .await
        .unwrap();
    assert!(matches!(
        service
            .answer(id.clone(), qid.clone(), payload("[redacted]"))
            .await,
        Err(api::ApiError::Conflict { .. })
    ));

    let journal = engine::JournalWriter::create(&path, &id, false, None).unwrap();
    journal
        .event(
            "mcp_continuation_consumed",
            json!({"pending_key":"pending"}),
        )
        .unwrap();
    assert!(!meta.join("mcp-url").exists());
    write_run_event(
        &record,
        "run_canceled",
        json!({"reason":model::FailureDetail::new(model::FailureCode::Canceled, "test settled")}),
    )
    .unwrap();
    service.inner.runs.read().await[&id].cancellation.cancel();
    answering.await.unwrap().unwrap();
    drop(service);
    let restarted = test_service(vec![], runs_dir);
    assert!(!restarted.inner.runs.read().await.contains_key(&id));
    restarted
        .answer(id.clone(), qid.clone(), payload(target))
        .await
        .unwrap();
    assert!(matches!(
        restarted.answer(id, qid, payload("[redacted]")).await,
        Err(api::ApiError::Conflict { .. })
    ));
    assert_eq!(
        std::fs::read_to_string(path)
            .unwrap()
            .matches("\"t\":\"user_answered\"")
            .count(),
        1
    );
    drop(restarted);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn mcp_pending_continuation_roundtrips_through_journal() {
    let root = temp_run_dir("mcp-pending");
    let _ = std::fs::remove_dir_all(&root);
    let run_id = format!("synth-{}", uuid::Uuid::now_v7());
    let record = synthetic_hitl_record(&root, &run_id);
    write_run_event(
        &record,
        "mcp_input_pending",
        json!({
            "node": "fetch",
            "pending_key": "fetch:mcpcont:server/tool:abc123#__mcp_pending",
            "question_id": "fetch:mcp:server/tool:deadbeef",
            "server": "server",
            "tool": "tool",
            "call_id": "call-1",
            "arguments": { "q": "x" },
            "request_state": "state-1",
            "input_requests": {},
        }),
    )
    .expect("pending event should append");
    // The typed journal store (not the answers map) carries the
    // descriptor, including the invocation binding.
    let state = crate::summaries::fold_run_state(&root.join("runs").join(&run_id))
        .expect("journal should fold");
    let descriptor = state
        .mcp_pending
        .get("fetch:mcpcont:server/tool:abc123#__mcp_pending")
        .expect("pending descriptor should be keyed by reservation");
    assert_eq!(
        descriptor.get("request_state").and_then(Value::as_str),
        Some("state-1")
    );
    assert_eq!(
        descriptor.get("question_id").and_then(Value::as_str),
        Some("fetch:mcp:server/tool:deadbeef")
    );
    assert_eq!(
        descriptor.get("call_id").and_then(Value::as_str),
        Some("call-1")
    );
    // Completion consumes the continuation so later identical calls
    // start fresh instead of resuming it.
    write_run_event(
        &record,
        "mcp_continuation_consumed",
        json!({
            "node": "fetch",
            "pending_key": "fetch:mcpcont:server/tool:abc123#__mcp_pending",
        }),
    )
    .expect("consume event should append");
    let state = crate::summaries::fold_run_state(&root.join("runs").join(&run_id))
        .expect("journal should fold");
    assert!(
        !state
            .mcp_pending
            .contains_key("fetch:mcpcont:server/tool:abc123#__mcp_pending"),
        "consumed continuation must leave the store"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(start_paused = true)]
async fn e07_8_repeat_and_fail_policies_via_real_agent_entry() {
    // E07-8: Repeat and Fail policies for indeterminate agent side
    // effects, driven through the real LlmAgentStep entry via the
    // service (not guard-harness-direct). Repeat re-executes and
    // journals `operation_repeated`; Fail refuses with FailureCode
    // Refused and journals the refusal.
    let (repeat_state, repeat_journal, _) =
        run_interrupted_agent_command("agent-repeat-e078", "repeat").await;
    assert_eq!(
        repeat_state,
        RunStatus::Succeeded,
        "repeat policy must converge: {repeat_journal}"
    );
    assert!(
        repeat_journal.contains("\"t\":\"operation_repeated\""),
        "repeat must be journaled: {repeat_journal}"
    );
    let (fail_state, fail_journal, _) =
        run_interrupted_agent_command("agent-fail-e078", "fail").await;
    assert_eq!(
        fail_state,
        RunStatus::Failed,
        "fail policy must refuse indeterminate replay: {fail_journal}"
    );
    assert!(
        fail_journal.contains("refusing automatic replay"),
        "guard refusal must be journaled: {fail_journal}"
    );
    assert!(
        fail_journal.contains("refused"),
        "fail policy must surface FailureCode Refused: {fail_journal}"
    );
}

#[tokio::test]
async fn e08_6_two_questions_restart_and_late_refusal_end_to_end() {
    // E08-6: two-question separation end-to-end through the real
    // llm.agent step, restart persistence of the pending answer, and
    // late-answer-to-wrong-question refusal. No mocks: real service,
    // real fake LLM tool sequence, real journal.
    let root = temp_run_dir("agent-twoq-e086");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "agent"
output = "agent_result"
type = "llm.agent"

[flow.params]
max_iterations = 4
max_tokens_total = 4096
prompt = "prompts/agent.j2"

[[flow.params.tools]]
kind = "ask_user"
name = "ask_mode"

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = []
fs_write = ["workspace"]
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"

[permissions.containers]
enabled = false
"#,
    )
    .expect("generator manifest");
    std::fs::write(
            generator.join("prompts/agent.j2"),
            r#"Ask two questions, then finish.

FAKE_TOOL_SEQUENCE: [{"name":"ask_mode","args":{"question":"City?","options":["tokyo","osaka"]}},{"name":"ask_mode","args":{"question":"Postal code?","options":["100","200"]}}]
FAKE_AGENT_FINAL:
done
"#,
        )
        .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("agent run should start");
    let first = wait_for_snapshot(&service, &id, RunStatus::Waiting).await;
    let question1 = first.question.expect("first question");
    service
        .answer(
            id.clone(),
            question1.id.clone(),
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("tokyo"))]),
            },
        )
        .await
        .expect("first answer");
    let mut question2 = None;
    for _ in 0..400 {
        let snapshot = service.snapshot(id.clone()).await.expect("snapshot");
        if snapshot.state.is_terminal() {
            break;
        }
        if let Some(question) = snapshot.question
            && question.id != question1.id
        {
            question2 = Some(question);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let question2 = question2.expect("a distinct second question must be asked");
    assert_ne!(
        question1.id, question2.id,
        "two calls from the same tool must have distinct identities"
    );
    drop(service);
    let restored = loop {
        match try_service(vec![root.clone()], runs.clone()) {
            Ok(service) => break service,
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
        }
    };
    let second = wait_for_snapshot(&restored, &id, RunStatus::Waiting).await;
    assert_eq!(
        second
            .question
            .as_ref()
            .map(|question| question.id.as_str()),
        Some(question2.id.as_str()),
        "restart must re-issue the same pending question identity"
    );
    let late = restored
        .answer(
            id.clone(),
            question1.id.clone(),
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("osaka"))]),
            },
        )
        .await;
    assert!(
        late.is_err(),
        "a late answer for the first question must be refused"
    );
    restored
        .answer(
            id.clone(),
            question2.id.clone(),
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!("100"))]),
            },
        )
        .await
        .expect("second answer");
    let terminal = wait_for_terminal_snapshot(&restored, &id).await;
    assert_eq!(terminal.state, RunStatus::Succeeded);
    let run_dir = restored.run_dir_for(&id).await.expect("run dir");
    let events = read_events_from_meta(&run_meta_dir(&run_dir)).expect("journal");
    let answered: Vec<&Value> = events
        .iter()
        .filter(|event| event.get("t").and_then(Value::as_str) == Some("user_answered"))
        .collect();
    assert_eq!(answered.len(), 2, "both questions must be answered");
    assert_ne!(
        answered[0].get("question_id"),
        answered[1].get("question_id"),
        "each call must keep its own identity"
    );
    drop(restored);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn e09_7_header_content_type_stdin_matrix_and_cross_confirmation() {
    // E09-7: both-entry matrix (header + Content-Type + stdin changes in
    // the same invocation) through the real http/command detail builders
    // used by the steps, plus a cross-confirmation integration test
    // through real http/command steps (no mocks, no harness-direct guard
    // decisions).
    use std::collections::BTreeMap as Map;
    let salt = engine::operation_id_for("run-e097", "node-e097", "call-same");
    let base_headers: Map<String, String> =
        Map::from([("X-Tenant".to_string(), "alpha".to_string())]);
    let base_body: Option<&[u8]> = Some(b"hello" as &[u8]);
    let base_sensitive: Map<String, String> = Map::new();
    let base =
        engine::http_operation_details("POST", &base_headers, base_body, &base_sensitive, &salt)
            .expect("base http details");
    let mut changed_header = base_headers.clone();
    changed_header.insert("X-Tenant".to_string(), "beta".to_string());
    let header_changed =
        engine::http_operation_details("POST", &changed_header, base_body, &base_sensitive, &salt)
            .expect("header-changed details");
    assert_ne!(
        base["headers_sha256"], header_changed["headers_sha256"],
        "a changed header must change the approval binding in the same invocation"
    );
    let mut content_type_headers: Map<String, String> = Map::new();
    content_type_headers.insert("content-type".to_string(), "application/json".to_string());
    let content_type_base = engine::http_operation_details(
        "POST",
        &content_type_headers,
        Some(b"{}" as &[u8]),
        &base_sensitive,
        &salt,
    )
    .expect("content-type base details");
    let mut content_type_changed = Map::new();
    content_type_changed.insert("content-type".to_string(), "text/plain".to_string());
    let content_type_other = engine::http_operation_details(
        "POST",
        &content_type_changed,
        Some(b"{}" as &[u8]),
        &base_sensitive,
        &salt,
    )
    .expect("content-type changed details");
    assert_ne!(
        content_type_base["headers_sha256"], content_type_other["headers_sha256"],
        "a changed Content-Type must change the binding in the same invocation"
    );
    let body_other = engine::http_operation_details(
        "POST",
        &base_headers,
        Some(b"other" as &[u8]),
        &base_sensitive,
        &salt,
    )
    .expect("body-changed details");
    assert_ne!(
        base["body_sha256"], body_other["body_sha256"],
        "a changed body must change the binding in the same invocation"
    );
    assert!(
        !base.to_string().contains("alpha") && !header_changed.to_string().contains("beta"),
        "header values must stay out of journaled details"
    );
    let stdin_base = engine::bind_command_stdin(
        "node-e097",
        json!({"argv": ["cat"]}),
        Some(b"one" as &[u8]),
        &salt,
    )
    .expect("base stdin details");
    let stdin_other = engine::bind_command_stdin(
        "node-e097",
        json!({"argv": ["cat"]}),
        Some(b"two" as &[u8]),
        &salt,
    )
    .expect("changed stdin details");
    assert_ne!(
        stdin_base["stdin_sha256"], stdin_other["stdin_sha256"],
        "changed stdin must change the command binding in the same invocation"
    );
    // Cross-confirmation through real steps: an http approval must not
    // satisfy a command, and vice versa. A local loopback server backs
    // the http POST so no external network is required.
    let root = temp_run_dir("cross-confirm-e097");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator dir");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener should bind");
    let port = listener
        .local_addr()
        .expect("listener should have an address")
        .port();
    let server = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let mut buffer = vec![0u8; 8192];
            let _ = socket.read(&mut buffer).await;
            let body = b"ok";
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
            let _ = socket.write_all(body).await;
        }
    });
    std::fs::write(
            generator.join(contract::MANIFEST_FILE),
            format!(
                r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "fetch"
type = "http"

[flow.params]
url = "http://127.0.0.1:{port}/api"
method = "POST"
headers = {{ Authorization = "Bearer test" }}
content_type = "application/json"
body_text = "hello"

[[flow]]
id = "run"
type = "command"
needs = ["fetch"]

[flow.params]
command = ["sh", "-c", "echo hi"]

[permissions]
fs_read = []
fs_write = ["workspace"]
network = ["127.0.0.1"]
side_effects = "confirm"
side_effects_scope = "invocation"
commands = [{{ bin = "sh", args = ["-c", "echo hi"], purpose = "cross confirmation probe", isolation = "trusted_host" }}]

[permissions.containers]
enabled = false
"#,
            ),
        )
        .expect("generator manifest");
    let service = test_service(vec![root.clone()], runs.clone());
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let first = wait_for_snapshot(&service, &id, RunStatus::Confirming).await;
    let http_confirm = first.confirm.expect("http confirm");
    assert_eq!(http_confirm.kind, "http");
    let http_id = http_confirm.id.clone();
    assert!(
        !http_confirm.operation_digest.is_empty(),
        "http approval must carry a digest"
    );
    service
        .confirm(
            id.clone(),
            http_id.clone(),
            api::ConfirmDecision {
                decision: ConfirmationDecision::Approve,
            },
        )
        .await
        .expect("http approval");
    let second = wait_for_snapshot(&service, &id, RunStatus::Confirming).await;
    let cmd_confirm = second.confirm.expect("command confirm");
    assert_eq!(cmd_confirm.kind, "command");
    assert_ne!(
        cmd_confirm.id, http_id,
        "a command approval must not reuse the http approval"
    );
    assert_ne!(
        cmd_confirm.operation_digest, http_confirm.operation_digest,
        "cross-kind approvals must bind different digests"
    );
    server.abort();
    drop(service);
    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[tokio::test]
async fn cancel_mailbox_precedes_denial_acceptance() {
    let service = test_service(
        vec![Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators")],
        temp_run_dir("cancel-denial-order"),
    );
    let id = service
        .start_run(StartRun {
            generator_id: "side-effect-confirm".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let prompt = wait_for_snapshot(&service, &id, RunStatus::Confirming)
        .await
        .confirm
        .unwrap();
    let run_dir = service.run_dir_for(&id).await.unwrap();
    let operation = uuid::Uuid::now_v7().to_string();
    let limits = engine::JournalLimits::from(
        &service.inner.runs.read().await[&id]
            .contract
            .manifest
            .runtime,
    );
    crate::run_dirs::request_remote_cancel_with_id(
        &run_dir, &id, "peer", &operation, limits, None, false,
    )
    .unwrap();
    assert!(
        service
            .confirm(
                id.clone(),
                prompt.id,
                ConfirmDecision {
                    decision: ConfirmationDecision::Deny,
                }
            )
            .await
            .is_err()
    );
    service
        .cancel_with_operation_id(id.clone(), operation.clone())
        .await
        .unwrap();
    assert_eq!(
        wait_for_terminal_snapshot(&service, &id).await.state,
        RunStatus::Canceled
    );
    service
        .cancel_with_operation_id(id.clone(), operation)
        .await
        .unwrap();
    let events = read_journal_string(&service, id).await;
    let events: Vec<Value> = events
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(!events.iter().any(|event| event["t"] == "user_confirmed"));
    assert_eq!(
        events
            .iter()
            .filter(|event| event["t"] == "user_cancel_requested")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["t"] == "run_canceled")
            .count(),
        1
    );
    assert!(
        crate::run_dirs::list_pending_cancel_controls(&run_dir)
            .unwrap()
            .is_empty()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cancel_mailbox_precedes_confirmation_approval() {
    let service = test_service(
        vec![Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators")],
        temp_run_dir("cancel-approval-order"),
    );
    let id = service
        .start_run(StartRun {
            generator_id: "side-effect-confirm".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let prompt = wait_for_snapshot(&service, &id, RunStatus::Confirming)
        .await
        .confirm
        .unwrap();
    let run_dir = service.run_dir_for(&id).await.unwrap();
    let operation = uuid::Uuid::now_v7().to_string();
    let limits = engine::JournalLimits::from(
        &service.inner.runs.read().await[&id]
            .contract
            .manifest
            .runtime,
    );
    crate::run_dirs::request_remote_cancel_with_id(
        &run_dir, &id, "peer", &operation, limits, None, false,
    )
    .unwrap();
    assert!(
        service
            .confirm(
                id.clone(),
                prompt.id,
                ConfirmDecision {
                    decision: ConfirmationDecision::Approve,
                }
            )
            .await
            .is_err()
    );
    service
        .cancel_with_operation_id(id.clone(), operation)
        .await
        .unwrap();
    assert_eq!(
        wait_for_terminal_snapshot(&service, &id).await.state,
        RunStatus::Canceled
    );
    let events: Vec<Value> = read_journal_string(&service, id)
        .await
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(!events.iter().any(|event| event["t"] == "user_confirmed"));
    assert!(
        !events.iter().any(|event| {
            event["t"] == "side_effect" && event["decision"] == "approved_by_user"
        })
    );
}

#[cfg(unix)]
#[tokio::test]
async fn accepted_approval_is_cancelable_before_side_effect_execution() {
    let service = test_service(
        vec![Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators")],
        temp_run_dir("accepted-approval-cancel"),
    );
    let id = service
        .start_run(StartRun {
            generator_id: "side-effect-confirm".into(),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let confirm = wait_for_snapshot(&service, &id, RunStatus::Confirming)
        .await
        .confirm
        .expect("run should request confirmation");
    let run_dir = service.run_dir_for(&id).await.expect("run directory");
    let execution_lease = crate::run_dirs::try_lock_run_execution(&run_dir)
        .expect("lease probe should succeed")
        .expect("test should hold the execution lease");
    let approving_service = service.clone();
    let approving_id = id.clone();
    let confirmation_id = confirm.id.clone();
    let approval = tokio::spawn(async move {
        approving_service
            .confirm(
                approving_id,
                confirmation_id,
                ConfirmDecision {
                    decision: ConfirmationDecision::Approve,
                },
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let journal = read_journal_string(&service, id.clone()).await;
            if journal
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .any(|event| event["t"] == "user_confirmed" && event["approved"] == true)
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("approval should be durably accepted while execution is held");
    let operation = uuid::Uuid::now_v7().to_string();
    let cancellation = service
        .cancel_with_operation_id(id.clone(), operation.clone())
        .await;
    assert!(
        cancellation.is_ok() || matches!(cancellation, Err(api::ApiError::Conflict { .. })),
        "cancellation should either settle or remain signaled behind the held lease: {cancellation:?}"
    );
    approval
        .await
        .expect("approval task should join")
        .expect("approval should be accepted before cancellation");
    let events: Vec<Value> = read_journal_string(&service, id.clone())
        .await
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert!(
        events
            .iter()
            .any(|event| { event["t"] == "user_confirmed" && event["approved"] == true })
    );
    assert!(
        !events.iter().any(|event| {
            event["t"] == "side_effect" && event["decision"] == "approved_by_user"
        }),
        "published cancellation must stop the approved effect before it executes"
    );
    if cancellation.is_err() {
        assert!(
            !crate::run_dirs::list_pending_cancel_controls(&run_dir)
                .expect("pending cancel controls should be readable")
                .is_empty(),
            "an unsettled accepted cancellation must retain its mailbox"
        );
    }
    drop(execution_lease);
    if cancellation.is_err() {
        service
            .cancel_with_operation_id(id.clone(), operation)
            .await
            .expect("same cancellation should settle after lease release");
    }
    assert_eq!(
        wait_for_terminal_snapshot(&service, &id).await.state,
        RunStatus::Canceled
    );
    let events: Vec<Value> = read_journal_string(&service, id)
        .await
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert_eq!(
        events
            .iter()
            .filter(|event| event["t"] == "run_canceled")
            .count(),
        1
    );
    assert!(
        !events.iter().any(|event| {
            event["t"] == "side_effect" && event["decision"] == "approved_by_user"
        })
    );
}

#[tokio::test]
async fn accepted_answer_is_cancelable_before_following_step_runs() {
    let root = temp_run_dir("accepted-answer-cancel");
    let _ = std::fs::remove_dir_all(&root);
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(&generator).expect("generator directory");
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "answer-cancel-order"
name = "Answer Cancel Order"
version = "0.1.0"

[[flow]]
id = "ask"
type = "ask_user"
[flow.params]
content = "Continue?"
options = ["yes"]

[[flow]]
id = "write_after_answer"
type = "write"
[flow.params]
content = "ran"
output_file = "post-answer.txt"

[permissions]
fs_read = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false"#,
    )
    .expect("generator manifest should be written");
    let service = test_service(vec![root.clone()], runs);
    let id = service
        .start_run(StartRun {
            generator_id: "generator".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let question = wait_for_snapshot(&service, &id, RunStatus::Waiting)
        .await
        .question
        .expect("run should request an answer");
    let run_dir = service.run_dir_for(&id).await.expect("run directory");
    let execution_lease = crate::run_dirs::try_lock_run_execution(&run_dir)
        .expect("lease probe should succeed")
        .expect("test should hold the execution lease");
    let answering_service = service.clone();
    let answering_id = id.clone();
    let question_id = question.id.clone();
    let answer = tokio::spawn(async move {
        answering_service
            .answer(
                answering_id,
                question_id,
                AnswerPayload {
                    values: BTreeMap::from([("answer".into(), json!("yes"))]),
                },
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let journal = read_journal_string(&service, id.clone()).await;
            if journal
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .any(|event| event["t"] == "user_answered" && event["question_id"] == question.id)
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("answer should be durably accepted while execution is held");
    let operation = uuid::Uuid::now_v7().to_string();
    let cancellation = service
        .cancel_with_operation_id(id.clone(), operation.clone())
        .await;
    assert!(
        cancellation.is_ok() || matches!(cancellation, Err(api::ApiError::Conflict { .. })),
        "cancellation should settle or remain signaled behind the held lease: {cancellation:?}"
    );
    answer
        .await
        .expect("answer task should join")
        .expect("answer should be accepted before cancellation");
    if cancellation.is_err() {
        assert!(
            !crate::run_dirs::list_pending_cancel_controls(&run_dir)
                .expect("pending cancel controls should be readable")
                .is_empty(),
            "an unsettled accepted cancellation must retain its mailbox"
        );
    }
    drop(execution_lease);
    if cancellation.is_err() {
        service
            .cancel_with_operation_id(id.clone(), operation)
            .await
            .expect("same cancellation should settle after lease release");
    }
    assert_eq!(
        wait_for_terminal_snapshot(&service, &id).await.state,
        RunStatus::Canceled
    );
    assert!(
        !run_workspace_dir(&run_dir).join("post-answer.txt").exists(),
        "the following step must not run after the accepted answer is canceled"
    );
    let events: Vec<Value> = read_journal_string(&service, id)
        .await
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    let answer_seq = events
        .iter()
        .find(|event| event["t"] == "user_answered")
        .expect("accepted answer event")["seq"]
        .as_u64()
        .expect("answer event sequence");
    let cancel_seq = events
        .iter()
        .find(|event| event["t"] == "user_cancel_requested")
        .expect("accepted cancellation event")["seq"]
        .as_u64()
        .expect("cancel event sequence");
    assert!(answer_seq < cancel_seq);
    assert_eq!(
        events
            .iter()
            .filter(|event| event["t"] == "run_canceled")
            .count(),
        1
    );
}

#[cfg(unix)]
#[tokio::test]
async fn accepted_denial_cannot_be_overtaken_by_cancel() {
    let service = test_service(
        vec![Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators")],
        temp_run_dir("denial-cancel-order"),
    );
    let id = service
        .start_run(StartRun {
            generator_id: "side-effect-confirm".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let snapshot = wait_for_snapshot(&service, &id, RunStatus::Confirming).await;
    let confirm = snapshot.confirm.expect("run should request confirmation");
    let run_dir = service.run_dir_for(&id).await.unwrap();
    let package = crate::run_package::package_dir(&run_dir);
    let parked = run_dir.join("parked-package");
    std::fs::rename(&package, &parked).unwrap();
    let denial = service
        .confirm(
            id.clone(),
            confirm.id.clone(),
            ConfirmDecision {
                decision: ConfirmationDecision::Deny,
            },
        )
        .await;
    assert!(
        denial.is_err(),
        "package fault interrupts settlement after acceptance"
    );
    let accepted = crate::summaries::fold_run_state(&run_dir).unwrap();
    assert_eq!(accepted.confirmations.get(&confirm.id), Some(&false));
    assert!(accepted.terminal.is_none());
    assert!(service.cancel(id.clone()).await.is_err());
    assert!(
        !service.inner.runs.read().await[&id]
            .cancellation
            .is_cancelled()
    );
    assert!(
        crate::run_dirs::list_pending_cancel_controls(&run_dir)
            .unwrap()
            .is_empty()
    );
    assert!(
        crate::summaries::fold_run_state(&run_dir)
            .unwrap()
            .terminal
            .is_none()
    );
    std::fs::rename(&parked, &package).unwrap();

    service
        .cancel(id.clone())
        .await
        .expect("cancel after a durable denial should observe the winning decision");
    let snapshot = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(snapshot.state, RunStatus::Failed);
    let journal = read_journal_string(&service, id.clone()).await;
    assert!(
        !journal.lines().any(|line| {
            serde_json::from_str::<Value>(line)
                .is_ok_and(|event| event["t"] == "user_cancel_requested")
        }),
        "a later cancel must not cross the accepted denial"
    );
    service
        .confirm(
            id.clone(),
            confirm.id,
            ConfirmDecision {
                decision: ConfirmationDecision::Deny,
            },
        )
        .await
        .expect("the same denial retry must complete its original settlement");
}

#[tokio::test]
async fn denial_reconciliation_failure_is_logged_once_at_owner() {
    // The parked-package fault forces the tracked `verify_run_package` phase
    // to fail: the owner must emit exactly one typed `denial_reconcile_failed`
    // diagnostic and return the unchanged internal error.
    let service = test_service(
        vec![Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators")],
        temp_run_dir("denial-reconcile-logged"),
    );
    let id = service
        .start_run(StartRun {
            generator_id: "side-effect-confirm".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let snapshot = wait_for_snapshot(&service, &id, RunStatus::Confirming).await;
    let confirm = snapshot.confirm.expect("run should request confirmation");
    let run_dir = service.run_dir_for(&id).await.unwrap();
    let package = crate::run_package::package_dir(&run_dir);
    let parked = run_dir.join("parked-package");
    std::fs::rename(&package, &parked).unwrap();

    let logs = super::cancel_observation::ObservationDiagnostics::default();
    let subscriber = tracing::subscriber::set_default(logs.clone());
    let denial = service
        .confirm(
            id.clone(),
            confirm.id.clone(),
            ConfirmDecision {
                decision: ConfirmationDecision::Deny,
            },
        )
        .await;
    drop(subscriber);
    std::fs::rename(&parked, &package).unwrap();

    assert!(
        matches!(denial, Err(api::ApiError::Internal { .. })),
        "a package fault must surface as the unchanged internal error"
    );
    let events = logs.0.lock().unwrap();
    let failures: Vec<_> = events
        .iter()
        .filter(|event| event.contains("denial_reconcile_failed"))
        .collect();
    assert_eq!(
        failures.len(),
        1,
        "the owner must log the failure exactly once: {events:?}"
    );
    let failure = failures[0];
    let expected_object = policy::sanitize_diagnostic_value(package.as_str());
    for field in [
        id.as_str(),
        r#"operation="verify_run_package""#,
        r#"cause="io""#,
        "failure_kind=Some",
        "os_code=Some",
        "generator-package",
    ] {
        assert!(failure.contains(field), "typed field missing: {failure}");
    }
    assert!(
        failure.contains(&format!("object={expected_object:?}")),
        "the failed object must name the package path: {failure}"
    );
    assert!(
        !failure.contains("journal.jsonl"),
        "a package-phase failure must not name the journal as the object: {failure}"
    );
}

#[tokio::test]
async fn denial_reconciliation_settle_failure_names_journal_object() {
    // Corrupting the journal after acceptance forces the tracked
    // `settle_confirmed_denial` phase to fail: the owner must log the
    // journal path as the object, exactly once, with the unchanged error.
    let service = test_service(
        vec![Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators")],
        temp_run_dir("denial-reconcile-journal"),
    );
    let id = service
        .start_run(StartRun {
            generator_id: "side-effect-confirm".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let snapshot = wait_for_snapshot(&service, &id, RunStatus::Confirming).await;
    let confirm = snapshot.confirm.expect("run should request confirmation");
    let run_dir = service.run_dir_for(&id).await.unwrap();
    let journal = crate::summaries::run_meta_dir(&run_dir).join("journal.jsonl");

    let logs = super::cancel_observation::ObservationDiagnostics::default();
    let subscriber = tracing::subscriber::set_default(logs.clone());
    let corrupt: std::sync::Arc<dyn Fn() + Send + Sync> = std::sync::Arc::new({
        let journal = journal.clone();
        move || {
            std::fs::write(&journal, "not json\n").expect("corrupt journal for settle fault");
        }
    });
    let denial = crate::denial_settlement_test_hooks::BEFORE_SETTLE
        .scope(
            Some(corrupt),
            service.confirm(
                id.clone(),
                confirm.id.clone(),
                ConfirmDecision {
                    decision: ConfirmationDecision::Deny,
                },
            ),
        )
        .await;
    drop(subscriber);

    assert!(
        matches!(denial, Err(api::ApiError::Internal { .. })),
        "a journal fault must surface as the unchanged internal error"
    );
    let events = logs.0.lock().unwrap();
    let failures: Vec<_> = events
        .iter()
        .filter(|event| event.contains("denial_reconcile_failed"))
        .collect();
    assert_eq!(
        failures.len(),
        1,
        "the owner must log the failure exactly once: {events:?}"
    );
    let failure = failures[0];
    let expected_object = policy::sanitize_diagnostic_value(journal.as_str());
    // The capture helper records values in debug form, so the escaped path is
    // only matched by the exact `object={expected_object:?}` assertion below;
    // the bare display path is not a substring of that on Windows.
    for field in [id.as_str(), r#"operation="settle_confirmed_denial""#] {
        assert!(failure.contains(field), "typed field missing: {failure}");
    }
    assert!(
        failure.contains(&format!("object={expected_object:?}")),
        "the failed object must name the journal path: {failure}"
    );
    assert!(
        !failure.contains("generator-package"),
        "a journal-phase failure must not name the package as the object: {failure}"
    );
}

#[tokio::test]
async fn denial_reconciliation_cancel_scan_failure_names_control_object() {
    // A controls-mailbox fault inside `settle_confirmed_denial` (the controls
    // directory replaced by an ordinary file, so `read_dir` fails) must stay
    // attributed to the mailbox: the settlement scan stays quiet and the
    // owner logs exactly one typed `denial_reconcile_failed` naming the
    // controls path, never the journal, with the unchanged sanitized error.
    let service = test_service(
        vec![Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators")],
        temp_run_dir("denial-reconcile-cancel-scan"),
    );
    let id = service
        .start_run(StartRun {
            generator_id: "side-effect-confirm".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let snapshot = wait_for_snapshot(&service, &id, RunStatus::Confirming).await;
    let confirm = snapshot.confirm.expect("run should request confirmation");
    let run_dir = service.run_dir_for(&id).await.unwrap();
    let control = crate::run_dirs::control_dir(&run_dir);

    let logs = super::cancel_observation::ObservationDiagnostics::default();
    let subscriber = tracing::subscriber::set_default(logs.clone());
    let plant: std::sync::Arc<dyn Fn() + Send + Sync> = std::sync::Arc::new({
        let control = control.clone();
        move || {
            let _ = std::fs::remove_dir_all(control.as_std_path());
            std::fs::write(control.as_std_path(), b"not-a-directory")
                .expect("plant file at controls path for scan fault");
        }
    });
    let denial = crate::denial_settlement_test_hooks::BEFORE_SETTLE
        .scope(
            Some(plant),
            service.confirm(
                id.clone(),
                confirm.id.clone(),
                ConfirmDecision {
                    decision: ConfirmationDecision::Deny,
                },
            ),
        )
        .await;
    drop(subscriber);

    assert!(
        matches!(denial, Err(api::ApiError::Internal { .. })),
        "a controls fault must surface as the unchanged internal error"
    );
    let events = logs.0.lock().unwrap();
    let scan_failures: Vec<_> = events
        .iter()
        .filter(|event| event.contains("cancel_control_scan_failed"))
        .collect();
    assert!(
        scan_failures.is_empty(),
        "the quiet settlement scan must not log itself: {events:?}"
    );
    assert!(
        !events.iter().any(|event| event.contains("journal.jsonl")),
        "no log line for this fault may name the journal: {events:?}"
    );
    let failures: Vec<_> = events
        .iter()
        .filter(|event| event.contains("denial_reconcile_failed"))
        .collect();
    assert_eq!(
        failures.len(),
        1,
        "the owner must log the failure exactly once: {events:?}"
    );
    let failure = failures[0];
    let expected_object = policy::sanitize_diagnostic_value(control.as_str());
    // The capture helper records values in debug form, so the escaped path is
    // only matched by the exact `object={expected_object:?}` assertion below;
    // the bare display path is not a substring of that on Windows.
    for field in [
        id.as_str(),
        r#"operation="cancel_scan_directory""#,
        r#"cause="io""#,
        "failure_kind=Some",
        "os_code=Some",
    ] {
        assert!(failure.contains(field), "typed field missing: {failure}");
    }
    assert!(
        failure.contains(&format!("object={expected_object:?}")),
        "the failed object must name the controls path: {failure}"
    );
    assert!(
        !failure.contains("journal.jsonl"),
        "a controls-phase failure must not name the journal as the object: {failure}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn denial_reconciliation_cancel_symlink_failure_names_control_object() {
    // A symlinked controls directory inside `settle_confirmed_denial` is a
    // structural scan refusal (no OS error to carry the scan target): the
    // quiet settlement scan stays quiet and the owner logs exactly one typed
    // `denial_reconcile_failed` naming the controls path, never the journal,
    // with the unchanged sanitized error.
    let service = test_service(
        vec![Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators")],
        temp_run_dir("denial-reconcile-cancel-symlink"),
    );
    let id = service
        .start_run(StartRun {
            generator_id: "side-effect-confirm".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let snapshot = wait_for_snapshot(&service, &id, RunStatus::Confirming).await;
    let confirm = snapshot.confirm.expect("run should request confirmation");
    let run_dir = service.run_dir_for(&id).await.unwrap();
    let control = crate::run_dirs::control_dir(&run_dir);

    let logs = super::cancel_observation::ObservationDiagnostics::default();
    let subscriber = tracing::subscriber::set_default(logs.clone());
    let plant: std::sync::Arc<dyn Fn() + Send + Sync> = std::sync::Arc::new({
        let control = control.clone();
        let run_dir = run_dir.clone();
        move || {
            let _ = std::fs::remove_dir_all(control.as_std_path());
            let _ = std::fs::remove_file(control.as_std_path());
            let target = run_dir.join("symlink-target");
            std::fs::create_dir_all(target.as_std_path())
                .expect("symlink target should be created");
            std::os::unix::fs::symlink(target.as_std_path(), control.as_std_path())
                .expect("symlink should plant at controls path");
        }
    });
    let denial = crate::denial_settlement_test_hooks::BEFORE_SETTLE
        .scope(
            Some(plant),
            service.confirm(
                id.clone(),
                confirm.id.clone(),
                ConfirmDecision {
                    decision: ConfirmationDecision::Deny,
                },
            ),
        )
        .await;
    drop(subscriber);

    assert!(
        matches!(denial, Err(api::ApiError::Internal { .. })),
        "a controls fault must surface as the unchanged internal error"
    );
    let events = logs.0.lock().unwrap();
    let scan_warnings: Vec<_> = events
        .iter()
        .filter(|event| {
            event.contains("cancel_control_scan_failed")
                || event.contains("cancel_control_directory_symlink")
        })
        .collect();
    assert!(
        scan_warnings.is_empty(),
        "the quiet settlement scan must not log itself: {events:?}"
    );
    assert!(
        !events.iter().any(|event| event.contains("journal.jsonl")),
        "no log line for this fault may name the journal: {events:?}"
    );
    let failures: Vec<_> = events
        .iter()
        .filter(|event| event.contains("denial_reconcile_failed"))
        .collect();
    assert_eq!(
        failures.len(),
        1,
        "the owner must log the failure exactly once: {events:?}"
    );
    let failure = failures[0];
    let expected_object = policy::sanitize_diagnostic_value(control.as_str());
    // The capture helper records values in debug form, so the escaped path is
    // only matched by the exact `object={expected_object:?}` assertion below;
    // the bare display path is not a substring of that on Windows. The
    // structural refusal carries no OS code, so only the I/O cause and kind
    // are asserted alongside the scan operation, mirroring the scan-fault
    // test above.
    for field in [
        id.as_str(),
        r#"operation="cancel_scan_directory""#,
        r#"cause="io""#,
        "failure_kind=Some",
    ] {
        assert!(failure.contains(field), "typed field missing: {failure}");
    }
    assert!(
        failure.contains(&format!("object={expected_object:?}")),
        "the failed object must name the controls path: {failure}"
    );
    assert!(
        !failure.contains("journal.jsonl"),
        "a controls-phase failure must not name the journal as the object: {failure}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_preserves_denial_order_and_ambiguous_legacy_evidence() {
    for legacy_conflict in [false, true] {
        let service = test_service(
            vec![Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators")],
            temp_run_dir("shutdown-denial-order"),
        );
        let id = service
            .start_run(StartRun {
                generator_id: "side-effect-confirm".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let prompt = wait_for_snapshot(&service, &id, RunStatus::Confirming)
            .await
            .confirm
            .unwrap();
        let run_dir = service.run_dir_for(&id).await.unwrap();
        let package = crate::run_package::package_dir(&run_dir);
        let parked = run_dir.join("parked-package");
        std::fs::rename(&package, &parked).unwrap();
        assert!(
            service
                .confirm(
                    id.clone(),
                    prompt.id,
                    ConfirmDecision {
                        decision: ConfirmationDecision::Deny,
                    }
                )
                .await
                .is_err()
        );
        std::fs::rename(&parked, &package).unwrap();
        if legacy_conflict {
            let operation = uuid::Uuid::now_v7().to_string();
            let controls = crate::run_dirs::control_dir(&run_dir);
            std::fs::create_dir_all(&controls).unwrap();
            let mailbox = controls.join(format!("cancel-{operation}.json"));
            let bytes = serde_json::to_vec(&json!({
                "op": "cancel", "run_id": id, "operation_id": operation,
            }))
            .unwrap();
            std::fs::write(&mailbox, &bytes).unwrap();
            let before = read_journal_string(&service, id.clone()).await;
            assert!(
                service
                    .cancel_with_operation_id(id.clone(), operation)
                    .await
                    .is_err()
            );
            assert!(service.drain_cancel_controls(&id, &run_dir).await.is_err());
            assert!(service.shutdown_active_runs().await.is_err());
            assert_eq!(std::fs::read(&mailbox).unwrap(), bytes);
            assert_eq!(read_journal_string(&service, id.clone()).await, before);
            assert!(
                !service.inner.runs.read().await[&id]
                    .cancellation
                    .is_cancelled()
            );
        } else {
            service.shutdown_active_runs().await.unwrap();
            assert_eq!(
                service.snapshot(id.clone()).await.unwrap().state,
                RunStatus::Failed
            );
            assert!(
                !service.inner.runs.read().await[&id]
                    .cancellation
                    .is_cancelled()
            );
            assert!(
                crate::run_dirs::list_pending_cancel_controls(&run_dir)
                    .unwrap()
                    .is_empty()
            );
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn denied_confirmation_settles_failed_without_executing_side_effect() {
    // Force a settlement failure after durable acceptance without adding a
    // production fault seam: admission uses the already loaded record, while
    // reconciliation must verify the pinned package before writing settlement.
    let service = test_service(
        vec![Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators")],
        temp_run_dir("denied-confirmation"),
    );
    let id = service
        .start_run(StartRun {
            generator_id: "side-effect-confirm".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("run should start");
    let snapshot = wait_for_snapshot(&service, &id, RunStatus::Confirming).await;
    let confirm = snapshot.confirm.expect("run should request confirmation");
    let run_dir = service.run_dir_for(&id).await.unwrap();
    let package = crate::run_package::package_dir(&run_dir);
    let parked = run_dir.join("parked-package");
    std::fs::rename(&package, &parked).unwrap();
    let deny = || ConfirmDecision {
        decision: ConfirmationDecision::Deny,
    };
    assert!(
        service
            .confirm(id.clone(), confirm.id.clone(), deny())
            .await
            .is_err()
    );
    let accepted = crate::summaries::fold_run_state(&run_dir).unwrap();
    assert_eq!(accepted.confirmations.get(&confirm.id), Some(&false));
    assert!(
        accepted.terminal.is_none(),
        "failure must not fake settlement"
    );
    assert_eq!(
        service.inner.runs.read().await[&id]
            .confirmations
            .get(&confirm.id),
        Some(&false)
    );
    assert_eq!(
        service.snapshot(id.clone()).await.unwrap().state,
        RunStatus::Queued,
        "unsettled denial must not look terminal in memory"
    );
    std::fs::rename(&parked, &package).unwrap();
    let (first, second) = tokio::join!(
        service.confirm(id.clone(), confirm.id.clone(), deny()),
        service.confirm(id.clone(), confirm.id.clone(), deny()),
    );
    first.expect("same-decision retry must complete settlement");
    second.expect("concurrent identical retry must not duplicate it");
    let snapshot = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(snapshot.state, RunStatus::Failed);
    assert!(
        snapshot.confirm.is_none(),
        "a denied run must not keep its confirmation prompt"
    );
    let journal = read_journal_string(&service, id.clone()).await;
    let values: Vec<Value> = journal
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        values
            .iter()
            .filter(|event| event["t"] == "user_confirmed")
            .count(),
        1
    );
    assert_eq!(
        values
            .iter()
            .filter(|event| event["decision"] == "denied_by_user")
            .count(),
        1
    );
    assert_eq!(
        values
            .iter()
            .filter(|event| event["t"] == "run_finished" && event["status"] == "failed")
            .count(),
        1
    );
    assert!(
        !values
            .iter()
            .any(|event| event["decision"] == "approved_by_user")
    );
    assert!(!run_dir.join("workspace/after.txt").exists());

    // A mismatched denial detail is evidence, not permission to invent a
    // successful replay. Preserve the journal byte-for-byte on refusal.
    let journal_path = run_dir.join("meta/journal.jsonl");
    let mut corrupt = values;
    let event = corrupt
        .iter_mut()
        .find(|event| event["decision"] == "denied_by_user")
        .unwrap();
    event["target"] = "different-target".into();
    let bytes = corrupt
        .iter()
        .map(|event| format!("{event}\n"))
        .collect::<String>();
    std::fs::write(&journal_path, &bytes).unwrap();
    assert!(
        service
            .confirm(id.clone(), confirm.id.clone(), deny())
            .await
            .is_err()
    );
    assert_eq!(std::fs::read_to_string(journal_path).unwrap(), bytes);
}

#[cfg(unix)]
#[allow(dead_code)]
#[path = "../../../container/test_support/mod.rs"]
pub(super) mod daemon_policy_test_support;

#[cfg(unix)]
#[tokio::test]
async fn service_daemon_policy_reaches_direct_and_scheduled_engines() {
    let Some(daemon) = daemon_policy_test_support::Daemon::isolated(
        "tests::execution::service_daemon_policy_reaches_direct_and_scheduled_engines",
    ) else {
        return;
    };
    let root = Utf8PathBuf::from_path_buf(daemon.root.clone()).unwrap();
    let generator = root.join("daemon-test");
    std::fs::create_dir_all(&generator).unwrap();
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        format!(
            r#"
[generator]
id = "daemon-test"
name = "Daemon policy test"
version = "0.1.0"
[[flow]]
id = "work"
type = "command"
[flow.params]
command = ["echo"]
[permissions]
fs_read = []
fs_write = ["workspace"]
network = []
side_effects = "allowed"
side_effects_scope = "invocation"
[[permissions.commands]]
bin = "echo"
args = []
purpose = "daemon policy regression"
isolation = "container"
image = "images:alpine@sha256:{0}"
[permissions.containers]
enabled = true
runtime = "incus"
images = ["images:alpine@sha256:{0}"]
"#,
            "a".repeat(64)
        ),
    )
    .unwrap();
    let service = LocalService::with_generator_roots_policy_and_store_mode(
        vec![root.clone()],
        root.join("runs"),
        None,
        1,
        DEFAULT_MAX_TRACKED_RUNS,
        RunStoreMode::Exclusive,
        ServiceDeploymentPolicy {
            container_timeouts: policy::ContainerTimeouts::from_seconds([30, 30, 1, 30, 1])
                .unwrap(),
            ..ServiceDeploymentPolicy::default()
        },
    )
    .unwrap();
    daemon.mode("hang-admin");
    let error = service
        .run_generator_path(DirectRun {
            generator_path: generator,
            output_dir: root.join("direct"),
            inputs: BTreeMap::new(),
            json_events: false,
            interactive: false,
            answers: BTreeMap::new(),
            confirmations: BTreeMap::new(),
            llm_seed_override: None,
            cancellation: Default::default(),
        })
        .await
        .unwrap_err();
    // The eight-second fake hang must end via the configured one-second
    // deadline, not natural exit or the default admin budget. End-to-end
    // timing also includes cleanup and (below) scheduler/journal latency.
    let timeout = "discover-pool timed out after 1s";
    assert!(error.to_string().contains(timeout), "{error}");
    assert!(daemon.log().contains("delete -f"));

    daemon.mode("hang-admin");
    let id = service
        .start_run(StartRun {
            generator_id: "daemon-test".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .unwrap();
    let terminal = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(terminal.state, RunStatus::Failed);
    let journal = read_journal_string(&service, id).await;
    assert!(journal.contains(timeout), "{journal}");
    assert!(daemon.log().contains("delete -f"));
}

#[tokio::test]
async fn saved_confirmation_survivor_is_answerable_at_its_original_generation() {
    for retirement in ["success", "failed", "skipped", "answered"] {
        let root = temp_run_dir("saved-confirmation-survivor");
        let _guard = TempGuard(root.clone());
        let service = test_service(vec![], root.join("service-runs"));
        let id = "saved-confirmations";
        let mut record = synthetic_hitl_record(&root, id);
        let confirm = |id: &str| {
            json!({
                "id": id, "title": id, "kind": "command", "target": "echo",
                "dry_run": false, "operation_digest": "a".repeat(64), "scope": "invocation"
            })
        };
        let survivor = confirm("z-confirm");
        write_run_event(
            &record,
            "confirm_request",
            json!({"node": "z-owner", "confirm": survivor}),
        )
        .unwrap();
        let seq = service
            .authoritative_state(&record.run_dir)
            .await
            .unwrap()
            .pending_seq
            .unwrap();
        write_run_event(
            &record,
            "confirm_request",
            json!({"node": "a-owner", "confirm": confirm("a-confirm")}),
        )
        .unwrap();
        let (kind, payload) = match retirement {
            "answered" => (
                "user_confirmed",
                json!({"confirmation_id": "a-confirm", "approved": true}),
            ),
            "skipped" => (
                "step_skipped",
                json!({"node": "a-owner", "reason": model::FailureDetail::new(model::FailureCode::ExecutionFailed, "skipped")}),
            ),
            status => (
                "step_finished",
                json!({"node": "a-owner", "status": status}),
            ),
        };
        write_run_event(&record, kind, payload).unwrap();
        let state = service.authoritative_state(&record.run_dir).await.unwrap();
        assert_eq!(state.pending_seq, Some(seq));
        assert!(
            matches!(state.settled_pending(), Some(engine::Interaction::Confirmation { confirm }) if confirm.id == "z-confirm")
        );
        record.state = RunStatus::Confirming;
        record.confirm = Some(serde_json::from_value(survivor).unwrap());
        service
            .inner
            .runs
            .write()
            .await
            .insert(id.into(), record.clone());
        // Denial exercises the same lock-held generation validation as approval,
        // without dispatching any executor or inventing continuation permission.
        service
            .confirm(
                id.into(),
                "z-confirm".into(),
                ConfirmDecision {
                    decision: ConfirmationDecision::Deny,
                },
            )
            .await
            .unwrap();
        let state = service.authoritative_state(&record.run_dir).await.unwrap();
        assert_eq!(state.confirmations.get("z-confirm"), Some(&false));
        assert!(state.pending.is_none());
        let journal =
            std::fs::read_to_string(run_meta_dir(&record.run_dir).join("journal.jsonl")).unwrap();
        assert_eq!(
            journal
                .lines()
                .filter(|line| line.contains("\"t\":\"confirm_request\""))
                .count(),
            2
        );
        assert!(!journal.contains("\"t\":\"step_started\""));
    }
}

#[tokio::test]
async fn suspension_publication_cannot_overwrite_an_accepted_answer() {
    // Freeze precisely after observing the unanswered durable prompt. This
    // used to leave both the append and the memory commit open to an answer.
    for peer_answer in [false, true] {
        let root = temp_run_dir("suspension-answer-commit");
        let runs = root.join("runs");
        let generators =
            Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
        let service = test_service(vec![generators], runs.clone());
        let (reached, release) = gate_suspension_commit(runs.clone());
        let id = service
            .start_run(StartRun {
                generator_id: "ask-user".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(60), reached)
            .await
            .unwrap()
            .unwrap();
        assert!(
            service.inner.runs.try_write().is_err(),
            "suspension must serialize with local acceptance through its memory commit"
        );
        let run_dir = runs.join(&id);
        let journal_path = run_meta_dir(&run_dir).join("journal.jsonl");
        let state = engine::RunState::fold_journal(&journal_path).unwrap();
        let engine::Interaction::Question { question } = state.pending.unwrap() else {
            panic!("question expected")
        };
        let generation = state.pending_seq.unwrap();
        if peer_answer {
            // A different process does not share our map lock. Its acceptance
            // wins under the journal lock, without changing the generation.
            engine::JournalWriter::append_single_event_if(
                &journal_path,
                &id,
                "user_answered",
                json!({"question_id": question.id, "values": {"answer": "brief"}}),
                engine::JournalLimits::default(),
                None,
                |state| {
                    assert_eq!(state.pending_seq, Some(generation));
                    Ok(())
                },
            )
            .unwrap();
            release.send(()).unwrap();
        } else {
            let answering_service = service.clone();
            let answering_id = id.clone();
            let answer = tokio::spawn(async move {
                answering_service
                    .answer(
                        answering_id,
                        question.id,
                        AnswerPayload {
                            values: BTreeMap::from([("answer".into(), json!("brief"))]),
                        },
                    )
                    .await
            });
            release.send(()).unwrap();
            answer.await.unwrap().unwrap();
        }
        assert_eq!(
            wait_for_terminal_snapshot(&service, &id).await.state,
            RunStatus::Succeeded
        );
        let events = read_events_from_meta(&run_meta_dir(&run_dir)).unwrap();
        let answered = events
            .iter()
            .position(|e| e["t"] == "user_answered")
            .unwrap();
        assert!(
            !events[answered + 1..]
                .iter()
                .any(|e| e["t"] == "run_waiting"),
            "an answered generation must never be republished"
        );
        assert_eq!(
            events.iter().filter(|e| e["t"] == "user_answered").count(),
            1
        );
        assert_eq!(
            std::fs::read_to_string(run_workspace_dir(&run_dir).join("answer.txt")).unwrap(),
            "mode=brief"
        );
        drop(service);
        wait_for_runs_store_release(&runs).await;
        std::fs::remove_dir_all(root).unwrap();
    }
}
