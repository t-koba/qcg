use super::*;
use std::collections::BTreeMap;

/// Renders the skill fixture under the given context policy and returns the
/// final prompt plus every journaled `skill_read` event. `prompt_text`
/// becomes `prompt.j2` and `context` becomes the node's `context` param.
/// The manifest carries no byte bound in the control case; tight cases cap
/// the prompt so compaction must cut into the declared context.
///
/// The helper mirrors production dispatch: it renders the prompt, then
/// journals the pending reads as `build_request` success would. A locally
/// refused request never reaches the emit step, so it leaves no trace.
fn render_skill_prompt_generic(
    limit_toml: &str,
    prompt_text: &str,
    context: Value,
) -> (String, Vec<Value>) {
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
        "llm-skill-read-truncation-{}-{}",
        std::process::id(),
        uuid_suffix()
    )))
    .expect("fixture path should be UTF-8");
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("workspace")).expect("workspace should be created");
    std::fs::create_dir_all(root.join("meta")).expect("meta should be created");
    std::fs::write(
        root.join(contract::MANIFEST_FILE),
        format!(
            r#"
[generator]
id = "skill-read-truncation"
name = "Skill Read Truncation"
version = "0.1.0"

[llm]
model = {{ provider = "fake", model = "fake" }}
max_tokens = 2048
{limit_toml}

[[flow]]
id = "gen"
type = "llm.generate"

[flow.params]
prompt = "prompt.j2"

[resources.demo]
type = "skill"
path = "demo"
llm_visible = true
"#
        ),
    )
    .expect("manifest should be written");
    std::fs::write(root.join("prompt.j2"), prompt_text).expect("prompt should be written");
    let skill_dir = root.join("demo");
    std::fs::create_dir_all(&skill_dir).expect("skill directory should be created");
    std::fs::write(
        skill_dir.join("SKILL.md"),
        "---\nname: demo-skill\ndescription: Demo skill for truncation tracing.\n---\n\nFollow the demo skill instructions. This body is deliberately long so the formatted context segment dwarfs the tight byte limit. ".repeat(8),
    )
    .expect("skill should be written");
    let contract = Contract::load(root.clone()).expect("contract should load");
    let node: NodeDef = serde_json::from_value(json!({
        "id": "gen",
        "type": "llm.generate",
        "params": {
            "prompt": "prompt.j2",
            "context": context
        }
    }))
    .expect("node should deserialize");
    let run_id = format!(
        "skill-read-truncation-{}-{}",
        std::process::id(),
        uuid_suffix()
    );
    let journal_path = root.join("meta/journal.jsonl");
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("test context should build");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
    let ctx = engine::StepContext {
        run: &run,
        journal: &journal,
        vars: &mut vars,
        llm: None,
    };
    let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
    // Production emits only after `build_request` succeeds; the disposition
    // tests simulate that success here.
    crate::prompting::emit_pending_skill_reads(&ctx, &node, rendered.pending)
        .expect("skill_read emission should succeed");
    let prompt = rendered.text;
    drop(ctx);
    drop(journal);
    let events: Vec<Value> = std::fs::read_to_string(&journal_path)
        .expect("journal should be readable")
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| event.get("t").and_then(Value::as_str) == Some("skill_read"))
        .collect();
    let _ = std::fs::remove_dir_all(&root);
    (prompt, events)
}

/// Renders one skill instructions select under the given context policy and
/// returns the final prompt plus every journaled `skill_read` event. The
/// manifest carries no byte bound in the control case; the tight case caps
/// the prompt far below the formatted skill segment.
fn render_skill_prompt_with_limit(limit_toml: &str) -> (String, Vec<Value>) {
    render_skill_prompt_generic(
        limit_toml,
        "Use the demo skill.",
        json!([{ "resource": "demo", "select": "instructions" }]),
    )
}

fn duplicate_instructions_context() -> Value {
    json!([
        { "resource": "demo", "select": "instructions" },
        { "resource": "demo", "select": "instructions" }
    ])
}

#[test]
fn skill_context_read_marks_a_removed_segment_dropped() {
    // Tail truncation keeps `[0, hi)` with `hi = limit - marker_len`. The
    // skill occurrence starts after the base prompt plus the declared-context
    // header (~40 bytes), so a 48-byte limit keeps only the base head and
    // leaves zero overlap with the occurrence.
    let (prompt, events) = render_skill_prompt_with_limit(
        "max_context_bytes = 48\ncontext_overflow = \"truncate_tail\"",
    );
    assert_eq!(
        events.len(),
        1,
        "one skill read should be traced: {events:?}"
    );
    let event = &events[0];
    assert_eq!(event["resource"], "demo");
    assert_eq!(event["skill"], "demo-skill");
    assert_eq!(event["selector"], "instructions");
    assert!(
        prompt.contains("[CONTEXT_TRUNCATED]"),
        "the fixture limit must actually compact the prompt"
    );
    assert!(
        !prompt.contains("Follow the demo skill instructions"),
        "the skill segment must be cut from the prompt the model receives"
    );
    assert_eq!(
        event["exposure"], "dropped",
        "a segment compacted fully out of the final prompt must report dropped"
    );
}

#[test]
fn skill_context_read_marks_an_intact_segment_complete() {
    let (prompt, events) = render_skill_prompt_with_limit("");
    assert_eq!(
        events.len(),
        1,
        "one skill read should be traced: {events:?}"
    );
    assert!(
        prompt.contains("Follow the demo skill instructions"),
        "the control prompt must keep the skill segment"
    );
    assert_eq!(
        events[0]["exposure"], "complete",
        "an intact segment must report complete"
    );
    assert_eq!(events[0]["already_active"], false);
}

#[test]
fn skill_context_read_marks_a_partially_retained_segment_partial() {
    let single = json!([{ "resource": "demo", "select": "instructions" }]);
    let (control_prompt, _) =
        render_skill_prompt_generic("", "Use the demo skill.", single.clone());
    let anchor = "<context ref=\"resources.demo\"";
    let start = control_prompt
        .find(anchor)
        .expect("control prompt should contain the formatted segment");
    // Cut 100 bytes into the occurrence so the head survives and the tail
    // is removed: the overlap is non-empty but not complete.
    let marker_len = "\n[CONTEXT_TRUNCATED]\n".len();
    let limit = start + 100 + marker_len;
    let (prompt, events) = render_skill_prompt_generic(
        &format!("max_context_bytes = {limit}\ncontext_overflow = \"truncate_tail\""),
        "Use the demo skill.",
        single,
    );
    assert_eq!(
        events.len(),
        1,
        "one skill read should be traced: {events:?}"
    );
    assert!(
        prompt.contains("[CONTEXT_TRUNCATED]"),
        "the fixture limit must actually compact the prompt"
    );
    assert!(
        prompt.contains("Follow the demo skill instructions"),
        "the surviving head must keep skill text so content presence alone would mislead"
    );
    assert_eq!(
        events[0]["exposure"], "partial",
        "a segment cut partway must report partial: {events:?}"
    );
}

#[test]
fn duplicate_select_of_same_skill_reports_disposition_per_occurrence() {
    let context = duplicate_instructions_context();
    let (control_prompt, control_events) =
        render_skill_prompt_generic("", "Use the demo skill.", context.clone());
    assert_eq!(
        control_events.len(),
        2,
        "both identical selects should be traced: {control_events:?}"
    );
    assert!(
        control_events
            .iter()
            .all(|event| event["exposure"] == "complete"),
        "without compaction both occurrences stay complete: {control_events:?}"
    );
    let limit = control_prompt.len().saturating_sub(500);
    assert!(
        limit > 200,
        "the control prompt must dwarf the truncation slack: {limit}"
    );
    let (prompt, events) = render_skill_prompt_generic(
        &format!("max_context_bytes = {limit}\ncontext_overflow = \"truncate_tail\""),
        "Use the demo skill.",
        context,
    );
    assert_eq!(events.len(), 2, "both selects should be traced: {events:?}");
    assert!(
        prompt.contains("[CONTEXT_TRUNCATED]"),
        "the fixture limit must actually compact the prompt"
    );
    assert!(
        prompt.contains("Follow the demo skill instructions"),
        "the surviving first occurrence must keep the skill text in the prompt"
    );
    let exposures: Vec<&str> = events
        .iter()
        .map(|event| event["exposure"].as_str().unwrap_or("missing"))
        .collect();
    assert_eq!(
        exposures,
        vec!["complete", "partial"],
        "occurrence ranges must stay distinct when segments are identical: {events:?}"
    );
}

#[test]
fn preexisting_copy_does_not_mask_a_dropped_append() {
    let single = json!([{ "resource": "demo", "select": "instructions" }]);
    let (control_prompt, _) =
        render_skill_prompt_generic("", "Use the demo skill.", single.clone());
    let anchor = "<context ref=\"resources.demo\"";
    let start = control_prompt
        .find(anchor)
        .expect("control prompt should contain the formatted segment");
    let end_marker = "</context>\n";
    let end_rel = control_prompt[start..]
        .find(end_marker)
        .expect("control prompt should close the formatted segment")
        + end_marker.len();
    let segment = control_prompt[start..start + end_rel].to_string();
    assert!(
        segment.contains("Follow the demo skill instructions"),
        "the extracted segment must carry the skill body"
    );
    let (prefixed_control, _) = render_skill_prompt_generic("", &segment, single.clone());
    // Fully remove the appended occurrence: tail truncation keeps `[0, hi)`
    // with `hi = limit - marker_len`, so choose `limit` with `hi` at or
    // before the appended occurrence start. The base copy survives, proving
    // the disposition tracks the occurrence range, not content presence.
    let appended_start = prefixed_control
        .rfind(anchor)
        .expect("prefixed control should contain the appended segment");
    let marker_len = "\n[CONTEXT_TRUNCATED]\n".len();
    let limit = appended_start;
    assert!(
        limit > marker_len + 10 && limit < prefixed_control.len(),
        "the appended occurrence must be removable: start={appended_start} len={} limit={limit}",
        prefixed_control.len()
    );
    let (prompt, events) = render_skill_prompt_generic(
        &format!("max_context_bytes = {limit}\ncontext_overflow = \"truncate_tail\""),
        &segment,
        single,
    );
    assert_eq!(
        events.len(),
        1,
        "one skill read should be traced: {events:?}"
    );
    assert!(
        prompt.contains("[CONTEXT_TRUNCATED]"),
        "the fixture limit must actually compact the prompt"
    );
    assert!(
        prompt.contains(&segment),
        "the pre-existing base copy must survive so content presence alone would mislead"
    );
    assert_eq!(
        events[0]["exposure"], "dropped",
        "the appended occurrence range decides, not the surviving pre-existing copy: {events:?}"
    );
}

#[test]
fn locally_refused_request_emits_no_prompt_skill_read() {
    // The media file is missing, so `render_prompt` succeeds (the skill
    // context is readable) but `build_request` fails in local media
    // preparation before dispatch. Deferred emission must leave no
    // `skill_read` trace for the refused request.
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
        "llm-skill-read-refused-{}-{}",
        std::process::id(),
        uuid_suffix()
    )))
    .expect("fixture path should be UTF-8");
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("workspace")).expect("workspace should be created");
    std::fs::create_dir_all(root.join("meta")).expect("meta should be created");
    std::fs::write(
        root.join(contract::MANIFEST_FILE),
        r#"
[generator]
id = "skill-read-refused"
name = "Skill Read Refused"
version = "0.1.0"

[llm]
model = { provider = "fake", model = "fake" }
max_tokens = 2048
max_media_bytes = 1048576

[[flow]]
id = "gen"
type = "llm.generate"

[flow.params]
prompt = "prompt.j2"

[resources.demo]
type = "skill"
path = "demo"
llm_visible = true
"#,
    )
    .expect("manifest should be written");
    std::fs::write(root.join("prompt.j2"), "Use the demo skill.")
        .expect("prompt should be written");
    let skill_dir = root.join("demo");
    std::fs::create_dir_all(&skill_dir).expect("skill directory should be created");
    std::fs::write(
        skill_dir.join("SKILL.md"),
        "---\nname: demo-skill\ndescription: Demo skill for refusal tracing.\n---\n\nFollow the demo skill instructions.\n",
    )
    .expect("skill should be written");
    let contract = Contract::load(root.clone()).expect("contract should load");
    let node: NodeDef = serde_json::from_value(json!({
        "id": "gen",
        "type": "llm.generate",
        "params": {
            "prompt": "prompt.j2",
            "context": [{ "resource": "demo", "select": "instructions" }],
            "media": [{ "kind": "file", "path": "missing-media.bin", "media_type": "application/octet-stream" }]
        }
    }))
    .expect("node should deserialize");
    let run_id = format!(
        "skill-read-refused-{}-{}",
        std::process::id(),
        uuid_suffix()
    );
    let journal_path = root.join("meta/journal.jsonl");
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("test context should build");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    let runtime = llm::LlmRuntime::builtins();
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
        assert!(
            !rendered.pending.is_empty(),
            "the fixture must produce a pending skill read"
        );
        let request_result =
            crate::request::build_request(&ctx, &node, &runtime, rendered.text, None);
        let request = request_result.expect_err("missing media must refuse the request");
        assert!(
            !request.to_string().is_empty(),
            "refusal must carry a message"
        );
        // Deferred emission: the refused request never journals its
        // pending reads. Dropping `pending` without emitting is the
        // asserted behavior.
        drop(rendered.pending);
    }
    drop(journal);
    let events: Vec<Value> = std::fs::read_to_string(&journal_path)
        .expect("journal should be readable")
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| event.get("t").and_then(Value::as_str) == Some("skill_read"))
        .collect();
    assert!(
        events.is_empty(),
        "a locally refused request must emit no prompt skill_read: {events:?}"
    );
    // Control: the same fixture without the missing media builds and emits
    // one `complete` read, proving the refusal (not the fixture) suppressed
    // the event. Compare the captured request against the journal: the
    // request carries the skill text while the journal carries only identity.
    let control_node: NodeDef = serde_json::from_value(json!({
        "id": "gen",
        "type": "llm.generate",
        "params": {
            "prompt": "prompt.j2",
            "context": [{ "resource": "demo", "select": "instructions" }]
        }
    }))
    .expect("control node should deserialize");
    let control_run_id = format!(
        "skill-read-control-{}-{}",
        std::process::id(),
        uuid_suffix()
    );
    let control_journal_path = root.join("meta/control-journal.jsonl");
    let control_run = engine::RunContext::for_tests(
        control_run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        Contract::load(root.clone()).expect("contract should reload"),
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("control context should build");
    let control_journal =
        engine::JournalWriter::create(&control_journal_path, &control_run_id, false, None)
            .expect("control journal should open");
    let (request, control_events) = {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let ctx = engine::StepContext {
            run: &control_run,
            journal: &control_journal,
            vars: &mut vars,
            llm: None,
        };
        let rendered =
            crate::prompting::render_prompt(&ctx, &control_node).expect("control should render");
        let request =
            crate::request::build_request(&ctx, &control_node, &runtime, rendered.text, None)
                .expect("control request should build");
        crate::prompting::emit_pending_skill_reads(&ctx, &control_node, rendered.pending)
            .expect("control emission should succeed");
        let events: Vec<Value> = std::fs::read_to_string(&control_journal_path)
            .map(|text| {
                text.lines()
                    .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                    .filter(|event| event.get("t").and_then(Value::as_str) == Some("skill_read"))
                    .collect()
            })
            .unwrap_or_default();
        (request, events)
    };
    drop(control_journal);
    assert_eq!(
        control_events.len(),
        1,
        "control request should journal one skill read: {control_events:?}"
    );
    assert_eq!(control_events[0]["exposure"], "complete");
    let request_text = serde_json::to_string(&request).expect("request should serialize");
    assert!(
        request_text.contains("Follow the demo skill instructions"),
        "the captured request must carry the skill text"
    );
    let journal_text =
        serde_json::to_string(&control_events[0]).expect("journal event should serialize");
    assert!(
        !journal_text.contains("Follow the demo skill instructions"),
        "the journal must carry identity only, never instruction bytes"
    );
    let _ = std::fs::remove_dir_all(&root);
}
