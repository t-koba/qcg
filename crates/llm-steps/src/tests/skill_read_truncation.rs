use super::*;
use std::collections::BTreeMap;

/// Renders the skill fixture under the given context policy and returns the
/// final prompt plus every journaled `skill_read` event. `prompt_text`
/// becomes `prompt.j2` and `context` becomes the node's `context` param.
/// The manifest carries no byte bound in the control case; tight cases cap
/// the prompt so compaction must cut into the declared context.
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
    let prompt = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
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
fn skill_context_read_marks_a_compacted_segment_truncated() {
    let (prompt, events) = render_skill_prompt_with_limit(
        "max_context_bytes = 96\ncontext_overflow = \"truncate_tail\"",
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
        event["truncated"], true,
        "a segment compacted out of the final prompt must report truncation"
    );
}

#[test]
fn skill_context_read_marks_an_intact_segment_untruncated() {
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
        events[0]["truncated"], false,
        "an intact segment must not report truncation"
    );
    assert_eq!(events[0]["already_active"], false);
}

#[test]
fn duplicate_select_of_same_skill_flags_only_the_truncated_occurrence() {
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
            .all(|event| event["truncated"] == false),
        "without compaction both occurrences stay intact: {control_events:?}"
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
    let truncated: Vec<bool> = events
        .iter()
        .map(|event| event["truncated"].as_bool().unwrap_or(true))
        .collect();
    assert_eq!(
        truncated,
        vec![false, true],
        "occurrence ranges must stay distinct when segments are identical: {events:?}"
    );
}

#[test]
fn preexisting_copy_does_not_mask_a_truncated_append() {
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
    let limit = prefixed_control.len().saturating_sub(500);
    assert!(
        limit > 200,
        "the prefixed control prompt must dwarf the truncation slack: {limit}"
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
        events[0]["truncated"], true,
        "the appended occurrence range decides, not the surviving pre-existing copy: {events:?}"
    );
}
