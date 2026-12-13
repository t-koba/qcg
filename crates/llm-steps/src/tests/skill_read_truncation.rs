use super::*;
use std::collections::BTreeMap;

/// Renders one skill instructions select under the given context policy and
/// returns the final prompt plus every journaled `skill_read` event. The
/// manifest carries no byte bound in the control case; the tight case caps
/// the prompt far below the formatted skill segment.
fn render_skill_prompt_with_limit(limit_toml: &str) -> (String, Vec<Value>) {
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
    std::fs::write(root.join("prompt.j2"), "Use the demo skill.")
        .expect("prompt should be written");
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
            "context": [{ "resource": "demo", "select": "instructions" }]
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
