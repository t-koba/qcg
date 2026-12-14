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
    // Production emits only after the request-level context check inside
    // `complete_llm` succeeds; the disposition tests simulate that success
    // here by emitting directly after a successful render.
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
        "---\nname: demo-skill\ndescription: Demo skill for refusal tracing.\n---\n\nFollow the demo skill instructions. This body is deliberately long so the formatted context segment dwarfs the tight byte limit. ".repeat(8),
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

/// Capturing provider for the request-level emission tests: it records the
/// exact request `complete_llm` dispatches (post request-level compaction)
/// and counts dispatches, so the tests can prove no request was sent or
/// compare the journal against the final message content.
struct CaptureProvider {
    calls: std::sync::atomic::AtomicUsize,
    captured: std::sync::Mutex<Option<llm::ChatRequest>>,
}

#[async_trait::async_trait]
impl llm::LlmProvider for CaptureProvider {
    fn id(&self) -> &str {
        "fake"
    }
    fn capabilities(&self) -> llm::Capabilities {
        llm::Capabilities::default()
    }
    async fn complete(
        &self,
        request: llm::ChatRequest,
    ) -> Result<llm::ChatResponse, llm::LlmError> {
        use std::sync::atomic::Ordering;
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.captured.lock().unwrap() = Some(request);
        Ok(llm::ChatResponse {
            content: vec![llm::ChatContent::Text("done".into())],
            usage: llm::TokenUsage::default(),
            stop: llm::StopReason::EndTurn,
            provider_state: None,
            web_search: None,
        })
    }
}

/// Builds the skill fixture under the given context policy, renders the
/// prompt, and measures the prompt bytes, the single pending occurrence
/// range, and the serialized request bytes — without dispatching. The
/// request-level tests use these sizes to pick a byte limit that the
/// render-time check passes but the serialized request exceeds.
fn probe_skill_sizes(limit_toml: &str) -> (usize, usize, usize, usize) {
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
        "llm-skill-read-probe-{}-{}",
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
id = "skill-read-probe"
name = "Skill Read Probe"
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
    let run_id = format!("skill-read-probe-{}-{}", std::process::id(), uuid_suffix());
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("test context should build");
    let journal_path = root.join("meta/journal.jsonl");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    let runtime = llm::LlmRuntime::builtins();
    let sizes = {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
        assert_eq!(
            rendered.pending.len(),
            1,
            "the fixture must produce one pending skill read"
        );
        let occurrence = (rendered.pending[0].start, rendered.pending[0].end);
        let prompt_len = rendered.text.len();
        let request = crate::request::build_request(&ctx, &node, &runtime, rendered.text, None)
            .expect("probe request should build");
        let request_len = serde_json::to_vec(&request)
            .expect("request should serialize")
            .len();
        (prompt_len, occurrence.0, occurrence.1, request_len)
    };
    drop(journal);
    let _ = std::fs::remove_dir_all(&root);
    sizes
}

fn read_skill_read_events(journal_path: &camino::Utf8PathBuf) -> Vec<Value> {
    std::fs::read_to_string(journal_path)
        .expect("journal should be readable")
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| event.get("t").and_then(Value::as_str) == Some("skill_read"))
        .collect()
}

/// A prompt that fits the render-time text limit can still exceed the
/// request-level limit once envelope, framing, and option bytes are added.
/// With the overflow policy at `error` that request must be rejected before
/// dispatch — and the rejection must journal no `skill_read`, exactly like
/// a `build_request` refusal.
#[tokio::test]
async fn request_overflow_rejection_emits_no_skill_read() {
    let (prompt_len, _, _, request_len) = probe_skill_sizes("");
    assert!(
        request_len > prompt_len + 100,
        "the envelope must push the serialized request past the prompt size: prompt={prompt_len} request={request_len}"
    );
    let limit = prompt_len + (request_len - prompt_len) / 2;
    assert!(
        prompt_len <= limit && limit < request_len,
        "the limit must pass render but fail the request check: prompt={prompt_len} limit={limit} request={request_len}"
    );

    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
        "llm-skill-read-request-refused-{}-{}",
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
id = "skill-read-request-refused"
name = "Skill Read Request Refused"
version = "0.1.0"

[llm]
model = {{ provider = "fake", model = "fake" }}
max_tokens = 2048
max_context_bytes = {limit}
context_overflow = "error"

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
        "---\nname: demo-skill\ndescription: Demo skill for refusal tracing.\n---\n\nFollow the demo skill instructions. This body is deliberately long so the formatted context segment dwarfs the tight byte limit. ".repeat(8),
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
        "skill-read-request-refused-{}-{}",
        std::process::id(),
        uuid_suffix()
    );
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("test context should build");
    let journal_path = root.join("meta/journal.jsonl");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    let runtime = llm::LlmRuntime::builtins();
    let provider = std::sync::Arc::new(CaptureProvider {
        calls: std::sync::atomic::AtomicUsize::new(0),
        captured: std::sync::Mutex::new(None),
    });
    let gateway = engine::LlmGateway::new(
        provider.clone(),
        &run.secrets,
        &journal,
        run.cancellation.clone(),
        policy::LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: None,
            require_pricing: false,
        },
        vec![],
    );
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: Some(gateway),
        };
        let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
        assert!(
            !rendered.pending.is_empty(),
            "the fixture must produce a pending skill read"
        );
        // The render-time text check passes at this limit; only the
        // request-level check (envelope bytes included) overflows.
        assert!(
            rendered.text.len() <= limit,
            "the render-time check must pass: {} > {limit}",
            rendered.text.len()
        );
        let result = crate::completion::complete_text_with_prompt(
            &mut ctx,
            &node,
            &runtime,
            None,
            rendered.text,
            rendered.pending,
            0,
        )
        .await;
        let error = match result {
            Ok(_) => panic!("request-level overflow must reject the dispatch"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("request context byte limit exceeded"),
            "the rejection must come from the request-level check: {error}"
        );
    }
    drop(journal);
    assert_eq!(
        provider.calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the rejected request must never reach the provider"
    );
    let events = read_skill_read_events(&journal_path);
    assert!(
        events.is_empty(),
        "a request rejected at the request limit must journal no skill_read: {events:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// Derives the expected `skill_read` exposure for a tail-truncated final
/// message from the captured bytes alone: the kept head length decides
/// whether the occurrence `[start, end)` survived intact, was cut, or is
/// gone. This mirrors the production mapping without sharing its code, so
/// the test proves the journal matches the dispatched content.
fn expected_tail_exposure(
    prompt: &str,
    start: usize,
    end: usize,
    final_content: &str,
) -> &'static str {
    const MARKER: &str = "\n[CONTEXT_TRUNCATED]\n";
    if final_content == prompt {
        return "complete";
    }
    if final_content == MARKER {
        return "dropped";
    }
    let Some(prefix) = final_content.strip_suffix(MARKER) else {
        panic!("the tail-compacted message must end with the marker: {final_content:?}");
    };
    assert_eq!(
        prompt.get(..prefix.len()),
        Some(prefix),
        "the kept head must be a prefix of the prompt"
    );
    if end <= prefix.len() {
        "complete"
    } else if start >= prefix.len() {
        "dropped"
    } else {
        "partial"
    }
}

/// When the request-level check compacts (rather than rejects) the prompt
/// message, the journaled `skill_read` disposition must match the final
/// dispatched message content — not the render-time prompt.
#[tokio::test]
async fn request_compaction_remaps_exposure_against_final_message() {
    const MARKER_LEN: usize = "\n[CONTEXT_TRUNCATED]\n".len();
    let (prompt_len, start, end, request_len) = probe_skill_sizes("");
    assert!(
        end - start > 300,
        "the occurrence must be long enough to cut into: [{start}, {end})"
    );
    // Aim the request-level tail truncation just inside the occurrence end
    // so the surviving head keeps most of the segment but not all of it.
    let target = end - 50;
    let limit = request_len - (prompt_len - target) - MARKER_LEN;
    assert!(
        limit > prompt_len,
        "the render-time check must pass so only the request level compacts: prompt={prompt_len} limit={limit} request={request_len}"
    );

    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
        "llm-skill-read-request-compacted-{}-{}",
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
id = "skill-read-request-compacted"
name = "Skill Read Request Compacted"
version = "0.1.0"

[llm]
model = {{ provider = "fake", model = "fake" }}
max_tokens = 2048
max_context_bytes = {limit}
context_overflow = "truncate_tail"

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
        "skill-read-request-compacted-{}-{}",
        std::process::id(),
        uuid_suffix()
    );
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("test context should build");
    let journal_path = root.join("meta/journal.jsonl");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    let runtime = llm::LlmRuntime::builtins();
    let provider = std::sync::Arc::new(CaptureProvider {
        calls: std::sync::atomic::AtomicUsize::new(0),
        captured: std::sync::Mutex::new(None),
    });
    let gateway = engine::LlmGateway::new(
        provider.clone(),
        &run.secrets,
        &journal,
        run.cancellation.clone(),
        policy::LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: None,
            require_pricing: false,
        },
        vec![],
    );
    let prompt_text = {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: Some(gateway),
        };
        let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
        assert_eq!(
            rendered.text.len(),
            prompt_len,
            "the render-time check must pass uncompacted"
        );
        assert_eq!(rendered.pending.len(), 1);
        assert_eq!(
            (rendered.pending[0].start, rendered.pending[0].end),
            (start, end)
        );
        let prompt_text = rendered.text.clone();
        let text = crate::completion::complete_text_with_prompt(
            &mut ctx,
            &node,
            &runtime,
            None,
            rendered.text,
            rendered.pending,
            0,
        )
        .await
        .expect("the compacted request should dispatch");
        assert_eq!(text.text, "done");
        prompt_text
    };
    drop(journal);
    assert_eq!(
        provider.calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the compacted request must dispatch exactly once"
    );
    let captured = provider
        .captured
        .lock()
        .unwrap()
        .take()
        .expect("request should be captured");
    assert_eq!(captured.messages.len(), 1);
    let final_content = captured.messages[0].content.as_str();
    assert_ne!(
        final_content, prompt_text,
        "the request-level check must actually compact the message"
    );
    let expected = expected_tail_exposure(&prompt_text, start, end, final_content);
    assert!(
        matches!(expected, "partial" | "dropped"),
        "the targeted cut must land inside the occurrence: kept={} occurrence=[{start}, {end})",
        final_content.len() - MARKER_LEN
    );
    let events = read_skill_read_events(&journal_path);
    assert_eq!(
        events.len(),
        1,
        "one skill read should be traced: {events:?}"
    );
    assert_eq!(
        events[0]["exposure"], expected,
        "the journaled disposition must match the captured final content"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// Builds the identical skill fixture the three gateway-boundary tests
/// share: prompt `Use the demo skill.` plus one skill-instructions select,
/// with no context bound so only the gateway outcome differs between them.
fn skill_boundary_fixture(tag: &str) -> (camino::Utf8PathBuf, Contract, NodeDef) {
    let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
        "llm-skill-read-gateway-{tag}-{}-{}",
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
id = "skill-read-gateway"
name = "Skill Read Gateway"
version = "0.1.0"

[llm]
model = { provider = "fake", model = "fake" }
max_tokens = 2048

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
        "---\nname: demo-skill\ndescription: Demo skill for gateway tracing.\n---\n\nFollow the demo skill instructions. This body is deliberately long so the formatted context segment is stable across the three boundary runs. ".repeat(8),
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
    (root, contract, node)
}

/// A fresh provider success journals exactly one `complete` skill_read:
/// the identical prompt all three boundary tests share, admitted normally.
#[tokio::test]
async fn gateway_fresh_success_emits_one_complete_skill_read() {
    use std::sync::atomic::Ordering;
    let (root, contract, node) = skill_boundary_fixture("fresh");
    let run_id = format!(
        "skill-read-gateway-fresh-{}-{}",
        std::process::id(),
        uuid_suffix()
    );
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("test context should build");
    let journal_path = root.join("meta/journal.jsonl");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    let runtime = llm::LlmRuntime::builtins();
    let provider = std::sync::Arc::new(CaptureProvider {
        calls: std::sync::atomic::AtomicUsize::new(0),
        captured: std::sync::Mutex::new(None),
    });
    let gateway = engine::LlmGateway::new(
        provider.clone(),
        &run.secrets,
        &journal,
        run.cancellation.clone(),
        policy::LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: None,
            require_pricing: false,
        },
        vec![],
    );
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: Some(gateway),
        };
        let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
        assert_eq!(
            rendered.pending.len(),
            1,
            "the fixture must produce one pending read"
        );
        let text = crate::completion::complete_text_with_prompt(
            &mut ctx,
            &node,
            &runtime,
            None,
            rendered.text,
            rendered.pending,
            0,
        )
        .await
        .expect("the admitted request should dispatch");
        assert_eq!(text.text, "done");
    }
    drop(journal);
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        1,
        "the admitted request must reach the provider exactly once"
    );
    let events = read_skill_read_events(&journal_path);
    assert_eq!(
        events.len(),
        1,
        "one skill read should be traced: {events:?}"
    );
    assert_eq!(events[0]["exposure"], "complete");
    assert_eq!(events[0]["resource"], "demo");
    assert_eq!(events[0]["skill"], "demo-skill");
    let _ = std::fs::remove_dir_all(&root);
}

/// A gateway admission refusal happens after the request-level context
/// check but before any provider attempt (token budget `max_tokens: 1`
/// cannot cover the estimated reservation), so it journals no skill_read
/// and never reaches the provider.
#[tokio::test]
async fn gateway_admission_refusal_emits_no_skill_read() {
    use std::sync::atomic::Ordering;
    let (root, contract, node) = skill_boundary_fixture("refused");
    let run_id = format!(
        "skill-read-gateway-refused-{}-{}",
        std::process::id(),
        uuid_suffix()
    );
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("test context should build");
    let journal_path = root.join("meta/journal.jsonl");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    let runtime = llm::LlmRuntime::builtins();
    let provider = std::sync::Arc::new(CaptureProvider {
        calls: std::sync::atomic::AtomicUsize::new(0),
        captured: std::sync::Mutex::new(None),
    });
    let gateway = engine::LlmGateway::new(
        provider.clone(),
        &run.secrets,
        &journal,
        run.cancellation.clone(),
        policy::LlmCostBudget {
            max_tokens: Some(1),
            max_cost_microusd: None,
            require_pricing: false,
        },
        vec![],
    );
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: Some(gateway),
        };
        let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
        assert_eq!(
            rendered.pending.len(),
            1,
            "the fixture must produce one pending read"
        );
        let result = crate::completion::complete_text_with_prompt(
            &mut ctx,
            &node,
            &runtime,
            None,
            rendered.text,
            rendered.pending,
            0,
        )
        .await;
        let error = match result {
            Ok(_) => panic!("the admission refusal must fail the completion"),
            Err(error) => error,
        };
        assert!(
            matches!(error, engine::StepError::BudgetExceeded { .. }),
            "the refusal must come from gateway admission, not the request check: {error:?}"
        );
    }
    drop(journal);
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        0,
        "the refused request must never reach the provider"
    );
    let events = read_skill_read_events(&journal_path);
    assert!(
        events.is_empty(),
        "a gateway admission refusal must journal no skill_read: {events:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A memo hit replays an already-recorded exposure without dispatching the
/// provider, so the second identical completion journals no new skill_read
/// while the provider call count stays at one.
#[tokio::test]
async fn gateway_memo_reuse_emits_no_second_skill_read() {
    use std::sync::atomic::Ordering;
    let (root, contract, node) = skill_boundary_fixture("memo");
    let run_id = format!(
        "skill-read-gateway-memo-{}-{}",
        std::process::id(),
        uuid_suffix()
    );
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("test context should build");
    let journal_path = root.join("meta/journal.jsonl");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    let runtime = llm::LlmRuntime::builtins();
    let provider = std::sync::Arc::new(CaptureProvider {
        calls: std::sync::atomic::AtomicUsize::new(0),
        captured: std::sync::Mutex::new(None),
    });
    // First completion records the memo; the replay gateway below serves
    // the identical request from it.
    let recording = engine::LlmGateway::new(
        provider.clone(),
        &run.secrets,
        &journal,
        run.cancellation.clone(),
        policy::LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: None,
            require_pricing: false,
        },
        vec![],
    )
    .with_reuse(true, None, &root.join("meta"));
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: Some(recording),
        };
        let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
        crate::completion::complete_text_with_prompt(
            &mut ctx,
            &node,
            &runtime,
            None,
            rendered.text,
            rendered.pending,
            0,
        )
        .await
        .expect("the first completion should dispatch");
    }
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        1,
        "the first completion must reach the provider exactly once"
    );
    assert_eq!(
        read_skill_read_events(&journal_path).len(),
        1,
        "the first completion journals its fresh exposure"
    );
    // Index the recorded memo as a reuse source: the memo event plus a
    // synthetic success marker for this node, mirroring a finished source
    // run whose response may be replayed.
    let mut source_events: Vec<Value> = std::fs::read_to_string(&journal_path)
        .expect("journal should be readable")
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect();
    assert!(
        source_events
            .iter()
            .any(|event| event.get("t").and_then(Value::as_str) == Some("llm_memo")),
        "the first completion must record a memo: {source_events:?}"
    );
    source_events.push(json!({"t": "step_finished", "node": "gen", "status": "success"}));
    let source = std::sync::Arc::new(engine::ReuseSource::from_events(
        &run_id,
        &root.join("meta"),
        &source_events,
    ));
    let replay = engine::LlmGateway::new(
        provider.clone(),
        &run.secrets,
        &journal,
        run.cancellation.clone(),
        policy::LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: None,
            require_pricing: false,
        },
        vec![],
    )
    .with_reuse(true, Some(source), &root.join("meta"));
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: Some(replay),
        };
        let rendered =
            crate::prompting::render_prompt(&ctx, &node).expect("replay prompt should render");
        assert_eq!(
            rendered.pending.len(),
            1,
            "the replay must carry the same pending read"
        );
        let text = crate::completion::complete_text_with_prompt(
            &mut ctx,
            &node,
            &runtime,
            None,
            rendered.text,
            rendered.pending,
            0,
        )
        .await
        .expect("the memo hit should succeed without dispatching");
        assert_eq!(text.text, "done");
    }
    drop(journal);
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        1,
        "the memo hit must not dispatch the provider again"
    );
    let events = read_skill_read_events(&journal_path);
    assert_eq!(
        events.len(),
        1,
        "the memo hit must journal no second skill_read: {events:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A provider that completes one fresh hosted-search segment and then
/// fails the continuation: the first `complete` returns a paused
/// Anthropic turn, the second returns a provider error whose response
/// never arrives. The gateway must report the confirmed first segment
/// while never claiming anything about the failed attempt.
struct PauseThenFailProvider {
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl llm::LlmProvider for PauseThenFailProvider {
    fn id(&self) -> &str {
        "fake"
    }
    fn capabilities(&self) -> llm::Capabilities {
        llm::Capabilities {
            web_search: true,
            ..Default::default()
        }
    }
    fn hosted_search_dispatch_guard(&self, provider: &str) -> bool {
        provider == "fake"
    }
    async fn complete(
        &self,
        request: llm::ChatRequest,
    ) -> Result<llm::ChatResponse, llm::LlmError> {
        use std::sync::atomic::Ordering;
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call > 0 {
            return Err(llm::LlmError::new("continuation failed"));
        }
        Ok(llm::ChatResponse {
            content: vec![llm::ChatContent::Text("partial".into())],
            usage: llm::TokenUsage {
                input: 10,
                output: 5,
                ..Default::default()
            },
            stop: llm::StopReason::PauseTurn,
            provider_state: Some(json!([{
                "type": "qcg.anthropic_messages",
                "provider": request.provider,
                "model": request.model,
                "paused": true,
                "turn_open": true,
                "blocks": [
                    {"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {"query": "query"}}
                ]
            }])),
            web_search: None,
        })
    }
}

/// A hosted-search turn whose first segment completes and whose
/// continuation then fails still journals the confirmed exposure: the
/// provider definitely received the prompt for the first segment, so
/// one `complete` skill_read is journaled even though the completion
/// itself errors. The failed continuation attempt contributes no
/// exposure claim — only its missing response is absent.
#[tokio::test]
async fn gateway_pause_then_continuation_failure_still_emits_skill_read() {
    use std::sync::atomic::Ordering;
    let (root, contract, node) = skill_boundary_fixture("pause-fail");
    let run_id = format!(
        "skill-read-gateway-pause-fail-{}-{}",
        std::process::id(),
        uuid_suffix()
    );
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("test context should build");
    let journal_path = root.join("meta/journal.jsonl");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    let provider = std::sync::Arc::new(PauseThenFailProvider {
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let gateway = engine::LlmGateway::new(
        provider.clone(),
        &run.secrets,
        &journal,
        run.cancellation.clone(),
        policy::LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: None,
            require_pricing: false,
        },
        vec![],
    );
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: Some(gateway),
        };
        let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
        assert_eq!(
            rendered.pending.len(),
            1,
            "the fixture must produce one pending read"
        );
        // The production request carries the provider's own hosted search;
        // the paused first segment then resumes on a pinned continuation.
        let request = llm::ChatRequest {
            provider: "fake".into(),
            model: "fake".into(),
            system: None,
            messages: vec![llm::ChatMessage::text("user", rendered.text.clone())],
            tools: Vec::new(),
            response_schema: None,
            structured_output: model::StructuredOutputMode::Auto,
            temperature: None,
            top_p: None,
            max_tokens: 2048,
            stop_sequences: Vec::new(),
            seed: None,
            reasoning_effort: None,
            tool_choice: None,
            parallel_tool_calls: None,
            verbosity: None,
            stream: false,
            prompt_cache: llm::PromptCache::Off,
            cache_write: llm::CacheWritePolicy::Allow,
            cache_retention: None,
            provider_web_search: Some(model::ProviderWebSearch::default()),
        };
        let pending = crate::completion::PendingPromptReads {
            reads: rendered.pending,
            prompt: &rendered.text,
        };
        let result =
            crate::completion::complete_llm(&ctx, &node, request, pending, |_| json!(null)).await;
        let error = match result {
            Ok(_) => panic!("the failed continuation must fail the completion"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("continuation failed"),
            "the failure must come from the continuation attempt: {error:?}"
        );
    }
    drop(journal);
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        2,
        "both the paused segment and its continuation must dispatch"
    );
    let events = read_skill_read_events(&journal_path);
    assert_eq!(
        events.len(),
        1,
        "the confirmed first segment must journal its exposure: {events:?}"
    );
    assert_eq!(events[0]["exposure"], "complete");
    assert_eq!(events[0]["resource"], "demo");
    assert_eq!(events[0]["skill"], "demo-skill");
    let _ = std::fs::remove_dir_all(&root);
}

/// A provider that reports billable usage far above the run token budget:
/// the fresh response is received, then post-usage enforcement rejects it.
struct OverBudgetProvider {
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl llm::LlmProvider for OverBudgetProvider {
    fn id(&self) -> &str {
        "fake"
    }
    fn capabilities(&self) -> llm::Capabilities {
        llm::Capabilities::default()
    }
    async fn complete(
        &self,
        _request: llm::ChatRequest,
    ) -> Result<llm::ChatResponse, llm::LlmError> {
        use std::sync::atomic::Ordering;
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(llm::ChatResponse {
            content: vec![llm::ChatContent::Text("done".into())],
            usage: llm::TokenUsage {
                input: 1_000_000,
                output: 0,
                ..Default::default()
            },
            stop: llm::StopReason::EndTurn,
            provider_state: None,
            web_search: None,
        })
    }
}

/// A single-segment fresh response that fails post-usage budget enforcement
/// still journals the confirmed exposure: the provider received the
/// skill-bearing prompt before settlement rejected the usage, so one
/// `complete` skill_read is journaled even though the completion errors.
#[tokio::test]
async fn gateway_single_segment_settlement_failure_still_emits_skill_read() {
    use std::sync::atomic::Ordering;
    let (root, contract, node) = skill_boundary_fixture("settle-fail");
    let run_id = format!(
        "skill-read-gateway-settle-fail-{}-{}",
        std::process::id(),
        uuid_suffix()
    );
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("test context should build");
    let journal_path = root.join("meta/journal.jsonl");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    let runtime = llm::LlmRuntime::builtins();
    let provider = std::sync::Arc::new(OverBudgetProvider {
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    // Admission estimate (~serialized request/4 + 2048) stays well below
    // 10_000, while the reported 1M input fails post-usage enforcement.
    let gateway = engine::LlmGateway::new(
        provider.clone(),
        &run.secrets,
        &journal,
        run.cancellation.clone(),
        policy::LlmCostBudget {
            max_tokens: Some(10_000),
            max_cost_microusd: None,
            require_pricing: false,
        },
        vec![],
    );
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: Some(gateway),
        };
        let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
        assert_eq!(
            rendered.pending.len(),
            1,
            "the fixture must produce one pending read"
        );
        let result = crate::completion::complete_text_with_prompt(
            &mut ctx,
            &node,
            &runtime,
            None,
            rendered.text,
            rendered.pending,
            0,
        )
        .await;
        let error = match result {
            Ok(_) => panic!("post-usage enforcement must fail the completion"),
            Err(error) => error,
        };
        assert!(
            matches!(error, engine::StepError::BudgetExceeded { .. }),
            "the failure must come from post-usage budget enforcement: {error:?}"
        );
    }
    drop(journal);
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        1,
        "the admitted request must reach the provider exactly once"
    );
    let events = read_skill_read_events(&journal_path);
    assert_eq!(
        events.len(),
        1,
        "the received-but-settlement-failed segment must journal its exposure: {events:?}"
    );
    assert_eq!(events[0]["exposure"], "complete");
    assert_eq!(events[0]["resource"], "demo");
    assert_eq!(events[0]["skill"], "demo-skill");
    let _ = std::fs::remove_dir_all(&root);
}

struct TransportFailProvider {
    send_delta: bool,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl llm::LlmProvider for TransportFailProvider {
    fn id(&self) -> &str {
        "fake"
    }
    fn capabilities(&self) -> llm::Capabilities {
        llm::Capabilities {
            streaming: true,
            ..Default::default()
        }
    }
    async fn stream(
        &self,
        request: llm::ChatRequest,
        events: tokio::sync::mpsc::Sender<llm::ChatStreamEvent>,
    ) -> Result<(), llm::LlmError> {
        if self.send_delta {
            events
                .send(llm::ChatStreamEvent::TextDelta {
                    text: "partial".into(),
                })
                .await
                .unwrap();
        }
        self.complete(request).await.map(|_| ())
    }
    async fn complete(
        &self,
        _request: llm::ChatRequest,
    ) -> Result<llm::ChatResponse, llm::LlmError> {
        use std::sync::atomic::Ordering;
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(llm::LlmError::new("transport failed"))
    }
}

/// An undelivered first attempt journals no `skill_read`: without a
/// received segment response there is no confirmed exposure.
#[tokio::test]
async fn gateway_undelivered_attempt_emits_no_skill_read() {
    assert!(failed_transport_reads(false, false).await.is_empty());
}

#[tokio::test]
async fn gateway_stream_error_before_output_emits_no_skill_read() {
    assert!(failed_transport_reads(true, false).await.is_empty());
}

#[tokio::test]
async fn gateway_stream_delta_then_disconnect_emits_one_skill_read() {
    let events = failed_transport_reads(true, true).await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["exposure"], "complete");
    assert_eq!(events[0]["resource"], "demo");
}

async fn failed_transport_reads(stream: bool, send_delta: bool) -> Vec<Value> {
    use std::sync::atomic::Ordering;
    let (root, contract, mut node) = skill_boundary_fixture("undelivered");
    node.params.insert(
        "request".into(),
        serde_json::from_value(json!({"stream": stream})).unwrap(),
    );
    let run_id = format!(
        "skill-read-gateway-undelivered-{}-{}",
        std::process::id(),
        uuid_suffix()
    );
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("test context should build");
    let journal_path = root.join("meta/journal.jsonl");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    let runtime = llm::LlmRuntime::builtins();
    let provider = std::sync::Arc::new(TransportFailProvider {
        send_delta,
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let gateway = engine::LlmGateway::new(
        provider.clone(),
        &run.secrets,
        &journal,
        run.cancellation.clone(),
        policy::LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: None,
            require_pricing: false,
        },
        vec![],
    );
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: Some(gateway),
        };
        let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
        assert_eq!(
            rendered.pending.len(),
            1,
            "the fixture must produce one pending read"
        );
        let result = crate::completion::complete_text_with_prompt(
            &mut ctx,
            &node,
            &runtime,
            None,
            rendered.text,
            rendered.pending,
            0,
        )
        .await;
        let error = result.err().expect("transport failure");
        assert!(error.to_string().contains("transport failed"), "{error}");
    }
    drop(journal);
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        1,
        "the attempt must reach the provider exactly once"
    );
    let events = read_skill_read_events(&journal_path);
    let _ = std::fs::remove_dir_all(&root);
    events
}

/// HTTP decoder regression for the gateway usage-exposure rule: a streaming
/// call that receives validated positive input usage but no delta or
/// completion and then ends abnormally must still journal its pending skill
/// read and surface the original completion failure. The gateway-only test
/// covers this with a substituted provider; this exercises the real HTTP SSE
/// decoder path end to end.
#[tokio::test]
async fn http_usage_only_disconnect_still_records_skill_exposure() {
    use std::io::{Read, Write};
    // Bind first so the loopback provider address is known before the
    // registry, fixture, and gateway are built.
    let listener =
        std::net::TcpListener::bind("127.0.0.1:0").expect("loopback listener should bind");
    let address = listener
        .local_addr()
        .expect("listener address should resolve");
    // Valid positive input usage, no content delta, no terminal chunk: the
    // server closes the stream abnormally right after the usage event.
    let usage_chunk =
        serde_json::json!({"usage": {"prompt_tokens": 7, "completion_tokens": 0}}).to_string();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("LLM request should connect");
        let mut buffer = [0_u8; 8192];
        let _ = stream.read(&mut buffer);
        let body = format!("data: {usage_chunk}\n\n");
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n{body}"
        );
        stream
            .write_all(response.as_bytes())
            .expect("usage-only SSE should write");
        // Drop the socket without `[DONE]` or a finish chunk: abnormal end.
    });
    let base_url = format!("http://{address}");
    // Real HTTP transport through the provider registry: the router owns the
    // loopback `HttpProvider`, so both validation (`LlmRuntime`) and dispatch
    // (`LlmGateway`) traverse the same production path as a live call.
    let runtime = llm::LlmRouter::parse_text(&format!(
        "\n[[provider]]\nid = \"loopback\"\napi = \"chat_completions\"\nbase_url = \"{base_url}\"\nretry_attempts = 1\ntimeout_seconds = 30\ncapabilities = {{ streaming = true }}\n",
    ))
    .expect("loopback registry should parse")
    .into_runtime();
    let (root, contract, mut node) = skill_boundary_fixture("http-usage-disconnect");
    node.params.insert(
        "request".into(),
        serde_json::from_value(json!({"stream": true})).unwrap(),
    );
    node.params.insert(
        "model".into(),
        serde_json::from_value(json!({"provider": "loopback", "model": "loopback-model"})).unwrap(),
    );
    let run_id = format!(
        "skill-read-http-usage-disconnect-{}-{}",
        std::process::id(),
        uuid_suffix()
    );
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("test context should build");
    let journal_path = root.join("meta/journal.jsonl");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    let gateway = engine::LlmGateway::new(
        runtime.provider.clone(),
        &run.secrets,
        &journal,
        run.cancellation.clone(),
        policy::LlmCostBudget {
            max_tokens: None,
            max_cost_microusd: None,
            require_pricing: false,
        },
        vec![],
    );
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: Some(gateway),
        };
        let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
        assert_eq!(
            rendered.pending.len(),
            1,
            "the fixture must produce one pending skill read"
        );
        let result = crate::completion::complete_text_with_prompt(
            &mut ctx,
            &node,
            &runtime,
            None,
            rendered.text,
            rendered.pending,
            0,
        )
        .await;
        let error = result.err().expect("usage-only disconnect must fail");
        assert!(
            error
                .to_string()
                .contains("did not include text or tool calls"),
            "the original HTTP completion failure must surface, got: {error}"
        );
    }
    drop(journal);
    server.join().expect("usage-only SSE server should finish");
    let events = read_skill_read_events(&journal_path);
    assert_eq!(
        events.len(),
        1,
        "the usage-evidenced disconnect must journal one skill_read: {events:?}"
    );
    assert_eq!(events[0]["exposure"], "complete");
    assert_eq!(events[0]["resource"], "demo");
    assert_eq!(events[0]["skill"], "demo-skill");
    let _ = std::fs::remove_dir_all(&root);
}
