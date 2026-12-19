use super::*;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

/// The truncation marker `manage_context_limits` splices into a compacted
/// prompt; its length participates in the kept-window computation.
const TRUNCATION_MARKER: &str = "\n[CONTEXT_TRUNCATED]\n";

/// Opening tag of the declared skill segment in the rendered prompt.
const SKILL_SEGMENT_ANCHOR: &str = "<context ref=\"resources.demo\"";

/// Closing tag of one declared context segment.
const CONTEXT_SEGMENT_END: &str = "</context>\n";

/// The skill fixture every test in this module shares: a `llm.generate` node
/// reading `demo` skill instructions, with `llm_toml` appended to `[llm]`.
/// `prompt_text` becomes `prompt.j2` and `context` the node's context param.
fn skill_fixture(
    root: &camino::Utf8Path,
    llm_toml: &str,
    prompt_text: &str,
    context: Value,
) -> (Contract, NodeDef) {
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
{llm_toml}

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
    let contract = Contract::load(root.to_path_buf()).expect("contract should load");
    let node: NodeDef = serde_json::from_value(json!({
        "id": "gen",
        "type": "llm.generate",
        "params": { "prompt": "prompt.j2", "context": context }
    }))
    .expect("node should deserialize");
    (contract, node)
}

/// A run context and its journal under `root`, with a unique run id.
fn run_and_journal(
    root: &camino::Utf8Path,
    contract: Contract,
    tag: &str,
) -> (engine::RunContext, Utf8PathBuf, engine::JournalWriter) {
    let run_id = format!("{tag}-{}-{}", std::process::id(), uuid_suffix());
    let run = engine::RunContext::for_tests(
        run_id.clone(),
        root.join("workspace"),
        root.join("meta"),
        contract,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .expect("run context should build");
    let journal_path = root.join("meta/journal.jsonl");
    let journal = engine::JournalWriter::create(&journal_path, &run_id, false, None)
        .expect("journal should open");
    (run, journal_path, journal)
}

/// `max_context_bytes` with tail truncation, the policy the overlap tests use
/// to cut into a declared skill segment.
fn tail_limit(limit: usize) -> String {
    format!("max_context_bytes = {limit}\ncontext_overflow = \"truncate_tail\"")
}

/// `max_context_bytes` with the error policy: overflow rejects instead of
/// compacting.
fn error_limit(limit: usize) -> String {
    format!("max_context_bytes = {limit}\ncontext_overflow = \"error\"")
}

/// The single skill-instructions select most tests in this module read.
fn single_instructions_context() -> Value {
    json!([{ "resource": "demo", "select": "instructions" }])
}

fn duplicate_instructions_context() -> Value {
    json!([
        { "resource": "demo", "select": "instructions" },
        { "resource": "demo", "select": "instructions" }
    ])
}

/// The step context every test in this module drives: empty inputs, the
/// run's journal, and the optional gateway.
fn step_ctx<'a>(
    run: &'a engine::RunContext,
    journal: &'a engine::JournalWriter,
    vars: &'a mut contract::ValueBag,
    llm: Option<engine::LlmGateway<'a>>,
) -> engine::StepContext<'a> {
    engine::StepContext {
        run,
        journal,
        vars,
        llm,
    }
}

/// Renders the fixture prompt and asserts the single pending skill read the
/// occurrence tests rely on.
fn render_one_pending(
    ctx: &engine::StepContext<'_>,
    node: &NodeDef,
) -> crate::prompting::RenderedPrompt {
    let rendered = crate::prompting::render_prompt(ctx, node).expect("prompt should render");
    assert_eq!(
        rendered.pending.len(),
        1,
        "the fixture must produce one pending skill read"
    );
    rendered
}

fn read_skill_read_events(journal_path: &camino::Utf8PathBuf) -> Vec<Value> {
    std::fs::read_to_string(journal_path)
        .expect("journal should be readable")
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| event.get("t").and_then(Value::as_str) == Some("skill_read"))
        .collect()
}

/// Asserts the tight fixture limit actually compacted the prompt: the
/// marker is present, so a passing disposition assertion is not vacuous.
fn assert_compacted(prompt: &str) {
    assert!(
        prompt.contains(TRUNCATION_MARKER),
        "the fixture limit must actually compact the prompt"
    );
}

/// Asserts exactly one skill read with the expected exposure and the demo
/// identity every fixture in this module reads.
fn assert_single_skill_read(events: &[Value], exposure: &str) {
    assert_eq!(
        events.len(),
        1,
        "one skill read should be traced: {events:?}"
    );
    assert_eq!(events[0]["exposure"], exposure, "{events:?}");
    assert_eq!(events[0]["resource"], "demo");
    assert_eq!(events[0]["skill"], "demo-skill");
}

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
    let root = TempRoot::new("llm-skill-read-truncation");
    let (contract, node) = skill_fixture(&root, limit_toml, prompt_text, context);
    let (run, journal_path, journal) = run_and_journal(&root, contract, "skill-read-truncation");
    let prompt = {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let ctx = step_ctx(&run, &journal, &mut vars, None);
        let rendered = crate::prompting::render_prompt(&ctx, &node).expect("prompt should render");
        // Production emits only after the request-level context check inside
        // `complete_llm` succeeds; the disposition tests simulate that success
        // here by emitting directly after a successful render.
        crate::prompting::emit_pending_skill_reads(&ctx, &node, rendered.pending)
            .expect("skill_read emission should succeed");
        rendered.text
    };
    drop(journal);
    (prompt, read_skill_read_events(&journal_path))
}

/// Renders one skill instructions select under the given context policy and
/// returns the final prompt plus every journaled `skill_read` event. The
/// manifest carries no byte bound in the control case; the tight case caps
/// the prompt far below the formatted skill segment.
fn render_skill_prompt_with_limit(limit_toml: &str) -> (String, Vec<Value>) {
    render_skill_prompt_generic(
        limit_toml,
        "Use the demo skill.",
        single_instructions_context(),
    )
}

/// Renders the unconstrained control prompt and locates the declared skill
/// segment in it: the shared setup of the occurrence-overlap tests.
fn control_skill_segment(context: Value) -> (String, std::ops::Range<usize>) {
    let (prompt, _) = render_skill_prompt_generic("", "Use the demo skill.", context);
    let start = prompt
        .find(SKILL_SEGMENT_ANCHOR)
        .expect("control prompt should contain the formatted segment");
    let end = start
        + prompt[start..]
            .find(CONTEXT_SEGMENT_END)
            .expect("control prompt should close the formatted segment")
        + CONTEXT_SEGMENT_END.len();
    (prompt, start..end)
}

#[test]
fn skill_context_read_marks_a_removed_segment_dropped() {
    // Tail truncation keeps `[0, hi)` with `hi = limit - marker_len`. The
    // skill occurrence starts after the base prompt plus the declared-context
    // header (~40 bytes), so a 48-byte limit keeps only the base head and
    // leaves zero overlap with the occurrence.
    let (prompt, events) = render_skill_prompt_with_limit(&tail_limit(48));
    assert_single_skill_read(&events, "dropped");
    assert_eq!(events[0]["selector"], "instructions");
    assert_compacted(&prompt);
    assert!(
        !prompt.contains("Follow the demo skill instructions"),
        "the skill segment must be cut from the prompt the model receives"
    );
}

#[test]
fn skill_context_read_marks_an_intact_segment_complete() {
    let (prompt, events) = render_skill_prompt_with_limit("");
    assert_single_skill_read(&events, "complete");
    assert_eq!(events[0]["already_active"], false);
    assert!(
        prompt.contains("Follow the demo skill instructions"),
        "the control prompt must keep the skill segment"
    );
}

#[test]
fn skill_context_read_marks_a_partially_retained_segment_partial() {
    let (_, segment) = control_skill_segment(single_instructions_context());
    // Cut 100 bytes into the occurrence so the head survives and the tail
    // is removed: the overlap is non-empty but not complete.
    let limit = segment.start + 100 + TRUNCATION_MARKER.len();
    let (prompt, events) = render_skill_prompt_generic(
        &tail_limit(limit),
        "Use the demo skill.",
        single_instructions_context(),
    );
    assert_single_skill_read(&events, "partial");
    assert_compacted(&prompt);
    assert!(
        prompt.contains("Follow the demo skill instructions"),
        "the surviving head must keep skill text so content presence alone would mislead"
    );
}

#[test]
fn duplicate_select_of_same_skill_reports_disposition_per_occurrence() {
    let (control_prompt, control_events) =
        render_skill_prompt_generic("", "Use the demo skill.", duplicate_instructions_context());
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
        &tail_limit(limit),
        "Use the demo skill.",
        duplicate_instructions_context(),
    );
    assert_eq!(events.len(), 2, "both selects should be traced: {events:?}");
    assert_compacted(&prompt);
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
    let (control_prompt, segment_range) = control_skill_segment(single_instructions_context());
    let segment = control_prompt[segment_range].to_string();
    assert!(
        segment.contains("Follow the demo skill instructions"),
        "the extracted segment must carry the skill body"
    );
    let (prefixed_control, _) =
        render_skill_prompt_generic("", &segment, single_instructions_context());
    // Fully remove the appended occurrence: tail truncation keeps `[0, hi)`
    // with `hi = limit - marker_len`, so choose `limit` with `hi` at or
    // before the appended occurrence start. The base copy survives, proving
    // the disposition tracks the occurrence range, not content presence.
    let appended_start = prefixed_control
        .rfind(SKILL_SEGMENT_ANCHOR)
        .expect("prefixed control should contain the appended segment");
    let limit = appended_start;
    assert!(
        limit > TRUNCATION_MARKER.len() + 10 && limit < prefixed_control.len(),
        "the appended occurrence must be removable: start={appended_start} len={} limit={limit}",
        prefixed_control.len()
    );
    let (prompt, events) =
        render_skill_prompt_generic(&tail_limit(limit), &segment, single_instructions_context());
    assert_single_skill_read(&events, "dropped");
    assert_compacted(&prompt);
    assert!(
        prompt.contains(&segment),
        "the pre-existing base copy must survive so content presence alone would mislead"
    );
}

#[test]
fn locally_refused_request_emits_no_prompt_skill_read() {
    // The media file is missing, so `render_prompt` succeeds (the skill
    // context is readable) but `build_request` fails in local media
    // preparation before dispatch. Deferred emission must leave no
    // `skill_read` trace for the refused request.
    let root = TempRoot::new("llm-skill-read-refused");
    let (contract, mut node) = skill_fixture(
        &root,
        "max_media_bytes = 1048576",
        "Use the demo skill.",
        single_instructions_context(),
    );
    node.params.insert(
        "media".into(),
        serde_json::from_value(json!([
            { "kind": "file", "path": "missing-media.bin", "media_type": "application/octet-stream" }
        ]))
        .expect("media params should parse"),
    );
    let (run, journal_path, journal) = run_and_journal(&root, contract, "skill-read-refused");
    let runtime = llm::LlmRuntime::builtins();
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let ctx = step_ctx(&run, &journal, &mut vars, None);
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
    let events = read_skill_read_events(&journal_path);
    assert!(
        events.is_empty(),
        "a locally refused request must emit no prompt skill_read: {events:?}"
    );
    // Control: the same fixture without the missing media builds and emits
    // one `complete` read, proving the refusal (not the fixture) suppressed
    // the event. Compare the captured request against the journal: the
    // request carries the skill text while the journal carries only identity.
    let control_root = TempRoot::new("llm-skill-read-control");
    let (control_contract, control_node) = skill_fixture(
        &control_root,
        "max_media_bytes = 1048576",
        "Use the demo skill.",
        single_instructions_context(),
    );
    let (control_run, control_journal_path, control_journal) =
        run_and_journal(&control_root, control_contract, "skill-read-control");
    let request = {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let ctx = step_ctx(&control_run, &control_journal, &mut vars, None);
        let rendered =
            crate::prompting::render_prompt(&ctx, &control_node).expect("control should render");
        let request =
            crate::request::build_request(&ctx, &control_node, &runtime, rendered.text, None)
                .expect("control request should build");
        crate::prompting::emit_pending_skill_reads(&ctx, &control_node, rendered.pending)
            .expect("control emission should succeed");
        request
    };
    drop(control_journal);
    let control_events = read_skill_read_events(&control_journal_path);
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
}

/// Capturing provider for the request-level emission tests: it records the
/// exact request `complete_llm` dispatches (post request-level compaction)
/// and counts dispatches, so the tests can prove no request was sent or
/// compare the journal against the final message content.
struct CaptureProvider {
    calls: AtomicUsize,
    captured: std::sync::Mutex<Option<llm::ChatRequest>>,
}

impl CaptureProvider {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            captured: std::sync::Mutex::new(None),
        }
    }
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
/// range, and the serialized request bytes - without dispatching. The
/// request-level tests use these sizes to pick a byte limit that the
/// render-time check passes but the serialized request exceeds.
fn probe_skill_sizes(limit_toml: &str) -> (usize, usize, usize, usize) {
    let root = TempRoot::new("llm-skill-read-probe");
    let (contract, node) = skill_fixture(
        &root,
        limit_toml,
        "Use the demo skill.",
        single_instructions_context(),
    );
    let (run, _journal_path, journal) = run_and_journal(&root, contract, "skill-read-probe");
    let runtime = llm::LlmRuntime::builtins();
    let sizes = {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let ctx = step_ctx(&run, &journal, &mut vars, None);
        let rendered = render_one_pending(&ctx, &node);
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
    sizes
}

/// A prompt that fits the render-time text limit can still exceed the
/// request-level limit once envelope, framing, and option bytes are added.
/// With the overflow policy at `error` that request must be rejected before
/// dispatch - and the rejection must journal no `skill_read`, exactly like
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

    let root = TempRoot::new("llm-skill-read-request-refused");
    let (contract, node) = skill_fixture(
        &root,
        &error_limit(limit),
        "Use the demo skill.",
        single_instructions_context(),
    );
    let (run, journal_path, journal) =
        run_and_journal(&root, contract, "skill-read-request-refused");
    let runtime = llm::LlmRuntime::builtins();
    let provider = Arc::new(CaptureProvider::new());
    let gateway = test_gateway(&run, &journal, provider.clone(), None);
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = step_ctx(&run, &journal, &mut vars, Some(gateway));
        let rendered = render_one_pending(&ctx, &node);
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
        let error = result
            .err()
            .expect("request-level overflow must reject the dispatch");
        assert!(
            matches!(
                &error,
                engine::StepError::LocalResourceExhausted { resource, .. }
                    if *resource == "context_bytes"
            ),
            "the rejection must be a local context limit: {error:?}"
        );
        assert!(
            error
                .to_string()
                .contains("request context byte limit exceeded"),
            "the rejection must come from the request-level check: {error}"
        );
    }
    drop(journal);
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        0,
        "the rejected request must never reach the provider"
    );
    let events = read_skill_read_events(&journal_path);
    assert!(
        events.is_empty(),
        "a request rejected at the request limit must journal no skill_read: {events:?}"
    );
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
    if final_content == prompt {
        return "complete";
    }
    if final_content == TRUNCATION_MARKER {
        return "dropped";
    }
    let Some(prefix) = final_content.strip_suffix(TRUNCATION_MARKER) else {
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
/// dispatched message content - not the render-time prompt.
#[tokio::test]
async fn request_compaction_remaps_exposure_against_final_message() {
    let (prompt_len, start, end, request_len) = probe_skill_sizes("");
    assert!(
        end - start > 300,
        "the occurrence must be long enough to cut into: [{start}, {end})"
    );
    // Aim the request-level tail truncation just inside the occurrence end
    // so the surviving head keeps most of the segment but not all of it.
    let target = end - 50;
    let limit = request_len - (prompt_len - target) - TRUNCATION_MARKER.len();
    assert!(
        limit > prompt_len,
        "the render-time check must pass so only the request level compacts: prompt={prompt_len} limit={limit} request={request_len}"
    );

    let root = TempRoot::new("llm-skill-read-request-compacted");
    let (contract, node) = skill_fixture(
        &root,
        &tail_limit(limit),
        "Use the demo skill.",
        single_instructions_context(),
    );
    let (run, journal_path, journal) =
        run_and_journal(&root, contract, "skill-read-request-compacted");
    let runtime = llm::LlmRuntime::builtins();
    let provider = Arc::new(CaptureProvider::new());
    let gateway = test_gateway(&run, &journal, provider.clone(), None);
    let prompt_text = {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = step_ctx(&run, &journal, &mut vars, Some(gateway));
        let rendered = render_one_pending(&ctx, &node);
        assert_eq!(
            rendered.text.len(),
            prompt_len,
            "the render-time check must pass uncompacted"
        );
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
        provider.calls.load(Ordering::SeqCst),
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
        final_content.len() - TRUNCATION_MARKER.len()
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
}

/// The identical skill fixture every gateway-boundary test shares - prompt
/// `Use the demo skill.` plus one skill-instructions select, no context
/// bound - together with its run and journal.
fn boundary_run(
    tag: &str,
) -> (
    TempRoot,
    NodeDef,
    engine::RunContext,
    Utf8PathBuf,
    engine::JournalWriter,
) {
    let root = TempRoot::new(&format!("llm-skill-read-gateway-{tag}"));
    let (contract, node) = skill_fixture(
        &root,
        "",
        "Use the demo skill.",
        single_instructions_context(),
    );
    let (run, journal_path, journal) =
        run_and_journal(&root, contract, &format!("skill-read-gateway-{tag}"));
    (root, node, run, journal_path, journal)
}

/// Runs one completion over the shared gateway fixture with a substituted
/// provider. Returns the outcome, the journaled `skill_read` events, and the
/// provider handle so callers can assert its dispatch count.
async fn gateway_completion<P>(
    tag: &str,
    provider: Arc<P>,
    max_tokens: Option<u64>,
    configure: impl FnOnce(&mut NodeDef),
) -> (
    Result<crate::completion::TextCompletion, engine::StepError>,
    Vec<Value>,
    Arc<P>,
)
where
    P: llm::LlmProvider + 'static,
{
    let (_root, mut node, run, journal_path, journal) = boundary_run(tag);
    configure(&mut node);
    let runtime = llm::LlmRuntime::builtins();
    let gateway = test_gateway(&run, &journal, provider.clone(), max_tokens);
    let result = {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = step_ctx(&run, &journal, &mut vars, Some(gateway));
        let rendered = render_one_pending(&ctx, &node);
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
    };
    drop(journal);
    (result, read_skill_read_events(&journal_path), provider)
}

#[tokio::test]
async fn gateway_fresh_success_emits_one_complete_skill_read() {
    let provider = Arc::new(CaptureProvider::new());
    let (result, events, provider) = gateway_completion("fresh", provider, None, |_| {}).await;
    let text = result.expect("the admitted request should dispatch");
    assert_eq!(text.text, "done");
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        1,
        "the admitted request must reach the provider exactly once"
    );
    assert_single_skill_read(&events, "complete");
}

#[tokio::test]
async fn gateway_admission_refusal_emits_no_skill_read() {
    let provider = Arc::new(CaptureProvider::new());
    let (result, events, provider) = gateway_completion("refused", provider, Some(1), |_| {}).await;
    let error = result
        .err()
        .expect("the admission refusal must fail the completion");
    assert!(
        matches!(error, engine::StepError::BudgetExceeded { .. }),
        "the refusal must come from gateway admission, not the request check: {error:?}"
    );
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        0,
        "the refused request must never reach the provider"
    );
    assert!(
        events.is_empty(),
        "a gateway admission refusal must journal no skill_read: {events:?}"
    );
}

#[tokio::test]
async fn gateway_memo_reuse_emits_no_second_skill_read() {
    let (root, node, run, journal_path, journal) = boundary_run("memo");
    let runtime = llm::LlmRuntime::builtins();
    let provider = Arc::new(CaptureProvider::new());
    // First completion records the memo; the replay gateway below serves
    // the identical request from it.
    let recording = test_gateway(&run, &journal, provider.clone(), None).with_reuse(
        true,
        None,
        &root.join("meta"),
    );
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = step_ctx(&run, &journal, &mut vars, Some(recording));
        let rendered = render_one_pending(&ctx, &node);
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
    let source = Arc::new(engine::ReuseSource::from_events(
        &run.run_id,
        &root.join("meta"),
        &source_events,
    ));
    let replay = test_gateway(&run, &journal, provider.clone(), None).with_reuse(
        true,
        Some(source),
        &root.join("meta"),
    );
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = step_ctx(&run, &journal, &mut vars, Some(replay));
        let rendered = render_one_pending(&ctx, &node);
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
}

/// A provider that completes one fresh hosted-search segment and then
/// fails the continuation: the first `complete` returns a paused
/// Anthropic turn, the second returns a provider error whose response
/// never arrives. The gateway must report the confirmed first segment
/// while never claiming anything about the failed attempt.
struct PauseThenFailProvider {
    calls: AtomicUsize,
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
/// exposure claim - only its missing response is absent.
#[tokio::test]
async fn gateway_pause_then_continuation_failure_still_emits_skill_read() {
    let (_root, node, run, journal_path, journal) = boundary_run("pause-fail");
    let runtime = llm::LlmRuntime::builtins();
    let provider = Arc::new(PauseThenFailProvider {
        calls: AtomicUsize::new(0),
    });
    let gateway = test_gateway(&run, &journal, provider.clone(), None);
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let ctx = step_ctx(&run, &journal, &mut vars, Some(gateway));
        let rendered = render_one_pending(&ctx, &node);
        // The request carries the provider's own hosted search; the paused
        // first segment then resumes on a pinned continuation.
        let mut request =
            crate::request::build_request(&ctx, &node, &runtime, rendered.text.clone(), None)
                .expect("request should build");
        request.provider_web_search = Some(model::ProviderWebSearch::default());
        let pending = crate::completion::PendingPromptReads {
            reads: rendered.pending,
            prompt: &rendered.text,
        };
        let result =
            crate::completion::complete_llm(&ctx, &node, request, pending, |_| json!(null)).await;
        let error = result.expect_err("the failed continuation must fail the completion");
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
    assert_single_skill_read(&read_skill_read_events(&journal_path), "complete");
}

/// A provider that reports billable usage far above the run token budget:
/// the fresh response is received, then post-usage enforcement rejects it.
struct OverBudgetProvider {
    calls: AtomicUsize,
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
    let provider = Arc::new(OverBudgetProvider {
        calls: AtomicUsize::new(0),
    });
    // Admission estimate (~serialized request/4 + 2048) stays well below
    // 10_000, while the reported 1M input fails post-usage enforcement.
    let (result, events, provider) =
        gateway_completion("settle-fail", provider, Some(10_000), |_| {}).await;
    let error = result
        .err()
        .expect("post-usage enforcement must fail the completion");
    assert!(
        matches!(error, engine::StepError::BudgetExceeded { .. }),
        "the failure must come from post-usage budget enforcement: {error:?}"
    );
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        1,
        "the admitted request must reach the provider exactly once"
    );
    assert_single_skill_read(&events, "complete");
}

struct TransportFailProvider {
    send_delta: bool,
    calls: AtomicUsize,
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
    let provider = Arc::new(TransportFailProvider {
        send_delta,
        calls: AtomicUsize::new(0),
    });
    let (result, events, provider) = gateway_completion("undelivered", provider, None, |node| {
        node.params.insert(
            "request".into(),
            serde_json::from_value(json!({ "stream": stream })).unwrap(),
        );
    })
    .await;
    let error = result.err().expect("transport failure");
    assert!(error.to_string().contains("transport failed"), "{error}");
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        1,
        "the attempt must reach the provider exactly once"
    );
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
    let (_root, mut node, run, journal_path, journal) = boundary_run("http-usage-disconnect");
    node.params.insert(
        "request".into(),
        serde_json::from_value(json!({"stream": true})).unwrap(),
    );
    node.params.insert(
        "model".into(),
        serde_json::from_value(json!({"provider": "loopback", "model": "loopback-model"})).unwrap(),
    );
    let gateway = test_gateway(&run, &journal, runtime.provider.clone(), None);
    {
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = step_ctx(&run, &journal, &mut vars, Some(gateway));
        let rendered = render_one_pending(&ctx, &node);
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
    assert_single_skill_read(&read_skill_read_events(&journal_path), "complete");
}
