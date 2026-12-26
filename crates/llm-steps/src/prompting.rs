use api::{SkillReadExposure, SkillReadSelector};
use contract::{
    ContextOverflowPolicy, ContextRef, Contract, NodeDef, ResourceContextRef, ResourceKind,
    validate_json_number_tokens,
};
use engine::{
    ResourceSelector, ResultExt, StepContext, StepError,
    discover_skill_docs_with_operational_limits, select_resource,
};
use jsonschema::error::ValidationErrorKind;
use llm::{ChatContent, ChatMessage, StopReason};
use policy::{MAX_JSON_SCHEMA_BYTES, SchemaValidator};
use serde::Serialize;
use serde_json::{Value, json, value::RawValue};
use std::io::Read;

use crate::completion::local_exhaustion;
use crate::context::effective_context_byte_limit;
use crate::request_policy::{EffectiveRequestPolicy, effective_request_policy, llm_params};
use policy::DEFAULT_LLM_CONTEXT_LIMIT_BYTES;

/// A rendered prompt plus the skill reads it contains, awaiting dispatch.
///
/// The `pending` reads travel with `text` into `complete_llm` (or its
/// `complete_llm_with_policy` core) and are journaled only after a fresh
/// provider completion succeeds: first the final request-level context check
/// (`enforce_llm_request_context_limit`) must pass, then the gateway must
/// report `Ok` with `reused == false`. A locally refused request — failed
/// local validation, media preparation, request-level overflow, gateway
/// admission/scan refusal, or any provider-attempt failure — journals
/// nothing, and a memo-reused completion replays an already-recorded
/// exposure, so a journaled `skill_read` always describes prompt content the
/// model freshly receives. Callers must move `pending` through any
/// retry/repair suffix they append (the ranges already account for
/// render-time compaction) and hand both the reads and the pre-dispatch
/// prompt text to `complete_llm` exactly once for the first dispatch.
pub(crate) struct RenderedPrompt {
    pub(crate) text: String,
    pub(crate) pending: Vec<PendingSkillRead>,
}

pub(crate) fn render_prompt(
    ctx: &StepContext<'_>,
    node: &NodeDef,
) -> Result<RenderedPrompt, StepError> {
    let (rendered, pending) = render_prompt_inner(ctx, node)?;
    Ok(RenderedPrompt {
        text: rendered,
        pending,
    })
}

/// Renders the prompt and collects the skill context reads it contains
/// without journaling them yet: a later `manage_context_limits` compaction
/// may cut a segment out of the prompt, and the `skill_read` event must
/// describe the prompt the model actually receives.
fn render_prompt_inner(
    ctx: &StepContext<'_>,
    node: &NodeDef,
) -> Result<(String, Vec<PendingSkillRead>), StepError> {
    let params = llm_params(node)?;
    let Some(prompt) = params.prompt.as_deref() else {
        return Err(StepError::failed(&node.id, "validated prompt is missing"));
    };
    let source = load_prompt_source(&ctx.run.contract, node, prompt)?;
    let mut rendered = ctx.render_inline(node, &source)?;
    let mut pending = Vec::new();
    if !params.context.is_empty() {
        rendered.push_str("\n\n<DECLARED_CONTEXT>\n");
        let _ = manage_context_limits(ctx, node, &mut rendered)?;
        pending = append_declared_context(ctx, node, &params.context, &mut rendered)?;
        rendered.push_str("</DECLARED_CONTEXT>\n");
    }
    let kept = manage_context_limits(ctx, node, &mut rendered)?;
    apply_kept_window(&mut pending, kept);
    Ok((rendered, pending))
}

/// Compaction marker spliced into the prompt when it exceeds its byte
/// limit. Its length participates in the kept-window computation below.
const CONTEXT_TRUNCATED_MARKER: &str = "\n[CONTEXT_TRUNCATED]\n";

/// Compacts `prompt` to its byte limit and reports which original bytes
/// survived as `[lo, hi)`. A no-op keeps the whole prompt; a tail
/// truncation keeps `[0, hi)`; a head truncation keeps `[lo, original_len)`.
/// Callers remap pending skill-read ranges through this window so
/// truncation flags track occurrences, never content presence.
pub(crate) fn manage_context_limits(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    prompt: &mut String,
) -> Result<(usize, usize), StepError> {
    let Some(llm) = &ctx.run.contract.manifest.llm else {
        return Ok((0, prompt.len()));
    };
    let policy = effective_request_policy(node, llm, None)?;
    let byte_limit = effective_context_byte_limit(&policy);
    if matches!(policy.context_overflow, ContextOverflowPolicy::Error) {
        let actual = prompt.len();
        if actual > byte_limit {
            return Err(local_exhaustion(
                &node.id,
                "LLM context byte limit exceeded",
                ("context_bytes", actual as u64, byte_limit as u64),
            ));
        }
        if let Some(max_tokens) = policy.max_context_tokens {
            let actual = estimate_context_tokens(prompt);
            if actual > max_tokens {
                return Err(local_exhaustion(
                    &node.id,
                    "LLM context token limit exceeded",
                    ("context_tokens", actual as u64, max_tokens as u64),
                ));
            }
        }
        return Ok((0, prompt.len()));
    }
    if prompt.len() <= byte_limit {
        return Ok((0, prompt.len()));
    }
    let original_bytes = prompt.len();
    let marker = CONTEXT_TRUNCATED_MARKER;
    if byte_limit < marker.len() {
        return Err(StepError::failed(
            &node.id,
            format!("LLM context byte limit {byte_limit} is too small for the truncation marker"),
        ));
    }
    let content_limit = byte_limit.saturating_sub(marker.len());
    let (compacted, kept) = match policy.context_overflow {
        ContextOverflowPolicy::TruncateHead => {
            let tail = utf8_tail(prompt, content_limit);
            let lo = original_bytes - tail.len();
            (format!("{marker}{tail}"), (lo, original_bytes))
        }
        ContextOverflowPolicy::TruncateTail => {
            let head = utf8_head(prompt, content_limit);
            let hi = head.len();
            (format!("{head}{marker}"), (0, hi))
        }
        // Guarded by the early return above; a future refactor reaching
        // here must fail the step, never panic.
        ContextOverflowPolicy::Error => {
            return Err(StepError::failed(
                &node.id,
                "LLM context overflow policy is Error but the limit check was bypassed",
            ));
        }
    };
    *prompt = compacted;
    ctx.journal
        .event(
            "context_compacted",
            json!({
                "node": node.id,
                "policy": policy.context_overflow,
                "original_bytes": original_bytes,
                "final_bytes": prompt.len(),
                "limit_bytes": byte_limit,
            }),
        )
        .step_err(&node.id)?;
    Ok(kept)
}

/// Remaps pending skill-read ranges through one compaction window
/// `[lo, hi)` over the pre-compaction prompt and recomputes each
/// occurrence disposition from the overlap of its tracked range with the
/// kept window. Fully inside stays `complete` (remapped past the marker
/// for head truncation so later windows stay in current-prompt
/// coordinates); zero overlap becomes `dropped`; any other overlap becomes
/// `partial` with the surviving slice remapped to current coordinates.
/// `partial` is sticky: a later window that fully contains the surviving
/// slice keeps `partial` because part was already cut. `dropped` is
/// terminal. Occurrence ranges keep identical segments distinct and ignore
/// pre-existing copies elsewhere in the prompt.
fn apply_kept_window(pending: &mut [PendingSkillRead], kept: (usize, usize)) {
    let (lo, hi) = kept;
    for read in pending.iter_mut() {
        if read.exposure == SkillReadExposure::Dropped {
            continue;
        }
        if read.start >= lo && read.end <= hi {
            if lo > 0 {
                read.start = read.start - lo + CONTEXT_TRUNCATED_MARKER.len();
                read.end = read.end - lo + CONTEXT_TRUNCATED_MARKER.len();
            }
            continue;
        }
        let overlap_lo = read.start.max(lo);
        let overlap_hi = read.end.min(hi);
        if overlap_lo >= overlap_hi {
            read.exposure = SkillReadExposure::Dropped;
            continue;
        }
        read.exposure = SkillReadExposure::Partial;
        if lo > 0 {
            read.start = overlap_lo - lo + CONTEXT_TRUNCATED_MARKER.len();
            read.end = overlap_hi - lo + CONTEXT_TRUNCATED_MARKER.len();
        } else {
            read.start = overlap_lo;
            read.end = overlap_hi;
        }
    }
}

pub(crate) fn utf8_head(value: &str, max_bytes: usize) -> &str {
    let mut end = max_bytes.min(value.len());
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

pub(crate) fn utf8_tail(value: &str, max_bytes: usize) -> &str {
    let mut start = value.len().saturating_sub(max_bytes);
    while start < value.len() && !value.is_char_boundary(start) {
        start += 1;
    }
    &value[start..]
}

/// Shortens a journaled title to `limit` bytes plus a hash of the full
/// text (F08). The cut always lands on a UTF-8 character boundary so
/// multi-byte titles can never panic the task; short titles pass through
/// unchanged.
pub(crate) fn truncate_with_digest(value: &str, limit: usize) -> String {
    if value.len() <= limit {
        return value.to_string();
    }
    use sha2::Digest as _;
    let digest = hex::encode(sha2::Sha256::digest(value.as_bytes()));
    format!("{}...[sha256:{digest}]", utf8_head(value, limit))
}

pub(crate) fn estimate_context_tokens(text: &str) -> usize {
    text.chars().count().div_ceil(4).max(1)
}

/// Builds the repair prompt around an already-read source snapshot.
/// `execute` paths that also bind the write-back pass the same snapshot
/// so the shown text and the bound base come from one read.
pub(crate) fn render_repair_prompt_with(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    snapshot: Option<&RepairSourceSnapshot>,
) -> Result<RenderedPrompt, StepError> {
    let (mut prompt, mut pending) = render_prompt_inner(ctx, node)?;
    if let Some(snapshot) = snapshot {
        prompt.push_str("\n\n<REPAIR_SOURCE path=\"");
        prompt.push_str(&snapshot.path);
        prompt.push_str("\">\n");
        prompt.push_str(&snapshot.text);
        prompt.push_str("\n</REPAIR_SOURCE>\n");
        let kept = manage_context_limits(ctx, node, &mut prompt)?;
        apply_kept_window(&mut pending, kept);
    }
    Ok(RenderedPrompt {
        text: prompt,
        pending,
    })
}

/// Builds the `patch`-mode repair prompt around an already-read source
/// snapshot. Anchors and the output contract are mechanism-fixed: the
/// model must return a single `{"edits": [...]}` JSON object and nothing
/// else, so contract authors cannot weaken the shape.
pub(crate) fn render_repair_patch_prompt(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    snapshot: &RepairSourceSnapshot,
) -> Result<RenderedPrompt, StepError> {
    let (mut prompt, mut pending) = render_prompt_inner(ctx, node)?;
    prompt.push_str("\n\n<REPAIR_ANCHORED_SOURCE path=\"");
    prompt.push_str(&snapshot.path);
    prompt.push_str("\" base_sha256=\"");
    prompt.push_str(&snapshot.base_sha256);
    prompt.push_str("\">\n");
    for line in files::annotate(&snapshot.text) {
        prompt.push_str(&line.anchor());
        prompt.push(':');
        prompt.push_str(&line.text);
        prompt.push('\n');
    }
    prompt.push_str("</REPAIR_ANCHORED_SOURCE>\n");
    prompt.push_str(
        "Respond with a single JSON object {\"edits\": [{\"op\": \"replace\"|\"append\"|\"prepend\", \"anchor\": \"LINE:HASH\", \"lines\": [\"...\"]}]} and nothing else.\n",
    );
    let kept = manage_context_limits(ctx, node, &mut prompt)?;
    apply_kept_window(&mut pending, kept);
    Ok(RenderedPrompt {
        text: prompt,
        pending,
    })
}

/// Workspace source snapshot shown to the repair model.
/// The text feeds the prompt and the base binds the self-repair
/// write-back; both must come from this single read.
pub(crate) struct RepairSourceSnapshot {
    pub(crate) path: String,
    pub(crate) text: String,
    pub(crate) base_sha256: String,
}

pub(crate) fn read_repair_source(
    ctx: &StepContext<'_>,
    node: &NodeDef,
) -> Result<Option<RepairSourceSnapshot>, StepError> {
    let params = llm_params(node)?;
    let Some(source) = &params.source else {
        return Ok(None);
    };
    let source = ctx.render_inline(node, source)?;
    let source_path = resolve_workspace_read(ctx, node, &source)?;
    let source_file = ctx
        .run
        .fs
        .open_read_resolved(&source_path)
        .map_err(|error| StepError::from_gateway(&node.id, error))?;
    let source_limit = prompt_source_byte_limit(&ctx.run.contract);
    let source_bytes = read_bytes_bounded(source_file, source_limit).map_err(|_| {
        StepError::failed(
            &node.id,
            "repair source could not be read within its byte limit",
        )
    })?;
    let source_text = String::from_utf8(source_bytes)
        .map_err(|_| StepError::failed(&node.id, "repair source is not valid UTF-8"))?;
    let base_sha256 = files::base_sha256(&source_text);
    Ok(Some(RepairSourceSnapshot {
        path: source,
        text: source_text,
        base_sha256,
    }))
}

pub(crate) fn read_bytes_bounded(
    file: std::fs::File,
    limit: usize,
) -> Result<Vec<u8>, std::io::Error> {
    let mut bytes = Vec::new();
    file.take(limit.saturating_add(1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("input exceeds {limit} bytes"),
        ));
    }
    Ok(bytes)
}

pub(crate) fn resolve_workspace_read(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    path: &str,
) -> Result<camino::Utf8PathBuf, StepError> {
    let full_path = ctx
        .run
        .fs
        .resolve_read(path)
        .map_err(|error| StepError::from_gateway(&node.id, error))?;
    // Verify through a handle-relative open instead of a pathname check so
    // a parent swapped after resolution cannot redirect the later read
    // (E13).
    let opened = ctx
        .run
        .fs
        .open_read_resolved(&full_path)
        .map_err(|error| StepError::from_gateway(&node.id, error))?;
    if !opened
        .metadata()
        .map(|metadata| metadata.is_file())
        .unwrap_or(false)
    {
        return Err(StepError::failed(
            &node.id,
            "source path is unavailable or not a file",
        ));
    }
    Ok(full_path)
}

#[derive(Debug)]
pub(crate) struct ResponseSchema {
    pub(crate) document: Value,
    pub(crate) validator: SchemaValidator,
}

pub(crate) fn load_schema(
    ctx: &StepContext<'_>,
    node: &NodeDef,
) -> Result<Option<ResponseSchema>, StepError> {
    let params = llm_params(node)?;
    let Some(schema) = &params.schema else {
        return Ok(None);
    };
    load_response_schema(&ctx.run.contract, node, schema).map(Some)
}

pub(crate) fn load_prompt_source(
    contract: &Contract,
    node: &NodeDef,
    path: &str,
) -> Result<String, StepError> {
    let prompt_path = resolve_prompt_path(contract, node, path)?;
    let limit = prompt_source_byte_limit(contract);
    let bytes = files::read_nofollow_bounded(&prompt_path, Some(limit)).map_err(|_| {
        StepError::failed(
            &node.id,
            "LLM prompt source could not be read within its byte limit",
        )
    })?;
    String::from_utf8(bytes)
        .map_err(|_| StepError::failed(&node.id, "LLM prompt is not valid UTF-8"))
}

pub(crate) fn resolve_prompt_path(
    contract: &Contract,
    node: &NodeDef,
    path: &str,
) -> Result<camino::Utf8PathBuf, StepError> {
    let prompt_path = contract
        .resolve_package_path(path)
        .map_err(|_| StepError::failed(&node.id, "LLM prompt path is invalid or unavailable"))?;
    let metadata = std::fs::metadata(&prompt_path)
        .map_err(|_| StepError::failed(&node.id, "LLM prompt could not be inspected"))?;
    if !metadata.is_file() {
        return Err(StepError::failed(&node.id, "LLM prompt is not a file"));
    }
    let limit = prompt_source_byte_limit(contract);
    if metadata.len() > limit as u64 {
        return Err(StepError::failed(
            &node.id,
            format!(
                "LLM prompt source exceeds byte limit: {} > {limit}",
                metadata.len()
            ),
        ));
    }
    Ok(prompt_path)
}

pub(crate) fn prompt_source_byte_limit(contract: &Contract) -> usize {
    // Explicit contract values are honored as-is; the default applies only
    // when the contract sets no bound. A missing max_tokens fails closed
    // elsewhere; here fall back to the default limit without panicking.
    contract
        .manifest
        .llm
        .as_ref()
        .and_then(|llm| EffectiveRequestPolicy::from_llm(llm).ok())
        .map(|policy| effective_context_byte_limit(&policy))
        .unwrap_or(DEFAULT_LLM_CONTEXT_LIMIT_BYTES)
}

pub(crate) fn load_response_schema(
    contract: &Contract,
    node: &NodeDef,
    path: &str,
) -> Result<ResponseSchema, StepError> {
    load_package_schema(contract, &node.id, path, "LLM response schema")
}

pub(crate) fn load_package_schema(
    contract: &Contract,
    node_id: &str,
    path: &str,
    label: &str,
) -> Result<ResponseSchema, StepError> {
    // Neither path errors nor parser diagnostics may expose package contents.
    let fail = |reason: &str| StepError::failed(node_id, format!("{label} {reason}"));
    let schema_path = contract
        .resolve_package_path(path)
        .map_err(|_| fail("path is invalid or unavailable"))?;
    let file = files::open_read_nofollow(&schema_path)
        .map_err(|_| fail("could not be opened as a regular file"))?;
    let source = read_bytes_bounded(file, MAX_JSON_SCHEMA_BYTES).map_err(|error| {
        if error.kind() == std::io::ErrorKind::InvalidData {
            fail(&format!("exceeds {MAX_JSON_SCHEMA_BYTES} bytes"))
        } else {
            fail("could not be read")
        }
    })?;
    let document = contract::parse_json_guarded(&source)
        .map_err(|_| fail("is not valid JSON within the supported numeric range"))?;
    let validator =
        policy::compile_bounded_validator(&document).map_err(|_| fail("is invalid or unsafe"))?;
    Ok(ResponseSchema {
        document,
        validator,
    })
}

pub(crate) fn append_declared_context(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    context: &[ContextRef],
    rendered: &mut String,
) -> Result<Vec<PendingSkillRead>, StepError> {
    let mut pending = Vec::new();
    for item in context {
        let part = if let ContextRef::Short(item) = item {
            if item == "inputs.*" {
                format_context_value("inputs.*", ctx.vars.inputs())?
            } else if let Some(path) = item.strip_prefix("inputs.") {
                let key = format!("inputs.{path}");
                let value = ctx.vars.get_path(&key).ok_or_else(|| {
                    StepError::failed(&node.id, format!("context `{item}` not found"))
                })?;
                format_context_value(item, value)?
            } else if item.starts_with("steps.") {
                let value = ctx.vars.get_path(item).ok_or_else(|| {
                    StepError::failed(&node.id, format!("context `{item}` not found"))
                })?;
                format_context_value(item, value)?
            } else if let Some(resource_ref) = item.strip_prefix("resources.") {
                let (resource_name, selector) = short_resource_selector(node, resource_ref)?;
                let (part, identity) =
                    format_resource_context(ctx, node, resource_name, selector.as_ref())?;
                pending.extend(pending_skill_read_for(identity, rendered.len(), part.len()));
                part
            } else {
                return Err(StepError::failed(
                    &node.id,
                    format!("unsupported context reference `{item}`"),
                ));
            }
        } else {
            if let ContextRef::Resource(reference) = item {
                let selector = structured_resource_selector(node, reference)?;
                let (part, identity) =
                    format_resource_context(ctx, node, &reference.resource, selector.as_ref())?;
                pending.extend(pending_skill_read_for(identity, rendered.len(), part.len()));
                part
            } else {
                continue;
            }
        };
        rendered.push_str(&part);
        let kept = manage_context_limits(ctx, node, rendered)?;
        apply_kept_window(&mut pending, kept);
    }
    Ok(pending)
}

pub(crate) fn format_context_value<T>(label: &str, value: &T) -> Result<String, StepError>
where
    T: Serialize + ?Sized,
{
    Ok(format!(
        "<context ref=\"{}\" type=\"json\">\n{}\n</context>\n",
        label,
        serde_json::to_string_pretty(value)?
    ))
}

pub(crate) fn format_resource_context(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    resource_name: &str,
    selector: Option<&ResourceSelector>,
) -> Result<(String, Option<PendingSkillIdentity>), StepError> {
    let resource = ctx
        .run
        .contract
        .manifest
        .resources
        .get(resource_name)
        .ok_or_else(|| {
            StepError::failed(
                &node.id,
                format!("resource `{resource_name}` is not declared"),
            )
        })?;
    if !resource.llm_visible {
        return Err(StepError::failed(
            &node.id,
            format!("resource `{resource_name}` is not llm_visible"),
        ));
    }
    let text = select_resource(ctx.run, resource_name, resource, selector).step_err(&node.id)?;
    let trust = match &resource.trust {
        contract::Trust::Trusted => "trusted",
        contract::Trust::Untrusted => "untrusted",
    };
    let segment = format!(
        "<context ref=\"resources.{resource_name}\" type=\"resource\" trust=\"{trust}\">\n{}\n</context>\n",
        text
    );
    // The read is journaled only after the final prompt compaction. The
    // caller records the byte range this segment occupies in the
    // pre-compaction prompt; later compactions remap that range through
    // their kept windows so truncation tracks occurrences, never content.
    let pending = pending_skill_identity(ctx, node, resource_name, resource, selector);
    Ok((segment, pending))
}

/// A successful static-context skill select awaiting its trace event. The
/// event is journaled only after the request passes local validation and
/// media preparation, with `exposure` recomputed from whether the recorded
/// byte range `[start, end)` survived compaction: the range is taken at the
/// append site in the pre-truncation prompt and remapped through every later
/// kept window, so identical segments stay distinct occurrences. Fully
/// inside the final kept content is `complete`, zero overlap is `dropped`,
/// and any partial overlap is `partial`.
pub(crate) struct PendingSkillRead {
    pub(crate) resource: String,
    pub(crate) skill: String,
    pub(crate) selector: SkillReadSelector,
    pub(crate) file: Option<String>,
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) exposure: SkillReadExposure,
}

/// Builds the pending trace entry for one appended resource segment.
/// `base_len` is the prompt length before the append and `segment_len` the
/// appended length, so the occurrence occupies `[base_len, base_len +
/// segment_len)` in the pre-compaction prompt. Non-skill resources yield no
/// entry.
fn pending_skill_read_for(
    identity: Option<PendingSkillIdentity>,
    base_len: usize,
    segment_len: usize,
) -> Option<PendingSkillRead> {
    let identity = identity?;
    Some(PendingSkillRead {
        resource: identity.resource,
        skill: identity.skill,
        selector: identity.selector,
        file: identity.file,
        start: base_len,
        end: base_len + segment_len,
        exposure: SkillReadExposure::Complete,
    })
}

pub(crate) struct PendingSkillIdentity {
    resource: String,
    skill: String,
    selector: SkillReadSelector,
    file: Option<String>,
}

/// Journals the collected `skill_read` trace events after the request has
/// passed all local dispatch checks (request build plus the request-level
/// context check inside `complete_llm`). Each read carries the byte range
/// its segment occupied at its append site, remapped through every render
/// and request compaction kept window; the journaled `exposure` is the
/// recomputed disposition (`complete` fully inside, `dropped` zero overlap,
/// `partial` otherwise). Occurrence ranges keep identical segments distinct
/// and ignore pre-existing copies elsewhere in the prompt. Static context
/// selects never activate a skill, so `already_active` stays false.
/// A locally refused request emits nothing here: the caller only invokes
/// this after the request-level context check succeeds and the gateway
/// confirms fresh provider exposure — a non-reused success, a failure
/// that already received a fresh provider segment response, or a failed
/// stream carrying validated positive input usage —
/// so refusal, memo reuse, or an undelivered attempt is recorded by the
/// operation's own outcome instead. Identity only, never content bytes.
/// Remaps pending skill-read ranges through the request-level context
/// compaction (`enforce_llm_request_context_limit`) that ran inside
/// `complete_llm`.
///
/// `original_prompt` is the pre-dispatch prompt text the caller handed to
/// `complete_llm` alongside `pending` (the ranges are valid offsets into
/// it); `final_messages` are the request messages after the request-level
/// check succeeded. Prompt skill reads always live in the initial user
/// message, and request-level compaction only ever truncates message
/// `content` in place with a head/tail kept window plus the truncation
/// marker (or replaces an unrelated tool-result payload, which never holds
/// a prompt read). The mapping is therefore message-granular and honest:
/// an intact containing message keeps the render-time disposition
/// (`partial` stays sticky); a truncated message re-applies the kept
/// window derived from the actual before/after contents, so a segment fully
/// inside stays `complete`, zero overlap becomes `dropped`, and any other
/// overlap becomes `partial`; a message replaced by the bare marker drops
/// every read it held. Media prompts live in message `parts`, which request
/// compaction never touches, so their dispositions stand. Anything
/// unrecognized leaves dispositions untouched rather than inventing a
/// mapping.
pub(crate) fn remap_pending_through_request_compaction(
    pending: &mut [PendingSkillRead],
    original_prompt: &str,
    final_messages: &[ChatMessage],
) {
    if pending.is_empty() {
        return;
    }
    let Some(first) = final_messages.first() else {
        for read in pending.iter_mut() {
            read.exposure = SkillReadExposure::Dropped;
        }
        return;
    };
    if !first.parts.is_empty() {
        return;
    }
    let final_content = first.content.as_str();
    if final_content == original_prompt {
        return;
    }
    if final_content == CONTEXT_TRUNCATED_MARKER {
        apply_kept_window(pending, (0, 0));
        return;
    }
    if let Some(prefix) = final_content.strip_suffix(CONTEXT_TRUNCATED_MARKER)
        && original_prompt.get(..prefix.len()) == Some(prefix)
    {
        apply_kept_window(pending, (0, prefix.len()));
        return;
    }
    if let Some(tail) = final_content.strip_prefix(CONTEXT_TRUNCATED_MARKER)
        && original_prompt.ends_with(tail)
    {
        let lo = original_prompt.len() - tail.len();
        apply_kept_window(pending, (lo, original_prompt.len()));
    }
}

pub(crate) fn emit_pending_skill_reads(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    pending: Vec<PendingSkillRead>,
) -> Result<(), StepError> {
    for read in pending {
        let exposure = read.exposure;
        ctx.journal
            .event(
                "skill_read",
                crate::skill_tool::skill_read_event(
                    &node.id,
                    &read.resource,
                    &read.skill,
                    read.selector,
                    read.file.as_deref(),
                    false,
                    exposure,
                )
                .step_err(&node.id)?,
            )
            .step_err(&node.id)?;
    }
    Ok(())
}

/// Maps a successful static-context skill select to the skill it read.
/// Returns `None` for non-skill resources and for listings that name no
/// single skill (library catalog and whole-tree reads). A trace-naming miss
/// never fails the read itself.
fn pending_skill_identity(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    resource_name: &str,
    resource: &contract::ResourceDef,
    selector: Option<&ResourceSelector>,
) -> Option<PendingSkillIdentity> {
    let is_library = match resource.kind {
        ResourceKind::Skill => false,
        ResourceKind::SkillLibrary => true,
        _ => return None,
    };
    let (skill, selector_kind, file) =
        context_skill_identity(ctx, node, resource_name, resource, is_library, selector)?;
    Some(PendingSkillIdentity {
        resource: resource_name.to_string(),
        skill,
        selector: selector_kind,
        file,
    })
}

/// Maps a successful static-context select to the skill it read. Returns
/// `None` for listings that name no single skill (library catalog and
/// whole-tree reads).
fn context_skill_identity(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    resource_name: &str,
    resource: &contract::ResourceDef,
    is_library: bool,
    selector: Option<&ResourceSelector>,
) -> Option<(String, SkillReadSelector, Option<String>)> {
    if !is_library {
        let skill = single_skill_name(ctx, node, resource_name, resource)?;
        let (selector_kind, file) = match selector {
            None => (SkillReadSelector::Instructions, None),
            Some(ResourceSelector::Named(name)) => match name.as_str() {
                "meta" => (SkillReadSelector::Meta, None),
                "instructions" => (SkillReadSelector::Instructions, None),
                "tree" | "files" => (SkillReadSelector::Tree, None),
                _ => return None,
            },
            Some(ResourceSelector::File { path }) => (SkillReadSelector::File, Some(path.clone())),
            Some(_) => return None,
        };
        return Some((skill, selector_kind, file));
    }
    match selector {
        None => None,
        Some(ResourceSelector::Named(name)) => {
            let (kind, skill) = match name.as_str() {
                "catalog" | "tree" | "files" => return None,
                _ => match name.split_once('/') {
                    Some(("meta", skill)) if !skill.is_empty() => (SkillReadSelector::Meta, skill),
                    Some(("instructions", skill)) if !skill.is_empty() => {
                        (SkillReadSelector::Instructions, skill)
                    }
                    Some(("tree", skill)) if !skill.is_empty() => (SkillReadSelector::Tree, skill),
                    _ => return None,
                },
            };
            Some((skill.to_string(), kind, None))
        }
        Some(ResourceSelector::File { path }) => {
            let (skill, relative) = path.split_once('/')?;
            if skill.is_empty() || relative.is_empty() {
                return None;
            }
            Some((
                skill.to_string(),
                SkillReadSelector::File,
                Some(relative.to_string()),
            ))
        }
        Some(_) => None,
    }
}

/// Resolves the single skill name of a `skill` resource through the same
/// bounded discovery the skill tool uses. Returns `None` instead of failing
/// so a trace-naming miss never fails the read itself.
fn single_skill_name(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    resource_name: &str,
    resource: &contract::ResourceDef,
) -> Option<String> {
    let path = resource.path.as_deref()?;
    let root = ctx
        .run
        .contract
        .resolve_package_path(path)
        .map_err(|error| {
            StepError::failed(
                &node.id,
                format!("skill resource `{resource_name}` path is invalid: {error}"),
            )
        })
        .ok()?;
    let discovered = discover_skill_docs_with_operational_limits(
        resource_name,
        resource,
        &root,
        &ctx.run.contract.operational_limits,
    )
    .ok()?;
    discovered.into_iter().next().map(|item| item.doc.name)
}

pub(crate) fn short_resource_selector<'a>(
    node: &NodeDef,
    resource_ref: &'a str,
) -> Result<(&'a str, Option<ResourceSelector>), StepError> {
    let Some((name, selector)) = resource_ref.split_once('#') else {
        return Ok((resource_ref, None));
    };
    if name.is_empty() || selector.is_empty() {
        return Err(StepError::failed(
            &node.id,
            format!("invalid resource context reference `resources.{resource_ref}`"),
        ));
    }
    let selector = if selector == "operations" {
        ResourceSelector::Operations { tag: None }
    } else if let Some(tag) = selector
        .strip_prefix("operations(tag=")
        .and_then(|value| value.strip_suffix(')'))
    {
        if tag.is_empty() {
            return Err(StepError::failed(
                &node.id,
                "resource operation tag is empty",
            ));
        }
        ResourceSelector::Operations {
            tag: Some(tag.to_string()),
        }
    } else if let Some(path) = selector.strip_prefix("files/") {
        ResourceSelector::File {
            path: path.to_string(),
        }
    } else {
        ResourceSelector::Named(selector.to_string())
    };
    Ok((name, Some(selector)))
}

pub(crate) fn structured_resource_selector(
    node: &NodeDef,
    reference: &ResourceContextRef,
) -> Result<Option<ResourceSelector>, StepError> {
    let Some(select) = reference.select.as_deref() else {
        if reference.tag.is_some() || reference.path.is_some() {
            return Err(StepError::failed(
                &node.id,
                "resource context tag/path requires select",
            ));
        }
        return Ok(None);
    };
    match select {
        "operations" if reference.path.is_none() => Ok(Some(ResourceSelector::Operations {
            tag: reference.tag.clone(),
        })),
        "file" | "files" if reference.tag.is_none() => {
            let path = reference.path.clone().ok_or_else(|| {
                StepError::failed(&node.id, "resource file selector requires path")
            })?;
            Ok(Some(ResourceSelector::File { path }))
        }
        "meta" | "instructions" | "tree" if reference.tag.is_none() => {
            match reference.path.as_deref() {
                Some(path) if !path.is_empty() => {
                    Ok(Some(ResourceSelector::Named(format!("{select}/{path}"))))
                }
                Some(_) => Err(StepError::failed(
                    &node.id,
                    format!("resource selector `{select}` path is empty"),
                )),
                None => Ok(Some(ResourceSelector::Named(select.to_string()))),
            }
        }
        _ if reference.tag.is_none() && reference.path.is_none() => {
            Ok(Some(ResourceSelector::Named(select.to_string())))
        }
        _ => Err(StepError::failed(
            &node.id,
            format!("resource selector `{select}` does not accept tag/path"),
        )),
    }
}

/// Parses a JSON value out of an LLM response. Real models frequently wrap
/// JSON in markdown fences or add prose before and after the payload, so the
/// parser tries the raw text first and then falls back to extracting the
/// fenced block or any balanced object or array region.
pub(crate) fn parse_llm_json(
    text: &str,
    validator: Option<&SchemaValidator>,
) -> Result<Value, String> {
    let trimmed = text.trim();
    if let Some(value) = parse_raw_json_value(trimmed)? {
        return unwrap_text_wrapped(value, validator);
    }
    if trimmed.starts_with("```") {
        let without_first_fence = trimmed
            .split_once('\n')
            .map(|(_, rest)| rest)
            .unwrap_or(trimmed);
        let body = match without_first_fence.rfind("```") {
            Some(end) => &without_first_fence[..end],
            None => without_first_fence,
        };
        if let Some(value) = parse_raw_json_value(body.trim())? {
            // Without a schema, the explicit fence identifies the payload.
            if validator.is_none() {
                return Ok(value);
            }
            return unwrap_text_wrapped(value, validator);
        }
    }
    // Prose before/after the payload is handled by the balanced candidate
    // scanner below.
    for (start, end) in balanced_json_candidates(trimmed) {
        if let Some(value) = parse_raw_json_value(&trimmed[start..=end])? {
            return unwrap_text_wrapped(value, validator);
        }
    }
    Err("LLM response did not contain a JSON value".into())
}

fn parse_raw_json_value(text: &str) -> Result<Option<Value>, String> {
    let Ok(raw) = serde_json::from_str::<&RawValue>(text) else {
        return Ok(None);
    };
    validate_json_number_tokens(raw.get())?;
    serde_json::from_str(raw.get())
        .map(Some)
        .map_err(|error| format!("invalid JSON: {error}"))
}

fn balanced_json_candidates(text: &str) -> Vec<(usize, usize)> {
    let bytes = text.as_bytes();
    let mut stack: Vec<(usize, u8)> = Vec::new();
    let mut candidates = Vec::new();
    let mut in_string = false;
    let mut escaped = false;

    for (index, byte) in bytes.iter().copied().enumerate() {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'{' => stack.push((index, b'}')),
            b'[' => stack.push((index, b']')),
            b'}' | b']' => {
                if stack.last().is_some_and(|(_, close)| *close == byte) {
                    // Guarded by the check above: the pop cannot fail.
                    // Use a let-else to fail closed without panicking.
                    let Some((start, _)) = stack.pop() else {
                        stack.clear();
                        continue;
                    };
                    candidates.push((start, index));
                } else {
                    // A prose brace can interrupt an otherwise unrelated
                    // region. Discard the malformed nesting and keep scanning
                    // for later valid JSON.
                    stack.clear();
                }
            }
            _ => {}
        }
    }

    // Prefer a complete outer candidate at the same starting byte, while
    // retaining response order between separate top-level candidates.
    candidates.sort_unstable_by(|(left_start, left_end), (right_start, right_end)| {
        left_start
            .cmp(right_start)
            .then_with(|| right_end.cmp(left_end))
    });
    candidates
}

pub(crate) fn validate_agent_stop(
    node_id: &str,
    stop: StopReason,
    has_tool_calls: bool,
) -> Result<(), StepError> {
    match (stop, has_tool_calls) {
        (StopReason::EndTurn, false) | (StopReason::ToolUse, true) => Ok(()),
        (StopReason::ModelContextWindowExceeded, _) => Err(StepError::ProviderContextExhausted {
            node: node_id.into(),
        }),
        (StopReason::PauseTurn, _) => Err(StepError::failed(
            node_id,
            "LLM provider turn was not completed",
        )),
        (StopReason::MaxTokens, _) => Err(StepError::failed(
            node_id,
            "LLM agent response reached the provider output-token limit",
        )),
        (StopReason::Refusal, _) => Err(StepError::failed(
            node_id,
            "LLM provider refused the agent request",
        )),
        (StopReason::ToolUse, false) => Err(StepError::failed(
            node_id,
            "LLM provider reported tool use without a tool call",
        )),
        (StopReason::EndTurn, true) => Err(StepError::failed(
            node_id,
            "LLM provider returned tool calls with an end-turn stop reason",
        )),
    }
}

const MAX_SAFE_SCHEMA_VIOLATIONS: usize = 8;
const MAX_SAFE_SCHEMA_PATH_BYTES: usize = 128;

pub(crate) fn safe_schema_validation_error(
    validator: &SchemaValidator,
    value: &Value,
    label: &str,
) -> Option<String> {
    let mut details = Vec::new();
    let mut omitted = false;
    for error in validator
        .iter_errors(value)
        .take(MAX_SAFE_SCHEMA_VIOLATIONS + 1)
    {
        if details.len() == MAX_SAFE_SCHEMA_VIOLATIONS {
            omitted = true;
            break;
        }
        details.push(safe_schema_violation(&error));
    }
    if details.is_empty() {
        return None;
    }
    if omitted {
        details.push("additional schema violations omitted".into());
    }
    Some(format!(
        "{label} did not satisfy its output schema: {}",
        details.join("; ")
    ))
}

fn safe_schema_violation(error: &jsonschema::ValidationError<'_>) -> String {
    let path = safe_schema_path(error.schema_path().as_str());
    let path = if path.is_empty() { "/" } else { &path };
    let detail = match error.kind() {
        ValidationErrorKind::Required { property } => property
            .as_str()
            .map(safe_schema_component)
            .map(|property| format!("missing required property `{property}`"))
            .unwrap_or_else(|| "missing a required property".into()),
        ValidationErrorKind::Type { .. } => "value has the wrong type".into(),
        ValidationErrorKind::AdditionalProperties { .. }
        | ValidationErrorKind::UnevaluatedProperties { .. } => {
            "contains properties not declared by the schema".into()
        }
        _ => "does not meet a schema constraint".into(),
    };
    format!("schema path {path}: {detail}")
}

fn safe_schema_path(path: &str) -> String {
    safe_schema_text(path, true)
}

fn safe_schema_component(component: &str) -> String {
    safe_schema_text(component, false)
}

fn safe_schema_text(text: &str, path: bool) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut output = String::new();
    for byte in text.bytes() {
        let safe = byte.is_ascii_alphanumeric()
            || matches!(byte, b'_' | b'-' | b'.' | b'~')
            || (path && byte == b'/');
        let width = if safe { 1 } else { 3 };
        if output.len().saturating_add(width) > MAX_SAFE_SCHEMA_PATH_BYTES {
            output.push('…');
            break;
        }
        if safe {
            output.push(byte as char);
        } else {
            output.push('%');
            output.push(HEX[(byte >> 4) as usize] as char);
            output.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }
    output
}

pub(crate) fn parse_agent_final(
    text: &str,
    schema: Option<&SchemaValidator>,
) -> Result<Value, String> {
    if text.trim().is_empty() {
        return Err("LLM agent final response was empty".into());
    }
    let parsed = parse_llm_json(text, schema);
    let value = match (parsed, schema) {
        (Ok(value), _) => value,
        (Err(_), Some(_)) => {
            return Err("LLM agent final response was not valid JSON".into());
        }
        (Err(_), None) => json!({ "text": text }),
    };
    if let Some(schema) = schema
        && let Some(error) =
            safe_schema_validation_error(schema, &value, "LLM agent final response")
    {
        return Err(error);
    }
    Ok(value)
}

pub(crate) fn append_agent_validation_retry(
    node_id: &str,
    messages: &mut Vec<ChatMessage>,
    provider_state: Option<Value>,
    text: &str,
    error: &str,
) -> Result<(), StepError> {
    if let Some(state) = provider_state {
        let items = state
            .as_array()
            .cloned()
            .ok_or_else(|| StepError::failed(node_id, "LLM provider state must be an array"))?;
        messages.push(ChatMessage::provider_state(items));
    } else {
        messages.push(ChatMessage::text("assistant", text));
    }
    messages.push(ChatMessage::text(
        "user",
        format!(
            "Your final response failed local validation: {error}. Return a corrected final response without calling additional tools unless new evidence is strictly required."
        ),
    ));
    Ok(())
}

/// Unwraps a single-key `{"text": "<json string>"}` response wrapper. Some
/// models echo the runtime output shape instead of the bare payload.
fn unwrap_text_wrapped(value: Value, validator: Option<&SchemaValidator>) -> Result<Value, String> {
    if let Value::Object(map) = &value
        && map.len() == 1
        && let Some(Value::String(inner)) = map.get("text")
        // A contract can itself require {"text": "..."}. Never reinterpret
        // a matching string as a number, an object or a control message.
        && !validator.is_some_and(|schema| schema.is_valid(&value))
        && let Some(nested) = parse_raw_json_value(inner)?
    {
        return Ok(nested);
    }
    Ok(value)
}

/// The gateway has already assembled and screened a single answer.
pub(crate) fn agent_content(content: Vec<ChatContent>) -> (String, Vec<llm::ChatToolCall>) {
    let mut text = String::new();
    let mut calls = Vec::new();
    for item in content {
        match item {
            ChatContent::Text(answer) => text = answer,
            ChatContent::ToolCall { id, name, args } => {
                calls.push(llm::ChatToolCall { id, name, args })
            }
        }
    }
    (text, calls)
}

pub(crate) fn response_text(content: Vec<ChatContent>) -> Result<String, StepError> {
    content
        .into_iter()
        .find_map(|content| match content {
            ChatContent::Text(text) => Some(text),
            ChatContent::ToolCall { .. } => None,
        })
        .ok_or_else(|| StepError::failed("llm", "LLM response did not contain text"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::Digest as _;

    /// A journaled title is shortened to a UTF-8-safe prefix of at most
    /// `limit` bytes plus the digest of the full text; a title that already
    /// fits is journaled unchanged. The cut always lands on a character
    /// boundary, so no multi-byte title can panic the task.
    #[test]
    fn truncate_with_digest_keeps_a_bounded_utf8_prefix_and_the_full_digest() {
        const LIMIT: usize = 256;
        let units = ["あ", "ア", "😀", "a", "é", "\u{2000B}"];
        // Mixed widths put boundaries at sums of different unit widths, not
        // only at multiples of one.
        let mixed = format!(
            "{}-{}-{}",
            "あ".repeat(60),
            "😀".repeat(20),
            "x".repeat(100)
        );
        let cases = units
            .iter()
            .flat_map(|unit| (0..=300).map(move |len| unit.repeat(len)))
            .chain([mixed]);
        for text in cases {
            let shortened = truncate_with_digest(&text, LIMIT);
            if text.len() <= LIMIT {
                assert_eq!(shortened, text, "titles within the limit stay unchanged");
                continue;
            }
            let digest = hex::encode(sha2::Sha256::digest(text.as_bytes()));
            let head = shortened
                .strip_suffix(&format!("...[sha256:{digest}]"))
                .unwrap_or_else(|| {
                    panic!("long titles carry the digest of the full text: {shortened:?}")
                });
            assert!(
                head.len() <= LIMIT,
                "head exceeds the byte budget: {head:?}"
            );
            assert!(
                text.starts_with(head),
                "head must be a prefix of the title: {head:?}"
            );
        }
    }

    /// The digest binds the whole title, not only the kept head: two titles
    /// that share their first `limit` bytes still shorten differently, so
    /// distinct journal entries never collapse into one identity.
    #[test]
    fn truncate_with_digest_distinguishes_titles_that_share_a_head() {
        const LIMIT: usize = 256;
        let shared = format!("{}-{}", "あ".repeat(60), "x".repeat(100));
        assert_ne!(
            truncate_with_digest(&format!("{shared}😀"), LIMIT),
            truncate_with_digest(&format!("{shared}ア"), LIMIT),
            "titles differing only beyond the kept head must not collide"
        );
    }
}
