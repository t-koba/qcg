use contract::{LlmRequestPolicy, NodeDef};
use engine::{StepContext, StepError};
use llm::{ChatRequest, LlmRuntime};
use serde_json::{Value, json};

use crate::context::enforce_llm_request_context_limit;
use crate::prompting::response_text;
use crate::request::build_request;
use crate::request_policy::{LlmParams, effective_request_policy};
use crate::routes::invocation_routes;

pub(crate) struct TextCompletion {
    pub(crate) text: String,
    pub(crate) usage: llm::TokenUsage,
}

/// Pending prompt `skill_read` occurrences carried into `complete_llm`.
/// The `reads` ranges are byte offsets into `prompt`; the two travel
/// together so the request-level context check can remap the ranges against
/// the final message contents and journal them only after a fresh provider
/// completion succeeds.
pub(crate) struct PendingPromptReads<'a> {
    pub(crate) reads: Vec<crate::prompting::PendingSkillRead>,
    pub(crate) prompt: &'a str,
}

/// Single-shot prompt completion that journals pending `skill_read` events
/// once a fresh provider segment response is received, recorded at receipt
/// before local settlement of that response. A locally refused request —
/// failed request build, request-level overflow before dispatch, or gateway
/// admission/scan refusal before any provider attempt — returns before
/// emission, and a memo-reused completion replays an already-recorded
/// exposure, so neither journals a new `skill_read`. A failure after at
/// least one fresh provider segment — a single-segment response received
/// and then rejected at settlement, or a hosted-search continuation that
/// fails — still journals the exposure the confirmed segment received;
/// settlement failure does not erase it. Only undelivered attempts make no
/// claim about remote receipt.
pub(crate) async fn complete_text_with_prompt(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    runtime: &LlmRuntime,
    response_schema: Option<Value>,
    prompt: String,
    pending: Vec<crate::prompting::PendingSkillRead>,
    attempt: usize,
) -> Result<TextCompletion, StepError> {
    let request = build_request(ctx, node, runtime, prompt.clone(), response_schema)?;
    let pending = PendingPromptReads {
        reads: pending,
        prompt: &prompt,
    };
    let response = complete_llm(
        ctx,
        node,
        request,
        pending,
        |_| json!({ "attempt": attempt }),
    )
    .await?;
    let text = response_text(response.content)?;
    Ok(TextCompletion {
        text,
        usage: response.usage,
    })
}
pub(crate) fn validate_retry_budget(node: &NodeDef, params: &LlmParams) -> Result<(), StepError> {
    let iterations = params
        .max_iterations
        .ok_or_else(|| StepError::failed(&node.id, "max_iterations is required"))?;
    if iterations == 0 {
        return Err(StepError::failed(
            &node.id,
            "max_iterations must be greater than zero",
        ));
    }
    let tokens = params
        .max_tokens_total
        .ok_or_else(|| StepError::failed(&node.id, "max_tokens_total is required"))?;
    if tokens == 0 {
        return Err(StepError::failed(
            &node.id,
            "max_tokens_total must be greater than zero",
        ));
    }
    Ok(())
}
pub(crate) type ResourceFacts = (&'static str, u64, u64);
pub(crate) fn local_exhaustion(node: &str, prefix: &str, facts: ResourceFacts) -> StepError {
    let (resource, used, allowed) = facts;
    StepError::LocalResourceExhausted {
        node: node.into(),
        resource,
        used,
        allowed,
        message: if used == allowed {
            prefix.into()
        } else {
            format!("{prefix}: {used} > {allowed}")
        },
    }
}
pub(crate) fn checked_usage_total(
    node: &NodeDef,
    current: u64,
    usage: &llm::TokenUsage,
) -> Result<u64, StepError> {
    current
        .checked_add(usage.input)
        .and_then(|total| total.checked_add(usage.output))
        .ok_or_else(|| StepError::failed(&node.id, "LLM token accounting overflowed"))
}

/// Dispatches one LLM request, journaling pending prompt `skill_read`
/// events once a fresh provider segment response is received, recorded at
/// receipt before local settlement of that response.
///
/// `pending` carries the render-time skill reads with their prompt text into
/// the final request-level context check: `pending.prompt` is the
/// pre-dispatch prompt text the ranges are valid offsets into. A
/// request-level rejection returns before emission (like a `build_request`
/// refusal), request-level compaction first remaps the reads against the
/// final message contents, and emission additionally waits for the gateway
/// outcome: `Ok` with `reused == false` journals, as does `Err` when the
/// gateway confirms at least one fresh provider segment response arrived
/// before the failure — a single-segment response received and then
/// rejected at settlement (response scan, post-usage budget, pricing
/// enforcement), or a hosted-search continuation that fails after its first
/// segment completed. Settlement failure does not erase the exposure. A
/// memo hit replays an already-recorded exposure, so it journals nothing
/// new, and pre-attempt refusals or undelivered provider attempts journal
/// nothing, because no received segment confirms remote receipt. The
/// journaled `exposure` therefore always describes what the model freshly
/// received, remapped against the final enforced request.
pub(crate) async fn complete_llm<F>(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    request: ChatRequest,
    pending: PendingPromptReads<'_>,
    event_extra: F,
) -> Result<llm::ChatResponse, StepError>
where
    F: FnOnce(&llm::TokenUsage) -> Value,
{
    complete_llm_with_policy(ctx, node, request, None, None, pending, event_extra).await
}

pub(crate) async fn complete_llm_with_policy<F>(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    mut request: ChatRequest,
    specialist: Option<&LlmRequestPolicy>,
    route_override: Option<&[contract::ModelRef]>,
    pending: PendingPromptReads<'_>,
    event_extra: F,
) -> Result<llm::ChatResponse, StepError>
where
    F: FnOnce(&llm::TokenUsage) -> Value,
{
    let llm = ctx
        .run
        .contract
        .manifest
        .llm
        .as_ref()
        .ok_or_else(|| StepError::failed(&node.id, "[llm] is required"))?;
    let policy = effective_request_policy(node, llm, specialist)?;
    enforce_llm_request_context_limit(ctx, node, &policy, &mut request)?;
    let PendingPromptReads { mut reads, prompt } = pending;
    crate::prompting::remap_pending_through_request_compaction(
        &mut reads,
        prompt,
        &request.messages,
    );
    let routes = route_override
        .map(<[contract::ModelRef]>::to_vec)
        .map(Ok)
        .unwrap_or_else(|| invocation_routes(ctx, node, &request, None, None))?;
    let gateway = ctx
        .llm
        .as_ref()
        .ok_or_else(|| StepError::failed(&node.id, "LLM gateway is not configured"))?;
    // Emission waits for the gateway outcome: a fresh provider success
    // journals the remapped reads, as does a failure that already received
    // at least one fresh provider segment response (the provider definitely
    // received the prompt for that segment). A memo hit (no new exposure),
    // a pre-attempt refusal, or an undelivered provider attempt journals
    // nothing.
    match gateway
        .complete_with_reuse_and_exposure(node, request, &routes, event_extra)
        .await
    {
        Ok(outcome) => {
            if !outcome.reused {
                crate::prompting::emit_pending_skill_reads(ctx, node, reads)?;
            }
            Ok(outcome.response)
        }
        Err(failure) => {
            if failure.fresh_segment_received {
                crate::prompting::emit_pending_skill_reads(ctx, node, reads)?;
            }
            Err(failure.error)
        }
    }
}
