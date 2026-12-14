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
    /// Failed-attempt usage the gateway settled into the run budget while
    /// reaching this response. Local token ceilings count it alongside
    /// `usage`. `None` means a replayed memo predates the field and its
    /// charge is unknown: callers must fail closed (local exhaustion,
    /// without provider dispatch and without journal double-settle),
    /// never count zero.
    pub(crate) failed_usage: Option<llm::TokenUsage>,
}

/// Pending prompt `skill_read` occurrences carried into `complete_llm`.
/// The `reads` ranges are byte offsets into `prompt`; the two travel
/// together so the request-level context check can remap the ranges against
/// the final message contents and journal them only after fresh provider
/// output is observed.
pub(crate) struct PendingPromptReads<'a> {
    pub(crate) reads: Vec<crate::prompting::PendingSkillRead>,
    pub(crate) prompt: &'a str,
}

/// Single-shot completion with the prompt-read semantics of [`complete_llm`].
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
    let (response, failed_usage) = complete_llm(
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
        failed_usage,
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

/// Fail-closed local exhaustion for a replayed memo whose failed-attempt
/// charge is unknown (`None`): the ceiling cannot sum what it cannot see,
/// so it refuses without dispatching the provider and without settling
/// anything into the journal. `used` carries no invented charge — it
/// reports just past the ceiling so the exhaustion shape stays
/// (`tokens_total`, `allowed + 1`, `allowed`).
pub(crate) fn unknown_failed_usage_exhaustion(
    node: &NodeDef,
    max_tokens_total: u64,
    prefix: &str,
) -> StepError {
    local_exhaustion(
        &node.id,
        prefix,
        (
            "tokens_total",
            max_tokens_total.saturating_add(1),
            max_tokens_total,
        ),
    )
}

/// Remap pending prompt reads against the final request after compaction.
/// Journal them on fresh success or when the gateway confirms a fresh
/// response or stream delta before failure. Refusals, memo hits and
/// unanswered dispatches alone do not establish new exposure.
pub(crate) async fn complete_llm<F>(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    request: ChatRequest,
    pending: PendingPromptReads<'_>,
    event_extra: F,
) -> Result<(llm::ChatResponse, Option<llm::TokenUsage>), StepError>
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
) -> Result<(llm::ChatResponse, Option<llm::TokenUsage>), StepError>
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
    match gateway
        .complete_with_reuse_and_exposure(node, request, &routes, event_extra)
        .await
    {
        Ok(outcome) => {
            if !outcome.reused {
                crate::prompting::emit_pending_skill_reads(ctx, node, reads)?;
            }
            Ok((outcome.response, outcome.failed_usage))
        }
        Err(failure) => {
            if failure.fresh_segment_received {
                crate::prompting::emit_pending_skill_reads(ctx, node, reads)?;
            }
            Err(failure.error)
        }
    }
}
