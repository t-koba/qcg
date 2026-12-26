use api::{GuardrailStage, ToolCallErrorCode, ToolCallPhase, ToolCallStatus};
use contract::{LlmRequestPolicy, NodeDef, ToolDecl};
use engine::{ResultExt, StepContext, StepError};
use llm::{ChatContent, ChatMessage, ChatToolCall};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use crate::agent::{agent_tool_requires_serial_execution, charge_agent_tool_call};
use crate::agent_runtime::{
    AgentToolInvocation, AgentToolServices, AgentWrites, execute_agent_tool,
    finish_rejected_external_operation, validate_agent_tool_call_args,
};
use crate::agent_tools::load_agent_output_schema;
use crate::completion::{
    complete_llm_with_policy, local_exhaustion, require_tokens_before_next_call,
};
use crate::context::{enforce_agent_transcript_limit, record_llm_validation_failure};
use crate::guardrail::apply_guardrails;
use crate::mcp_tools::{AgentToolOutcome, McpAgentTools};
use crate::prompting::{append_agent_validation_retry, parse_agent_final, validate_agent_stop};
use crate::request::{
    AgentToolSpecs, MessageRequestOptions, build_request_with_messages, scan_llm_text,
};
use crate::routes::invocation_routes;
use crate::tool_events::{
    mcp_call_has_dispatch_state, record_mcp_tool_unavailable, record_tool_call_failure,
    record_tool_call_failures, tool_call_error, tool_call_event, tool_call_outcome,
    tool_reported_error,
};

pub(crate) struct SpecialistAgentSpec<'a> {
    pub(crate) name: &'a str,
    pub(crate) invocation_id: &'a str,
    pub(crate) instructions: &'a str,
    pub(crate) delegated_names: &'a [String],
    pub(crate) max_calls: usize,
    pub(crate) max_iterations: usize,
    pub(crate) max_tokens_total: u64,
    pub(crate) max_tool_calls_total: usize,
    pub(crate) output_schema_path: Option<&'a str>,
    pub(crate) model: Option<&'a contract::ModelRef>,
    pub(crate) fallback_models: &'a [contract::ModelRef],
    pub(crate) request: &'a LlmRequestPolicy,
    pub(crate) args: &'a Value,
}

pub(crate) async fn execute_specialist_agent(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    services: AgentToolServices<'_>,
    mcp: &mut McpAgentTools,
    all_tools: &[ToolDecl],
    writes: &mut AgentWrites,
    spec: SpecialistAgentSpec<'_>,
) -> Result<AgentToolOutcome, StepError> {
    let SpecialistAgentSpec {
        name: agent_name,
        invocation_id,
        instructions,
        delegated_names,
        max_calls,
        max_iterations,
        max_tokens_total,
        max_tool_calls_total,
        output_schema_path,
        model,
        fallback_models,
        request: specialist_request,
        args,
    } = spec;
    let mut invocation_policy = specialist_request.clone();
    invocation_policy.system = Some(
        match specialist_request
            .system
            .as_deref()
            .filter(|system| !system.trim().is_empty())
        {
            Some(system) => format!("{system}\n\n{instructions}"),
            None => instructions.to_owned(),
        },
    );
    let delegated_tools = delegated_names
        .iter()
        .map(|name| {
            all_tools
                .iter()
                .find(|tool| tool.name() == name)
                .ok_or_else(|| {
                    StepError::failed(
                        &node.id,
                        format!("specialist `{agent_name}` cannot resolve tool `{name}`"),
                    )
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let output_schema = output_schema_path
        .map(|path| load_agent_output_schema(&ctx.run.contract, &node.id, agent_name, path))
        .transpose()?;
    let tool_specs = AgentToolSpecs::new(ctx, delegated_tools.iter().copied())?;
    let task = serde_json::to_string(args)?;
    let mut messages = vec![ChatMessage::text(
        "user",
        format!("Delegated arguments:\n{task}"),
    )];
    let mut tokens_total = 0_u64;
    let mut tool_calls_total = 0_usize;
    let mut tool_call_counts = BTreeMap::<String, usize>::new();
    let mut activated_skills = BTreeSet::new();
    // E07a/E08-1: used-call registry for the specialist path, mirroring the
    // outer agent loop (`agent.rs`). The same delegated call id with the
    // same canonical (redacted, salted) hash resumes idempotently, while
    // the same id with different args fails closed so a specialist replay
    // cannot complete a new question with an old answer.
    let mut used_calls = BTreeMap::<String, String>::new();
    let mut last_validation_error = None;
    let token_budget_message = format!("specialist `{agent_name}` token budget exceeded");
    ctx.journal
        .event(
            "agent_delegated",
            json!({
                "node": node.id,
                "agent": agent_name,
                "tool_call_id": invocation_id,
                "tools": delegated_names,
                "max_calls": max_calls,
                "max_iterations": max_iterations,
                "max_tokens_total": max_tokens_total,
                "max_tool_calls_total": max_tool_calls_total,
            }),
        )
        .step_err(&node.id)?;
    for turn in 0..max_iterations {
        let local = require_tokens_before_next_call(
            node,
            tokens_total,
            max_tokens_total,
            &token_budget_message,
        )?;
        enforce_agent_transcript_limit(ctx, node, &mut messages, Some(specialist_request))?;
        mcp.refresh(node).await?;
        let (tool_specs, offered_mcp) = tool_specs.snapshot(mcp);
        let request = build_request_with_messages(
            ctx,
            node,
            services.runtime,
            messages.clone(),
            MessageRequestOptions {
                response_schema: output_schema.clone(),
                tools: &tool_specs,
                model,
                policy: Some(&invocation_policy),
            },
        )?;
        let routes = invocation_routes(ctx, node, &request, model, Some(fallback_models))?;
        let (response, failed_usage) = complete_llm_with_policy(
            ctx,
            node,
            request,
            Some((&invocation_policy, &routes)),
            crate::completion::PendingPromptReads {
                reads: Vec::new(),
                prompt: "",
            },
            Some(local),
            |usage| {
                json!({
                    "agent": agent_name,
                    "turn": turn,
                    "tokens_total": tokens_total
                        .saturating_add(usage.input)
                        .saturating_add(usage.output),
                    "max_tokens_total": max_tokens_total,
                })
            },
        )
        .await?;
        // Failed-attempt usage the gateway settled while reaching this turn
        // counts toward the local ceiling before it can be accepted.
        tokens_total = tokens_total
            .saturating_add(response.usage.input)
            .saturating_add(response.usage.output)
            .saturating_add(failed_usage.input)
            .saturating_add(failed_usage.output);
        let stop = response.stop;
        let provider_state = response.provider_state;
        let mut text_parts = Vec::new();
        let mut tool_calls = Vec::new();
        for content in response.content {
            match content {
                ChatContent::Text(text) => text_parts.push(text),
                ChatContent::ToolCall { id, name, args } => {
                    tool_calls.push(ChatToolCall { id, name, args });
                }
            }
        }
        if tokens_total > max_tokens_total {
            let error = local_exhaustion(
                &node.id,
                &format!("specialist `{agent_name}` token budget exceeded"),
                ("tokens_total", tokens_total, max_tokens_total),
            );
            record_tool_call_failures(
                ctx,
                node,
                &tool_calls,
                &error,
                Some(agent_name),
                ToolCallPhase::InputValidation,
                ToolCallErrorCode::BudgetExceeded,
            )?;
            return Err(error);
        }
        if let Err(error) = validate_agent_stop(&node.id, stop, !tool_calls.is_empty()) {
            record_tool_call_failures(
                ctx,
                node,
                &tool_calls,
                &error,
                Some(agent_name),
                ToolCallPhase::InputValidation,
                ToolCallErrorCode::InvalidArguments,
            )?;
            return Err(error);
        }
        if tool_calls.is_empty() {
            let text = text_parts.join("\n");
            scan_llm_text(ctx, node, &text)?;
            let value = match parse_agent_final(&node.id, &text, output_schema.as_ref()) {
                Ok(value) => value,
                Err(error) => {
                    record_llm_validation_failure(ctx, node, turn, &error)?;
                    append_agent_validation_retry(
                        &node.id,
                        &mut messages,
                        provider_state,
                        &text,
                        &error,
                    )?;
                    enforce_agent_transcript_limit(
                        ctx,
                        node,
                        &mut messages,
                        Some(specialist_request),
                    )?;
                    last_validation_error = Some(error);
                    continue;
                }
            };
            ctx.journal
                .event(
                    "agent_completed",
                    json!({
                        "node": node.id,
                        "agent": agent_name,
                        "tool_call_id": invocation_id,
                        "turn": turn,
                        "tokens_total": tokens_total,
                    }),
                )
                .step_err(&node.id)?;
            return Ok(AgentToolOutcome::Result(value));
        }
        last_validation_error = None;
        if tool_calls.len() > 1
            && tool_calls
                .iter()
                .any(|call| agent_tool_requires_serial_execution(all_tools, &call.name))
        {
            let error = StepError::failed(
                &node.id,
                format!(
                    "specialist `{agent_name}` returned parallel interactive or side-effectful tool calls"
                ),
            );
            record_tool_call_failures(
                ctx,
                node,
                &tool_calls,
                &error,
                Some(agent_name),
                ToolCallPhase::InputValidation,
                ToolCallErrorCode::InvalidArguments,
            )?;
            return Err(error);
        }
        if let Some(state) = provider_state {
            let Some(items) = state.as_array().cloned() else {
                let error = StepError::failed(&node.id, "LLM provider state must be an array");
                record_tool_call_failures(
                    ctx,
                    node,
                    &tool_calls,
                    &error,
                    Some(agent_name),
                    ToolCallPhase::InputValidation,
                    ToolCallErrorCode::InvalidArguments,
                )?;
                return Err(error);
            };
            messages.push(ChatMessage::provider_state(items));
        } else {
            messages.push(ChatMessage::assistant_tool_calls(
                text_parts.join("\n"),
                tool_calls.clone(),
            ));
        }
        for call in tool_calls {
            let tool_started = Instant::now();
            if !delegated_names.iter().any(|name| name == &call.name) {
                let error = StepError::failed(
                    &node.id,
                    format!(
                        "specialist `{agent_name}` called undelegated tool `{}`",
                        call.name
                    ),
                );
                record_tool_call_failure(
                    ctx,
                    node,
                    &call,
                    Some(agent_name),
                    ToolCallPhase::InputValidation,
                    tool_started,
                    tool_call_error(ToolCallErrorCode::InvalidArguments, &error),
                )?;
                return Err(error);
            }
            if let Err(error) = charge_agent_tool_call(
                &node.id,
                &format!("specialist `{agent_name}`"),
                all_tools,
                &call.name,
                &mut tool_calls_total,
                max_tool_calls_total,
                &mut tool_call_counts,
            ) {
                record_tool_call_failure(
                    ctx,
                    node,
                    &call,
                    Some(agent_name),
                    ToolCallPhase::InputValidation,
                    tool_started,
                    tool_call_error(ToolCallErrorCode::BudgetExceeded, &error),
                )?;
                return Err(error);
            }
            let offered_revision = offered_mcp.get(call.name.as_str());
            let is_mcp = delegated_tools
                .iter()
                .any(|tool| matches!(tool, ToolDecl::Mcp { name, .. } if name == &call.name));
            let dispatched = is_mcp && mcp_call_has_dispatch_state(ctx, node, &call.id);
            if is_mcp && !dispatched && !mcp.matches_offer(&call.name, offered_revision) {
                messages.push(record_mcp_tool_unavailable(
                    ctx,
                    node,
                    &call,
                    Some(agent_name),
                    tool_started,
                )?);
                continue;
            }
            if !dispatched
                && let Err(error) = validate_agent_tool_call_args(
                    node,
                    mcp,
                    all_tools,
                    &call,
                    ctx.run.contract.manifest.runtime.patch_hunks_limit,
                    &ctx.run.contract.operational_limits,
                )
            {
                record_tool_call_failure(
                    ctx,
                    node,
                    &call,
                    Some(agent_name),
                    ToolCallPhase::InputValidation,
                    tool_started,
                    tool_call_error(ToolCallErrorCode::InvalidArguments, &error),
                )?;
                return Err(error);
            }
            if let Err(error) = apply_guardrails(
                ctx,
                node,
                services.guardrails,
                GuardrailStage::ToolInput,
                Some(&call.name),
                &call.args,
            )
            .await
            {
                record_tool_call_failure(
                    ctx,
                    node,
                    &call,
                    Some(agent_name),
                    ToolCallPhase::InputGuardrail,
                    tool_started,
                    tool_call_error(ToolCallErrorCode::GuardrailRejected, &error),
                )?;
                return Err(error);
            }
            if let Err(error) = scan_llm_text(ctx, node, &serde_json::to_string(&call.args)?) {
                record_tool_call_failure(
                    ctx,
                    node,
                    &call,
                    Some(agent_name),
                    ToolCallPhase::InputGuardrail,
                    tool_started,
                    tool_call_error(ToolCallErrorCode::GuardrailRejected, &error),
                )?;
                return Err(error);
            }
            // E07a/E08-1 (same registry pre-check as the outer agent loop):
            // every specialist call registers its salted canonical identity
            // hash (run-id salt). Same id + same hash resumes idempotently;
            // same id + different hash fails closed.
            if let Err(error) = crate::agent_runtime::agent_call_identity_hash_for_tool(
                &node.id,
                &ctx.run.run_id,
                all_tools,
                &call.name,
                &call.args,
            )
            .and_then(|hash| {
                crate::agent_runtime::check_used_call_id(&node.id, &mut used_calls, &call.id, &hash)
            }) {
                record_tool_call_failure(
                    ctx,
                    node,
                    &call,
                    Some(agent_name),
                    ToolCallPhase::InputValidation,
                    tool_started,
                    tool_call_error(ToolCallErrorCode::InvalidArguments, &error),
                )?;
                return Err(error);
            }
            let outcome = match Box::pin(execute_agent_tool(
                ctx,
                node,
                services,
                AgentToolInvocation {
                    mcp,
                    tools: all_tools,
                    name: &call.name,
                    call_id: &call.id,
                    offered_mcp: offered_revision,
                    call_number: tool_call_counts[&call.name],
                    args: &call.args,
                    activated_skills: &mut activated_skills,
                    writes,
                },
            ))
            .await
            {
                Ok(outcome) => outcome,
                Err(error) => {
                    record_tool_call_failure(
                        ctx,
                        node,
                        &call,
                        Some(agent_name),
                        ToolCallPhase::Execution,
                        tool_started,
                        tool_call_error(ToolCallErrorCode::ExecutionFailed, &error),
                    )?;
                    return Err(error);
                }
            };
            let (value, mut pending_operation) = match outcome {
                AgentToolOutcome::Result(value) => (value, None),
                AgentToolOutcome::OperationResult {
                    value,
                    operation_id,
                } => (value, Some(operation_id)),
                AgentToolOutcome::Error(value) => (value, None),
                AgentToolOutcome::McpToolUnavailable => {
                    messages.push(record_mcp_tool_unavailable(
                        ctx,
                        node,
                        &call,
                        Some(agent_name),
                        tool_started,
                    )?);
                    continue;
                }
                AgentToolOutcome::Handoff(_) => {
                    let error = StepError::failed(
                        &node.id,
                        format!(
                            "specialist `{agent_name}` received a nested handoff from `{}`",
                            call.name
                        ),
                    );
                    record_tool_call_failure(
                        ctx,
                        node,
                        &call,
                        Some(agent_name),
                        ToolCallPhase::Execution,
                        tool_started,
                        tool_call_error(ToolCallErrorCode::ExecutionFailed, &error),
                    )?;
                    return Err(error);
                }
                AgentToolOutcome::NeedsUser(question) => {
                    let event = tool_call_event(
                        &node.id,
                        Some(agent_name),
                        mcp.server_for(&call.name),
                        &call,
                        &crate::tool_events::question_event_result(&question)?,
                        tool_call_outcome(
                            ToolCallStatus::NeedsUser,
                            ToolCallPhase::Execution,
                            None,
                            tool_started,
                        ),
                        ctx.run
                            .contract
                            .manifest
                            .audit
                            .tool_event_value_limit_bytes_with(
                                &ctx.run.contract.operational_limits,
                            ),
                    )?;
                    ctx.journal.event("tool_call", event).step_err(&node.id)?;
                    return Ok(AgentToolOutcome::NeedsUser(question));
                }
                AgentToolOutcome::NeedsConfirm(confirm) => {
                    let event = tool_call_event(
                        &node.id,
                        Some(agent_name),
                        mcp.server_for(&call.name),
                        &call,
                        &serde_json::to_value(&confirm)?,
                        tool_call_outcome(
                            ToolCallStatus::NeedsConfirmation,
                            ToolCallPhase::Execution,
                            None,
                            tool_started,
                        ),
                        ctx.run
                            .contract
                            .manifest
                            .audit
                            .tool_event_value_limit_bytes_with(
                                &ctx.run.contract.operational_limits,
                            ),
                    )?;
                    ctx.journal.event("tool_call", event).step_err(&node.id)?;
                    return Ok(AgentToolOutcome::NeedsConfirm(confirm));
                }
            };
            if let Err(error) = apply_guardrails(
                ctx,
                node,
                services.guardrails,
                GuardrailStage::ToolOutput,
                Some(&call.name),
                &value,
            )
            .await
            {
                finish_rejected_external_operation(ctx, node, pending_operation.take());
                record_tool_call_failure(
                    ctx,
                    node,
                    &call,
                    Some(agent_name),
                    ToolCallPhase::OutputGuardrail,
                    tool_started,
                    tool_call_error(ToolCallErrorCode::OutputRejected, &error),
                )?;
                return Err(error);
            }
            let failed = value.get("isError").and_then(Value::as_bool) == Some(true);
            let event = tool_call_event(
                &node.id,
                Some(agent_name),
                mcp.server_for(&call.name),
                &call,
                &value,
                tool_call_outcome(
                    if failed {
                        ToolCallStatus::Failed
                    } else {
                        ToolCallStatus::Succeeded
                    },
                    ToolCallPhase::Completed,
                    failed.then(|| tool_reported_error(&value)),
                    tool_started,
                ),
                ctx.run
                    .contract
                    .manifest
                    .audit
                    .tool_event_value_limit_bytes_with(&ctx.run.contract.operational_limits),
            )?;
            let encoded = serde_json::to_string(&value)?;
            if let Err(error) = scan_llm_text(ctx, node, &encoded) {
                finish_rejected_external_operation(ctx, node, pending_operation.take());
                record_tool_call_failure(
                    ctx,
                    node,
                    &call,
                    Some(agent_name),
                    ToolCallPhase::OutputGuardrail,
                    tool_started,
                    tool_call_error(ToolCallErrorCode::OutputRejected, &error),
                )?;
                return Err(error);
            }
            // Every output check has passed: the operation may now be
            // finished with its result available for resend (D03).
            if let Some(operation_id) = pending_operation.take() {
                ctx.run.finish_external_operation(
                    ctx.journal,
                    node,
                    &operation_id,
                    Some(value.clone()),
                )?;
            }
            ctx.journal.event("tool_call", event).step_err(&node.id)?;
            messages.push(ChatMessage::tool_result(call.id, encoded));
        }
        enforce_agent_transcript_limit(ctx, node, &mut messages, Some(specialist_request))?;
    }
    let validation = last_validation_error;
    let message = validation.as_ref().map_or_else(
        || format!("specialist `{agent_name}` iteration budget exceeded: {max_iterations} turns"),
        |error| {
            format!(
                "specialist `{agent_name}` failed final response validation after {max_iterations} iterations: {error}"
            )
        },
    );
    Err(StepError::AgentIterationsExhausted {
        node: node.id.clone(),
        message,
        resource: "iterations",
        used: max_iterations as u64,
        allowed: max_iterations as u64,
        validation,
    })
}
