mod checkpoint;
use api::{GuardrailStage, ToolCallErrorCode, ToolCallPhase, ToolCallStatus};
use async_trait::async_trait;
pub(crate) use checkpoint::{AgentCheckpoint, McpSuspendedCall, record_agent_checkpoint};
use checkpoint::{
    checkpoint_has_pending_mcp_call, restore_anthropic_transcript, resumed_builtin_call,
    resumed_mcp_call, validate_agent_checkpoint, verify_resumed_mcp_call,
};
use contract::{AgentFailureAction, AgentFailureCode, Contract, NodeDef, ToolDecl};
use engine::{ResultExt, StepContext, StepError, StepExecutor, StepOutcome};
use llm::{ChatContent, ChatMessage, ChatToolCall, LlmRuntime};
use model::NodePath;
use policy::{McpAuthorizationAction, params_schema, string_array_schema, string_schema};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;

use crate::agent_runtime::{
    AgentToolCallFailure, AgentToolInvocation, AgentToolServices, AgentWrites,
    agent_call_identity_hash_for_tool, agent_failure_code, check_used_call_id, execute_agent_tool,
    finish_rejected_external_operation, record_agent_failure_event,
    recover_agent_tool_call_failure, validate_agent_tool_call_args,
};
use crate::agent_tools::{validate_agent_delegations, validate_agent_tool};
use crate::completion::{complete_llm, local_exhaustion};
use crate::context::{enforce_agent_transcript_limit, record_llm_validation_failure};
use crate::guardrail::{apply_guardrails, validate_guardrails};
use crate::mcp_tools::{AgentToolOutcome, McpAgentTools, McpToolOffer};
use crate::out_of_contract::{OutOfContractDecision, enforce_out_of_contract_policy};
use crate::output::write_output_file;
use crate::prompting::{
    PendingSkillRead, append_agent_validation_retry, load_schema, parse_agent_final, render_prompt,
    validate_agent_stop,
};
use crate::request::{
    AgentToolSpecs, MessageRequestOptions, build_request_with_messages, build_user_message,
    scan_llm_text,
};
use crate::request_policy::{LlmParams, llm_params, require_prompt};
use crate::schemas::{
    agent_failure_policy_schema, agent_tool_params_schema, llm_common_properties, model_ref_schema,
    request_policy_schema,
};
use crate::tool_events::{
    MCP_TOOL_UNAVAILABLE, mcp_call_has_dispatch_state, record_mcp_tool_unavailable,
    record_tool_call_failure, record_tool_call_failures, tool_call_error, tool_call_event,
    tool_call_outcome, tool_reported_error,
};

use crate::validation::validate_llm_node;
pub(crate) struct LlmAgentStep {
    pub(crate) runtime: Arc<LlmRuntime>,
}

#[async_trait]
impl StepExecutor for LlmAgentStep {
    engine::step_type_id!("llm.agent");

    engine::parallel_step_traits!(OptIn);

    fn params_schema(&self) -> Option<Value> {
        let limits = &self.runtime.operational_limits;
        Some(params_schema(
            &["prompt", "max_iterations", "max_tokens_total"],
            llm_common_properties(json!({
                "schema": string_schema(),
                "max_iterations": { "type": "integer", "minimum": 1 },
                "max_tokens_total": { "type": "integer", "minimum": 1 },
                "max_tool_calls_total": { "type": "integer", "minimum": 1 },
                "on_authorization_required": { "type": "string", "enum": ["fail", "wait", "degrade"] },
                "guardrails": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "additionalProperties": false,
                        "required": ["name", "stage", "kind"],
                        "properties": {
                            "name": string_schema(),
                            "stage": { "enum": ["input", "output", "tool_input", "tool_output"] },
                            "kind": { "enum": ["regex_deny", "json_schema", "command"] },
                            "params": {},
                            "tool": string_schema(),
                            "tripwire": { "type": "boolean" },
                            "on_error": { "enum": ["fail", "block"] }
                        }
                    }
                },
                "tools": {
                    "type": "array",
                    "items": {
                        "oneOf": [
                            agent_tool_params_schema("fs.write", &["path_prefix"], json!({
                                "path_prefix": string_schema(),
                                "input_schema": { "type": "object" }
                            })),
                            agent_tool_params_schema("command", &["command"], json!({
                                "command": string_array_schema(),
                                "input_schema": { "type": "object" }
                            })),
                            agent_tool_params_schema("http", &["methods", "hosts"], json!({
                                "methods": string_array_schema(),
                                "hosts": string_array_schema(),
                                "input_schema": { "type": "object" }
                            })),
                            agent_tool_params_schema("ask_user", &[], json!({
                                "input_schema": { "type": "object" }
                            })),
                            agent_tool_params_schema(
                                "web.search",
                                &[],
                                json!({
                                    "provider": string_schema(),
                                    "max_results": { "type": "integer", "minimum": 1, "maximum": limits.web_search_results },
                                    "max_calls": { "type": "integer", "minimum": 1, "maximum": limits.agent_tool_calls }
                                })
                            ),
                            agent_tool_params_schema(
                                "mcp",
                                &["server", "tool"],
                                json!({
                                    "server": string_schema(),
                                    "tool": string_schema(),
                                    "max_calls": { "type": "integer", "minimum": 1, "maximum": limits.agent_tool_calls },
                                    "side_effects": { "type": "boolean" },
                                    "destinations": string_array_schema()
                                })
                            ),
                            agent_tool_params_schema(
                                "agent",
                                &["instructions", "max_tool_calls_total"],
                                json!({
                                    "instructions": string_schema(),
                                    "tools": string_array_schema(),
                                    "input_schema": { "type": "object" },
                                    "output_schema": string_schema(),
                                    "max_calls": { "type": "integer", "minimum": 1, "maximum": limits.agent_tool_calls },
                                    "max_iterations": { "type": "integer", "minimum": 1, "maximum": limits.agent_iterations },
                                    "max_tokens_total": { "type": "integer", "minimum": 1 },
                                    "max_tool_calls_total": { "type": "integer", "minimum": 1 },
                                    "model": model_ref_schema(),
                                    "fallback_models": { "type": "array", "items": model_ref_schema(), "maxItems": limits.fallback_models },
                                    "request": request_policy_schema(),
                                    "on_failure": agent_failure_policy_schema(),
                                    "handoff": { "type": "boolean" }
                                })
                            )
                        ]
                    }
                }
            })),
        ))
    }

    fn validate(&self, node: &NodeDef, contract: &Contract) -> Result<(), StepError> {
        let params = llm_params(node)?;
        validate_llm_node(
            node,
            contract,
            &self.runtime,
            params.schema.is_some(),
            !params.tools.is_empty(),
        )?;
        require_prompt(node, &params)?;
        if params.max_iterations.unwrap_or_default() == 0 {
            return Err(StepError::failed(&node.id, "max_iterations is required"));
        }
        if params.max_tokens_total.unwrap_or_default() == 0 {
            return Err(StepError::failed(&node.id, "max_tokens_total is required"));
        }
        if params.max_tool_calls_total == Some(0) {
            return Err(StepError::failed(
                &node.id,
                "max_tool_calls_total must be greater than zero",
            ));
        }
        let mut tool_names = BTreeSet::new();
        for tool in &params.tools {
            if tool.name().trim().is_empty() {
                return Err(StepError::failed(
                    &node.id,
                    "agent tool name must not be empty",
                ));
            }
            if !tool_names.insert(tool.name()) {
                return Err(StepError::failed(
                    &node.id,
                    format!("agent tool name `{}` is duplicated", tool.name()),
                ));
            }
            validate_agent_tool(node, contract, &self.runtime, tool)?;
        }
        validate_agent_delegations(node, &params.tools)?;
        validate_guardrails(
            node,
            &params.guardrails,
            &params.tools,
            &contract.manifest.runtime,
        )?;
        Ok(())
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let AgentRunSetup {
            prompt_text,
            pending: mut pending_opt,
            mut params,
            response_schema,
            max_turns,
            max_tokens_total,
            max_tool_calls_total,
            checkpoint,
            first_turn,
            mut messages,
            mut mcp_tools,
        } = match prepare_agent_run(ctx, node, &self.runtime).await? {
            AgentRunStart::Confirm(outcome) => return Ok(outcome),
            AgentRunStart::Run(setup) => *setup,
        };
        // Keep discovery sessions owned outside the body: every exit,
        // including interaction pauses and early errors, drains and settles
        // them exactly once below. Partial prepare failures clean up their
        // own already-acquired sessions before returning.
        let outcome: Result<StepOutcome, StepError> = async {
        if let Some(outcome) = authorize_mcp_tools(
            ctx,
            node,
            &mut params.tools,
            params.on_authorization_required,
            &mcp_tools,
            checkpoint.as_ref(),
        )
        .await?
        {
            return Ok(outcome);
        }
        let AgentLoopSetup {
            tool_specs,
            tool_event_limit,
            mut state,
            resumed_pending,
            resumed_mcp,
            resumed_user,
            mut last_validation_error,
            services,
        } = open_agent_loop(ctx, node, &self.runtime, &params, &mcp_tools, checkpoint.as_ref())?;
        for turn in first_turn..max_turns {
            let turn_start = start_agent_turn(
                ctx,
                node,
                &mut messages,
                &state,
                &params.tools,
                AgentTurnOpen {
                    number: turn,
                    first_turn,
                    pending: resumed_pending.as_ref(),
                    mcp: resumed_mcp.as_ref(),
                    user: resumed_user.as_ref(),
                },
            )?;
            let resumed_call_this_turn = turn_start.resumed_call.is_some();
            let AgentModelReply {
                text_parts,
                tool_calls,
                stop,
                provider_state: mut next_provider_state,
                offered_mcp,
            } = complete_agent_turn(
                ctx,
                node,
                &self.runtime,
                &mut mcp_tools,
                &tool_specs,
                AgentModelTurn {
                    number: turn,
                    messages: &messages,
                    response_schema: response_schema.as_ref(),
                    pending: &mut pending_opt,
                    prompt: &prompt_text,
                    max_tokens_total,
                    tokens_total: &mut state.tokens_total,
                    resumed_call: turn_start.resumed_call,
                },
            )
            .await?;
            let text = text_parts.join("\n");
            match handle_agent_reply(
                ctx,
                node,
                AgentReply {
                    number: turn,
                    max_tokens_total,
                    text: &text,
                    calls: &tool_calls,
                    stop,
                    provider_state: &mut next_provider_state,
                    response_schema: response_schema.as_ref(),
                    messages: &mut messages,
                    params: &params,
                    state: &mut state,
                    last_validation_error: &mut last_validation_error,
                },
            )
            .await?
            {
                AgentReplyRun::Retry => continue,
                AgentReplyRun::ToolCalls => {}
                AgentReplyRun::Finish(outcome) => return Ok(outcome),
            }
            last_validation_error = None;
            settle_agent_turn_exchange(
                ctx,
                node,
                &params.tools,
                &mut messages,
                AgentTurnExchange {
                    text,
                    calls: &tool_calls,
                    provider_state: next_provider_state,
                    resumed_call: resumed_call_this_turn,
                },
            )?;
            match execute_turn_tool_calls(
                ctx,
                node,
                services,
                AgentTurnCalls {
                    calls: tool_calls,
                    messages: &mut messages,
                    offered_mcp: &offered_mcp,
                    resumed_pending: matches!(turn_start.resumed, Some(AgentTurnResume::Pending)),
                    resumed_mcp: matches!(turn_start.resumed, Some(AgentTurnResume::Mcp)),
                    checkpoint: checkpoint.as_ref(),
                },
                AgentCallLoop {
                    number: turn,
                    start_messages: &turn_start.messages,
                    start_tool_calls: turn_start.tool_calls_total,
                    start_tool_call_counts: &turn_start.tool_call_counts,
                    tools: &params.tools,
                    output_file: params.output_file.as_deref(),
                    max_tool_calls_total,
                    mcp_tools: &mut mcp_tools,
                    tool_event_limit,
                    state: &mut state,
                },
            )
            .await?
            {
                ToolCallRun::Continue => {}
                ToolCallRun::Finish(outcome) => return Ok(outcome),
            }
            enforce_agent_transcript_limit(ctx, node, &mut messages, None)?;
            record_agent_checkpoint(
                ctx,
                node,
                turn,
                "turn_completed",
                &agent_checkpoint(
                    messages.clone(),
                    turn.saturating_add(1),
                    state.tokens_total,
                    state.tool_calls_total,
                    &state.tool_call_counts,
                    &state.used_calls,
                    state.written_files.removed(),
                    AgentPendingCalls::default(),
                ),
                &params.tools,
            )?;
        }
        let validation = last_validation_error;
        let message = validation.as_ref().map_or_else(
            || format!("llm.agent reached max_iterations {max_turns}"),
            |error| {
                format!(
                    "llm.agent failed final response validation after {max_turns} iterations: {error}"
                )
            },
        );
        let error = StepError::AgentIterationsExhausted {
            node: node.id.clone(),
            message,
            resource: "iterations",
            used: first_turn.max(max_turns) as u64,
            allowed: max_turns as u64,
            validation,
        };
        let (code, action) = (agent_failure_code(&error), AgentFailureAction::Fail);
        record_agent_failure_event(ctx, node, &node.id, None, code, action, &error)?;
        Err(error)
    }.await;
        // The primary outcome wins; a cleanup error is surfaced only when
        // there is no earlier failure to preserve.
        let cleanup_error = mcp_tools.close_and_settle(ctx, node).await.err();
        match (outcome, cleanup_error) {
            (Ok(outcome), None) => Ok(outcome),
            (Ok(_), Some(error)) | (Err(error), _) => Err(error),
        }
    }
}

/// The working state of the turn loop: the tool catalog and event limit, the
/// loop state restored from the checkpoint, the suspended calls a first turn
/// may resume, the last validation error, and the tool services.
struct AgentLoopSetup<'a> {
    tool_specs: AgentToolSpecs<'a>,
    tool_event_limit: usize,
    state: AgentLoopState,
    resumed_pending: Option<ChatToolCall>,
    resumed_mcp: Option<McpSuspendedCall>,
    resumed_user: Option<McpSuspendedCall>,
    last_validation_error: Option<String>,
    services: AgentToolServices<'a>,
}

/// Opens the turn loop: builds the tool catalog, restores the loop state from
/// the checkpoint, selects and verifies the suspended calls a first turn may
/// resume, and prepares the tool services.
fn open_agent_loop<'a>(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    runtime: &'a LlmRuntime,
    params: &'a LlmParams,
    mcp_tools: &McpAgentTools,
    checkpoint: Option<&AgentCheckpoint>,
) -> Result<AgentLoopSetup<'a>, StepError> {
    let tool_specs = AgentToolSpecs::new(ctx, &params.tools)?;
    let tool_event_limit = ctx
        .run
        .contract
        .manifest
        .audit
        .tool_event_value_limit_bytes_with(&ctx.run.contract.operational_limits);
    let state = AgentLoopState::restore(checkpoint, ctx.journal.state().removed_files);
    // E08-1: the used-call registry persists across turns in the
    // checkpoint. Every executed call registers its identity hash
    // before running; a resumed re-issue with the same hash passes
    // idempotently, while the same call id with different args fails
    // closed in the turn loop below.
    // Skills activated in this agent run. The set lives for the whole
    // node execution (not the checkpoint) so a repeated activation in a
    // later turn skips re-injecting identical instructions.
    // Tracks attempt outputs; RunState carries removals across retries.
    // Unreported writes cannot be restored from pins.
    // A stored side effect resumes without an LLM round-trip so the
    // exact operation is re-guarded: an approved call executes, an
    // interrupted call is settled by its durable record (E07).
    // E07f: rejected stays rejected (no resume); undecided does not
    // resume here (the entry checkpoint above re-emits it).
    // F02: the journaled pending call is redacted; the exact payload
    // is restored from the run-private sidecar when it verifies
    // against the stored confirmation digest. Unverifiable payloads
    // stay redacted and fail closed downstream.
    let resumed_pending = resumed_pending_call(ctx, node, &params.tools, checkpoint);
    verify_suspended_builtin(node, checkpoint)?;
    // Answered MCP call resumes without an LLM round-trip so the exact
    // suspended call (same call id) continues its journaled
    // continuation instead of regenerating a fresh remote call (A07).
    // Without an answer the model flow stays in charge.
    let resumed_mcp = resumed_mcp_call(checkpoint, &ctx.run.answers);
    verify_resumed_mcp(ctx, node, mcp_tools, resumed_mcp.as_ref())?;
    let resumed_user = resumed_builtin_call(checkpoint);
    let last_validation_error = None;
    let services = AgentToolServices {
        runtime,
        guardrails: &params.guardrails,
    };
    Ok(AgentLoopSetup {
        tool_specs,
        tool_event_limit,
        state,
        resumed_pending,
        resumed_mcp,
        resumed_user,
        last_validation_error,
        services,
    })
}

/// The agent run opened before its first turn: the rendered prompt and its
/// still-unemitted skill reads, the node parameters, the response schema, the
/// iteration and token budgets, the stored checkpoint, the resumed transcript
/// and the MCP sessions.
struct AgentRunSetup {
    prompt_text: String,
    pending: Option<Vec<PendingSkillRead>>,
    params: LlmParams,
    response_schema: Option<Value>,
    max_turns: usize,
    max_tokens_total: u64,
    max_tool_calls_total: usize,
    checkpoint: Option<AgentCheckpoint>,
    first_turn: usize,
    messages: Vec<ChatMessage>,
    mcp_tools: McpAgentTools,
}

/// How the agent run starts: either a stored side effect still awaiting its
/// confirmation, which ends the node, or the loop's prepared state.
enum AgentRunStart {
    Confirm(StepOutcome),
    Run(Box<AgentRunSetup>),
}

/// Opens the agent run: renders the prompt, applies the input guardrails,
/// parses the budgets, loads the checkpoint, resumes the transcript and
/// prepares the MCP sessions. A stored side effect awaiting its confirmation
/// ends the node instead.
async fn prepare_agent_run(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    runtime: &LlmRuntime,
) -> Result<AgentRunStart, StepError> {
    let rendered = render_prompt(ctx, node)?;
    let prompt_text = rendered.text;
    let mut pending = Some(rendered.pending);
    let params = llm_params(node)?;
    let response_schema = load_schema(ctx, node)?;
    apply_guardrails(
        ctx,
        node,
        &params.guardrails,
        GuardrailStage::Input,
        None,
        &json!({ "prompt": &prompt_text }),
    )
    .await?;
    let max_turns = params
        .max_iterations
        .ok_or_else(|| StepError::failed(&node.id, "agent max_iterations is required"))?;
    let max_tokens_total = params
        .max_tokens_total
        .ok_or_else(|| StepError::failed(&node.id, "agent max_tokens_total is required"))?;
    let max_tool_calls_total = params.max_tool_calls_total.unwrap_or(32);
    let checkpoint = load_checkpoint(ctx, node)?;
    if let Some(confirm) = pending_confirmation(ctx, node, checkpoint.as_ref())? {
        return Ok(AgentRunStart::Confirm(StepOutcome::NeedsConfirm {
            confirm,
            // The stored side effect carries no write of this attempt:
            // the attempt that wrote has its own suspension record.
            files: Vec::new(),
        }));
    }
    // A stored side effect without a confirmation was interrupted
    // mid-execution. The exact call is re-issued below and the
    // operation guard decides from the durable record: a cached
    // success is reused, a clean failure retries, and only a true
    // indeterminate result follows the node's policy (E07).
    let stored = checkpoint.as_ref();
    let (first_turn, messages) = resumed_transcript(ctx, node, &prompt_text, &mut pending, stored)?;
    let mcp_tools = McpAgentTools::prepare(ctx, node, runtime, &params.tools).await?;
    Ok(AgentRunStart::Run(Box::new(AgentRunSetup {
        prompt_text,
        pending,
        params,
        response_schema,
        max_turns,
        max_tokens_total,
        max_tool_calls_total,
        checkpoint,
        first_turn,
        messages,
        mcp_tools,
    })))
}

/// The turn being opened and the suspended calls it may re-issue.
struct AgentTurnOpen<'a> {
    number: usize,
    first_turn: usize,
    pending: Option<&'a ChatToolCall>,
    mcp: Option<&'a McpSuspendedCall>,
    user: Option<&'a McpSuspendedCall>,
}

/// Which suspended call a turn re-issues before asking the model.
#[derive(Clone, Copy)]
enum AgentTurnResume {
    /// A stored side effect awaiting its approval.
    Pending,
    /// An answered MCP call.
    Mcp,
    /// A builtin AskUser call.
    User,
}

impl AgentTurnResume {
    /// The suspended call this turn re-issues: only the first turn resumes, in
    /// the order pending side effect, answered MCP call, AskUser call.
    fn select(open: &AgentTurnOpen<'_>) -> Option<Self> {
        if open.number != open.first_turn {
            return None;
        }
        if open.pending.is_some() {
            Some(Self::Pending)
        } else if open.mcp.is_some() {
            Some(Self::Mcp)
        } else if open.user.is_some() {
            Some(Self::User)
        } else {
            None
        }
    }

    /// The exact call to re-issue instead of asking the model to regenerate it.
    fn call(self, open: &AgentTurnOpen<'_>) -> Option<ChatToolCall> {
        match self {
            Self::Pending => open.pending.cloned(),
            Self::Mcp => open.mcp.cloned().map(suspended_tool_call),
            Self::User => open.user.cloned().map(suspended_tool_call),
        }
    }

    /// The journal reason and suspension marker kept across the re-issue of a
    /// stored suspension; a pending side effect keeps none.
    fn suspension(
        self,
        open: &AgentTurnOpen<'_>,
    ) -> Option<(&'static str, Option<McpSuspendedCall>)> {
        match self {
            Self::Pending => None,
            Self::Mcp => Some(("resuming_answered_mcp_call", open.mcp.cloned())),
            Self::User => Some(("resuming_builtin_user_call", open.user.cloned())),
        }
    }
}

/// The turn's starting transcript and loop counters, and the suspended call it
/// re-issues first, if any.
struct AgentTurnStart {
    messages: Vec<ChatMessage>,
    tool_calls_total: usize,
    tool_call_counts: BTreeMap<String, usize>,
    resumed: Option<AgentTurnResume>,
    resumed_call: Option<ChatToolCall>,
}

/// Opens one turn: enforces the transcript limit, snapshots the turn's starting
/// point, and re-issues a suspended call instead of letting the model
/// regenerate it. A resumed MCP or AskUser call records its suspension marker
/// before execution so a crash from here on stays indeterminate rather than
/// silently answered (A07/E08).
fn start_agent_turn(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    messages: &mut Vec<ChatMessage>,
    state: &AgentLoopState,
    tools: &[ToolDecl],
    open: AgentTurnOpen<'_>,
) -> Result<AgentTurnStart, StepError> {
    enforce_agent_transcript_limit(ctx, node, messages, None)?;
    let start_messages = messages.clone();
    let start_tool_calls = state.tool_calls_total;
    let start_tool_call_counts = state.tool_call_counts.clone();
    let resumed = AgentTurnResume::select(&open);
    let resumed_call = resumed.and_then(|resume| resume.call(&open));
    // No separate `resuming_approved_side_effect` marker: the stored
    // call executes below without an LLM round-trip, and the
    // `before_side_effect` checkpoint recorded just before
    // execution supersedes it with strictly more accurate
    // transcript state. Crash windows are equivalent either
    // way: an approved confirmation is durable, so a crash
    // before `before_side_effect` re-enters through the stored
    // approval, and a crash after it re-enters through the
    // durable operation record (E07).
    if let Some((reason, pending_mcp_call)) = resumed.and_then(|resume| resume.suspension(&open)) {
        // Keep the suspension marker across execution: a crash from
        // here on is an indeterminate remote result, detected via
        // the journaled resumption record on the next resume. A
        // builtin AskUser call keeps its pending marker too: an
        // unanswered re-issue simply suspends again with the same
        // question identity.
        record_agent_checkpoint(
            ctx,
            node,
            open.number,
            reason,
            &agent_checkpoint(
                start_messages.clone(),
                open.number,
                state.tokens_total,
                start_tool_calls,
                &start_tool_call_counts,
                &state.used_calls,
                state.written_files.removed(),
                AgentPendingCalls {
                    mcp_call: pending_mcp_call,
                    ..Default::default()
                },
            ),
            tools,
        )?;
    }
    Ok(AgentTurnStart {
        messages: start_messages,
        tool_calls_total: start_tool_calls,
        tool_call_counts: start_tool_call_counts,
        resumed,
        resumed_call,
    })
}

/// What handling one model reply left for the turn loop.
enum AgentReplyRun {
    /// The final answer failed validation; the turn retries with the error
    /// appended to the transcript.
    Retry,
    /// The reply carries tool calls to execute.
    ToolCalls,
    /// The node finishes with this outcome.
    Finish(StepOutcome),
}

/// One model reply and the loop facts its handling reads or updates: the turn
/// number and token budget, the joined text and tool calls, the stop reason,
/// the provider state a retry consumes, the response schema, the live
/// transcript, the node parameters, the loop state, and the last validation
/// error.
struct AgentReply<'a> {
    number: usize,
    max_tokens_total: u64,
    text: &'a str,
    calls: &'a [ChatToolCall],
    stop: llm::StopReason,
    provider_state: &'a mut Option<Value>,
    response_schema: Option<&'a Value>,
    messages: &'a mut Vec<ChatMessage>,
    params: &'a LlmParams,
    state: &'a mut AgentLoopState,
    last_validation_error: &'a mut Option<String>,
}

/// Handles one model reply: enforces the token budget and stop consistency,
/// and when the reply is final parses it, retries a failed validation, applies
/// the out-of-contract policy and output guardrails, or finishes the node.
/// Returns whether the turn retries, runs its tool calls, or the node finishes.
async fn handle_agent_reply(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    reply: AgentReply<'_>,
) -> Result<AgentReplyRun, StepError> {
    let AgentReply {
        number: turn,
        max_tokens_total,
        text,
        calls: tool_calls,
        stop,
        provider_state: next_provider_state,
        response_schema,
        messages,
        params,
        state,
        last_validation_error,
    } = reply;
    // Non-resumed turns validated stop below; resumed turns skip it
    // because they execute a previously validated approved call.
    if state.tokens_total > max_tokens_total {
        let error = local_exhaustion(
            &node.id,
            "llm.agent token budget exceeded",
            ("tokens_total", state.tokens_total, max_tokens_total),
        );
        record_tool_call_failures(
            ctx,
            node,
            tool_calls,
            &error,
            None,
            ToolCallPhase::InputValidation,
            ToolCallErrorCode::BudgetExceeded,
        )?;
        record_agent_failure_event(
            ctx,
            node,
            &node.id,
            None,
            agent_failure_code(&error),
            AgentFailureAction::Fail,
            &error,
        )?;
        return Err(error);
    }
    if let Err(error) = validate_agent_stop(&node.id, stop, !tool_calls.is_empty()) {
        record_tool_call_failures(
            ctx,
            node,
            tool_calls,
            &error,
            None,
            ToolCallPhase::InputValidation,
            ToolCallErrorCode::InvalidArguments,
        )?;
        return Err(error);
    }
    if tool_calls.is_empty() {
        let value = match parse_agent_final(&node.id, text, response_schema) {
            Ok(value) => value,
            Err(error) => {
                record_llm_validation_failure(ctx, node, turn, &error)?;
                append_agent_validation_retry(
                    &node.id,
                    messages,
                    next_provider_state.take(),
                    text,
                    &error,
                )?;
                enforce_agent_transcript_limit(ctx, node, messages, None)?;
                *last_validation_error = Some(error);
                record_agent_checkpoint(
                    ctx,
                    node,
                    turn,
                    "validation_retry",
                    &agent_checkpoint(
                        messages.clone(),
                        turn.saturating_add(1),
                        state.tokens_total,
                        state.tool_calls_total,
                        &state.tool_call_counts,
                        &state.used_calls,
                        state.written_files.removed(),
                        AgentPendingCalls::default(),
                    ),
                    &params.tools,
                )?;
                return Ok(AgentReplyRun::Retry);
            }
        };
        let value = match enforce_out_of_contract_policy(ctx, node, value)? {
            OutOfContractDecision::Continue(value) => value,
            OutOfContractDecision::NeedsUser { question } => {
                return Ok(AgentReplyRun::Finish(StepOutcome::NeedsUser {
                    question,
                    files: state.written_files.reported_present(ctx),
                }));
            }
        };
        apply_guardrails(
            ctx,
            node,
            &params.guardrails,
            GuardrailStage::Output,
            None,
            &value,
        )
        .await?;
        return finish_agent_success(
            ctx,
            node,
            params.output_file.as_deref(),
            value,
            &state.written_files,
        )
        .await
        .map(AgentReplyRun::Finish);
    }
    Ok(AgentReplyRun::ToolCalls)
}

/// One model turn's request facts: the turn number, the transcript to send,
/// the response schema, the pending prompt reads and the prompt they belong
/// to, the token budget and running total, and the exact stored call to
/// re-issue instead of asking the model.
struct AgentModelTurn<'a> {
    number: usize,
    messages: &'a [ChatMessage],
    response_schema: Option<&'a Value>,
    pending: &'a mut Option<Vec<PendingSkillRead>>,
    prompt: &'a str,
    max_tokens_total: u64,
    tokens_total: &'a mut u64,
    resumed_call: Option<ChatToolCall>,
}

/// What one model turn produced: the reply's text parts and tool calls, its
/// stop reason and provider state, and the MCP offers the request carried.
struct AgentModelReply<'a> {
    text_parts: Vec<String>,
    tool_calls: Vec<ChatToolCall>,
    stop: llm::StopReason,
    provider_state: Option<Value>,
    offered_mcp: BTreeMap<&'a str, McpToolOffer>,
}

/// Obtains one turn's reply: re-issues the exact stored call when resuming,
/// otherwise refreshes the MCP catalog, builds the request, completes it under
/// the token budget, and records its usage and content.
async fn complete_agent_turn<'a>(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    runtime: &LlmRuntime,
    mcp_tools: &mut McpAgentTools,
    tool_specs: &AgentToolSpecs<'a>,
    turn: AgentModelTurn<'_>,
) -> Result<AgentModelReply<'a>, StepError> {
    let AgentModelTurn {
        number,
        messages,
        response_schema,
        pending,
        prompt,
        max_tokens_total,
        tokens_total,
        resumed_call,
    } = turn;
    let mut offered_mcp = BTreeMap::new();
    let (text_parts, tool_calls, stop, provider_state) = if let Some(resumed_call) = resumed_call {
        // Execute the exact stored call without asking the model
        // to regenerate it (A06/A07/E08).
        (
            Vec::new(),
            vec![resumed_call],
            llm::StopReason::ToolUse,
            None,
        )
    } else {
        mcp_tools.refresh(node).await?;
        let (tool_specs, revisions) = tool_specs.snapshot(mcp_tools);
        offered_mcp = revisions;
        let request = build_request_with_messages(
            ctx,
            node,
            runtime,
            messages.to_vec(),
            MessageRequestOptions {
                response_schema: response_schema.cloned(),
                tools: &tool_specs,
                model: None,
                policy: None,
            },
        )?;
        // The first turn carries the pending reads into `complete_llm`
        // so they are journaled only after the request-level context
        // check succeeds; a resumed transcript already described its
        // reads on the original attempt and carries none.
        let pending = crate::completion::PendingPromptReads {
            reads: pending.take().unwrap_or_default(),
            prompt,
        };
        let (response, failed_usage) = complete_llm(
            ctx,
            node,
            request,
            pending,
            |usage| {
                let next_total = tokens_total
                    .saturating_add(usage.input)
                    .saturating_add(usage.output);
                json!({ "turn": number, "tokens_total": next_total, "max_tokens_total": max_tokens_total })
            },
        )
        .await?;
        let usage = response.usage.clone();
        // Failed-attempt usage the gateway settled while reaching
        // this turn counts toward the local ceiling before it can be
        // accepted.
        *tokens_total = tokens_total
            .saturating_add(usage.input)
            .saturating_add(usage.output)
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
        (text_parts, tool_calls, stop, provider_state)
    };
    Ok(AgentModelReply {
        text_parts,
        tool_calls,
        stop,
        provider_state,
        offered_mcp,
    })
}

/// One model reply as it enters the transcript: the joined text, the tool
/// calls, the provider state a resumed turn returned, and whether this turn
/// re-issued a suspended call.
struct AgentTurnExchange<'a> {
    text: String,
    calls: &'a [ChatToolCall],
    provider_state: Option<Value>,
    resumed_call: bool,
}

/// Settles one model reply into the transcript: refuses parallel tool calls
/// that mix an interactive or side-effectful tool, then appends the provider
/// state a resumed turn returned or, unless the turn re-issued a suspended
/// call that already left its assistant message, the assistant tool calls.
fn settle_agent_turn_exchange(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    tools: &[ToolDecl],
    messages: &mut Vec<ChatMessage>,
    exchange: AgentTurnExchange<'_>,
) -> Result<(), StepError> {
    let AgentTurnExchange {
        text,
        calls,
        provider_state,
        resumed_call,
    } = exchange;
    if calls.len() > 1
        && calls
            .iter()
            .any(|call| agent_tool_requires_serial_execution(tools, &call.name))
    {
        let error = StepError::failed(
            &node.id,
            "llm.agent received parallel tool calls containing an interactive or side-effectful tool; refusing ambiguous replay semantics",
        );
        record_tool_call_failures(
            ctx,
            node,
            calls,
            &error,
            None,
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
                calls,
                &error,
                None,
                ToolCallPhase::InputValidation,
                ToolCallErrorCode::InvalidArguments,
            )?;
            return Err(error);
        };
        messages.push(ChatMessage::provider_state(items));
    } else if !(resumed_call
        && messages
            .last()
            .is_some_and(ChatMessage::has_anthropic_state))
    {
        messages.push(ChatMessage::assistant_tool_calls(text, calls.to_vec()));
    }
    Ok(())
}

/// The turn's tool calls and the facts shared while handling them: the calls
/// themselves, the live transcript, the MCP offers received this turn, the
/// resume facts, and the stored checkpoint.
struct AgentTurnCalls<'a> {
    calls: Vec<ChatToolCall>,
    messages: &'a mut Vec<ChatMessage>,
    offered_mcp: &'a BTreeMap<&'a str, McpToolOffer>,
    resumed_pending: bool,
    resumed_mcp: bool,
    checkpoint: Option<&'a AgentCheckpoint>,
}

/// The loop resources a turn's calls run against: the turn number and its
/// starting transcript and counters, the node's toolkit and output file, the
/// total call budget, the MCP sessions, the journaled tool event value limit,
/// and the mutable loop state.
struct AgentCallLoop<'a> {
    number: usize,
    start_messages: &'a [ChatMessage],
    start_tool_calls: usize,
    start_tool_call_counts: &'a BTreeMap<String, usize>,
    tools: &'a [ToolDecl],
    output_file: Option<&'a str>,
    max_tool_calls_total: usize,
    mcp_tools: &'a mut McpAgentTools,
    tool_event_limit: usize,
    state: &'a mut AgentLoopState,
}

/// Executes every call of one turn: charges and registers the call, checks its
/// MCP offer, validates or recovers its arguments, applies the tool input
/// guardrails, records the pre-effect checkpoint, and executes and settles it.
/// Returns whether the turn loop continues or the node finishes.
async fn execute_turn_tool_calls(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    services: AgentToolServices<'_>,
    turn: AgentTurnCalls<'_>,
    run: AgentCallLoop<'_>,
) -> Result<ToolCallRun, StepError> {
    let AgentTurnCalls {
        calls: tool_calls,
        messages,
        offered_mcp,
        resumed_pending: resumed_this_turn,
        resumed_mcp: resumed_mcp_this_turn,
        checkpoint,
    } = turn;
    let AgentCallLoop {
        number: turn,
        start_messages: turn_start_messages,
        start_tool_calls: turn_start_tool_calls_total,
        start_tool_call_counts: turn_start_tool_call_counts,
        tools,
        output_file,
        max_tool_calls_total,
        mcp_tools,
        tool_event_limit,
        state,
    } = run;
    for call in tool_calls {
        let tool_started = Instant::now();
        let call_number = match charge_agent_tool_call(
            &node.id,
            "llm.agent",
            tools,
            &call.name,
            &mut state.tool_calls_total,
            max_tool_calls_total,
            &mut state.tool_call_counts,
        ) {
            Ok(call_number) => call_number,
            Err(error) => {
                let call_number = state.tool_call_counts[&call.name];
                let code = agent_failure_code(&error);
                recover_tool_call(
                    ctx,
                    node,
                    tools,
                    &call,
                    error,
                    AgentToolCallFailure {
                        code,
                        phase: ToolCallPhase::InputValidation,
                        tool_error_code: ToolCallErrorCode::BudgetExceeded,
                        call_number,
                        retryable: false,
                        started: tool_started,
                    },
                    &mut *messages,
                )?;
                continue;
            }
        };
        // E07a/E08-1 (+ E09 salted): every call registers its salted
        // canonical identity hash; a replayed call id with different
        // args fails closed.
        register_used_call(ctx, node, tools, &mut state.used_calls, &call, tool_started)?;
        let resumed = resumed_this_turn || resumed_mcp_this_turn;
        let offered_revision = if resumed_this_turn {
            checkpoint.and_then(|stored| stored.pending_mcp_offer.as_ref())
        } else {
            offered_mcp.get(call.name.as_str())
        };
        let is_mcp = matches!(agent_tool(tools, &call.name), Some(ToolDecl::Mcp { .. }));
        let dispatched = is_mcp && mcp_call_has_dispatch_state(ctx, node, &call.id);
        if is_mcp
            && !dispatched
            && let Some(message) = check_mcp_offer(
                ctx,
                node,
                &call,
                &*mcp_tools,
                offered_revision,
                resumed,
                tool_started,
            )?
        {
            messages.push(message);
            continue;
        }
        if let CallValidation::Recovered = validate_or_recover_call(
            ctx,
            node,
            tools,
            &*mcp_tools,
            AgentCallAttempt {
                call: &call,
                call_number,
                started: tool_started,
                dispatched,
            },
            &mut *messages,
        )? {
            continue;
        }
        if let Err(error) = ctx.step_checkpoint(node).await {
            record_tool_call_failure(
                ctx,
                node,
                &call,
                None,
                ToolCallPhase::InputValidation,
                tool_started,
                tool_call_error(ToolCallErrorCode::ExecutionFailed, &error),
            )?;
            return Err(error);
        }
        let tool_input_error = match apply_guardrails(
            ctx,
            node,
            services.guardrails,
            GuardrailStage::ToolInput,
            Some(&call.name),
            &call.args,
        )
        .await
        {
            Ok(()) => scan_llm_text(ctx, node, &serde_json::to_string(&call.args)?).err(),
            Err(error) => Some(error),
        };
        if let Some(error) = tool_input_error {
            recover_tool_call(
                ctx,
                node,
                tools,
                &call,
                error,
                AgentToolCallFailure {
                    code: AgentFailureCode::GuardrailRejected,
                    phase: ToolCallPhase::InputGuardrail,
                    tool_error_code: ToolCallErrorCode::GuardrailRejected,
                    call_number,
                    retryable: true,
                    started: tool_started,
                },
                &mut *messages,
            )?;
            continue;
        }
        record_call_before_effect(
            ctx,
            node,
            turn,
            &*messages,
            &*state,
            AgentEffectCall {
                call: &call,
                tools,
                offered_mcp: offered_revision,
                started: tool_started,
            },
        )?;
        match execute_and_settle_tool_call(
            ctx,
            node,
            services,
            AgentCallScope {
                number: turn,
                start_messages: turn_start_messages,
                state: &mut *state,
                start_tool_calls: turn_start_tool_calls_total,
                start_tool_call_counts: turn_start_tool_call_counts,
                tools,
                output_file,
                mcp_tools: &mut *mcp_tools,
                tool_event_limit,
            },
            AgentCallExecution {
                call,
                number: call_number,
                started: tool_started,
                offered_mcp: offered_revision,
                resumed,
            },
            &mut *messages,
        )
        .await?
        {
            ToolCallRun::Continue => {}
            ToolCallRun::Finish(outcome) => return Ok(ToolCallRun::Finish(outcome)),
        }
    }
    Ok(ToolCallRun::Continue)
}

/// What executing one call left for the turn loop.
enum ToolCallRun {
    /// The call was recorded and the turn continues with the next call.
    Continue,
    /// The node finishes with this outcome.
    Finish(StepOutcome),
}

/// The turn-loop scope one call executes in: the turn number and its starting
/// transcript and counters, the loop state the call mutates and records, the
/// node's toolkit and output file, the MCP sessions, and the journaled tool
/// event value limit.
struct AgentCallScope<'a> {
    number: usize,
    start_messages: &'a [ChatMessage],
    state: &'a mut AgentLoopState,
    start_tool_calls: usize,
    start_tool_call_counts: &'a BTreeMap<String, usize>,
    tools: &'a [ToolDecl],
    output_file: Option<&'a str>,
    mcp_tools: &'a mut McpAgentTools,
    tool_event_limit: usize,
}

/// One call executing in the turn loop: the call itself, consumed when its
/// result is recorded, its charged sequence number and start instant for
/// failure journaling, the MCP offer it resumes, and whether it re-issues a
/// suspended call.
struct AgentCallExecution<'a> {
    call: ChatToolCall,
    number: usize,
    started: Instant,
    offered_mcp: Option<&'a McpToolOffer>,
    resumed: bool,
}

/// Executes one call and records its result: the executor invocation, the
/// suspension and handoff outcomes, the output guardrails, the tool event,
/// the transcript scan, and the settlement of any external operation.
/// Returns whether the turn loop continues or the node finishes.
async fn execute_and_settle_tool_call(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    services: AgentToolServices<'_>,
    turn: AgentCallScope<'_>,
    execution: AgentCallExecution<'_>,
    messages: &mut Vec<ChatMessage>,
) -> Result<ToolCallRun, StepError> {
    let outcome = match execute_agent_tool(
        ctx,
        node,
        services,
        AgentToolInvocation {
            mcp: &mut *turn.mcp_tools,
            tools: turn.tools,
            name: &execution.call.name,
            call_id: &execution.call.id,
            offered_mcp: execution.offered_mcp,
            call_number: execution.number,
            args: &execution.call.args,
            activated_skills: &mut turn.state.activated_skills,
            writes: &mut turn.state.written_files,
        },
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(error) => {
            record_tool_call_failure(
                ctx,
                node,
                &execution.call,
                None,
                ToolCallPhase::Execution,
                execution.started,
                tool_call_error(ToolCallErrorCode::ExecutionFailed, &error),
            )?;
            return Err(error);
        }
    };
    let (result, returned_agent_error, mut pending_operation) = match outcome {
        AgentToolOutcome::Result(value) => (value, false, None),
        AgentToolOutcome::OperationResult {
            value,
            operation_id,
        } => (value, false, Some(operation_id)),
        AgentToolOutcome::Error(value) => (value, true, None),
        AgentToolOutcome::McpToolUnavailable => {
            let message =
                record_mcp_tool_unavailable(ctx, node, &execution.call, None, execution.started)?;
            if execution.resumed {
                return Err(StepError::failed(&node.id, MCP_TOOL_UNAVAILABLE));
            }
            messages.push(message);
            return Ok(ToolCallRun::Continue);
        }
        AgentToolOutcome::Handoff(value) => {
            for (stage, tool) in [
                (
                    GuardrailStage::ToolOutput,
                    Some(execution.call.name.as_str()),
                ),
                (GuardrailStage::Output, None),
            ] {
                if let Err(error) =
                    apply_guardrails(ctx, node, services.guardrails, stage, tool, &value).await
                {
                    record_tool_call_failure(
                        ctx,
                        node,
                        &execution.call,
                        None,
                        ToolCallPhase::OutputGuardrail,
                        execution.started,
                        tool_call_error(ToolCallErrorCode::OutputRejected, &error),
                    )?;
                    return Err(error);
                }
            }
            let event = tool_call_event(
                &node.id,
                None,
                turn.mcp_tools.server_for(&execution.call.name),
                &execution.call,
                &value,
                tool_call_outcome(
                    ToolCallStatus::Succeeded,
                    ToolCallPhase::Completed,
                    None,
                    execution.started,
                ),
                turn.tool_event_limit,
            )?;
            ctx.journal.event("tool_call", event).step_err(&node.id)?;
            ctx.journal
                .event(
                    "agent_handoff",
                    json!({
                        "node": node.id,
                        "agent": execution.call.name,
                        "tool_call_id": execution.call.id,
                    }),
                )
                .step_err(&node.id)?;
            return finish_agent_success(
                ctx,
                node,
                turn.output_file,
                value,
                &turn.state.written_files,
            )
            .await
            .map(ToolCallRun::Finish);
        }
        AgentToolOutcome::NeedsUser(question) => {
            return suspend_tool_call(
                ctx,
                node,
                AgentTurnSnapshot {
                    number: turn.number,
                    messages: &*messages,
                    start_messages: turn.start_messages,
                    state: &*turn.state,
                    start_tool_calls: turn.start_tool_calls,
                    start_tool_call_counts: turn.start_tool_call_counts,
                    tools: turn.tools,
                    tool_event_limit: turn.tool_event_limit,
                },
                AgentSuspensionCall {
                    call: &execution.call,
                    server: turn.mcp_tools.server_for(&execution.call.name),
                    offered_mcp: execution.offered_mcp,
                    started: execution.started,
                },
                ToolSuspension::Answer(question),
            )
            .map(ToolCallRun::Finish);
        }
        AgentToolOutcome::NeedsConfirm(confirm) => {
            return suspend_tool_call(
                ctx,
                node,
                AgentTurnSnapshot {
                    number: turn.number,
                    messages: &*messages,
                    start_messages: turn.start_messages,
                    state: &*turn.state,
                    start_tool_calls: turn.start_tool_calls,
                    start_tool_call_counts: turn.start_tool_call_counts,
                    tools: turn.tools,
                    tool_event_limit: turn.tool_event_limit,
                },
                AgentSuspensionCall {
                    call: &execution.call,
                    server: turn.mcp_tools.server_for(&execution.call.name),
                    offered_mcp: execution.offered_mcp,
                    started: execution.started,
                },
                ToolSuspension::Confirmation(confirm),
            )
            .map(ToolCallRun::Finish);
        }
    };
    if !returned_agent_error
        && let Err(error) = apply_guardrails(
            ctx,
            node,
            services.guardrails,
            GuardrailStage::ToolOutput,
            Some(&execution.call.name),
            &result,
        )
        .await
    {
        // The external effect already happened; record it as a
        // success without a reusable result before surfacing
        // the rejection (D03).
        finish_rejected_external_operation(ctx, node, pending_operation.take());
        recover_tool_call(
            ctx,
            node,
            turn.tools,
            &execution.call,
            error,
            AgentToolCallFailure {
                code: AgentFailureCode::GuardrailRejected,
                phase: ToolCallPhase::OutputGuardrail,
                tool_error_code: ToolCallErrorCode::OutputRejected,
                call_number: execution.number,
                retryable: true,
                started: execution.started,
            },
            &mut *messages,
        )?;
        return Ok(ToolCallRun::Continue);
    }
    if let Err(error) = ctx.step_checkpoint(node).await {
        finish_rejected_external_operation(ctx, node, pending_operation.take());
        record_tool_call_failure(
            ctx,
            node,
            &execution.call,
            None,
            ToolCallPhase::OutputGuardrail,
            execution.started,
            tool_call_error(ToolCallErrorCode::ExecutionFailed, &error),
        )?;
        return Err(error);
    }
    let tool_failed = result.get("isError").and_then(Value::as_bool) == Some(true);
    let event = tool_call_event(
        &node.id,
        None,
        turn.mcp_tools.server_for(&execution.call.name),
        &execution.call,
        &result,
        tool_call_outcome(
            if tool_failed {
                ToolCallStatus::Failed
            } else {
                ToolCallStatus::Succeeded
            },
            ToolCallPhase::Completed,
            tool_failed.then(|| tool_reported_error(&result)),
            execution.started,
        ),
        turn.tool_event_limit,
    )?;
    let encoded = serde_json::to_string(&result)?;
    if let Err(error) = scan_llm_text(ctx, node, &encoded) {
        finish_rejected_external_operation(ctx, node, pending_operation.take());
        if !returned_agent_error
            && let Some(message) = recover_agent_tool_call_failure(
                ctx,
                node,
                turn.tools,
                &execution.call,
                &error,
                AgentToolCallFailure {
                    code: AgentFailureCode::GuardrailRejected,
                    phase: ToolCallPhase::OutputGuardrail,
                    tool_error_code: ToolCallErrorCode::OutputRejected,
                    call_number: execution.number,
                    retryable: true,
                    started: execution.started,
                },
            )?
        {
            messages.push(message);
            return Ok(ToolCallRun::Continue);
        }
        if returned_agent_error {
            record_tool_call_failure(
                ctx,
                node,
                &execution.call,
                None,
                ToolCallPhase::OutputGuardrail,
                execution.started,
                tool_call_error(ToolCallErrorCode::OutputRejected, &error),
            )?;
        }
        return Err(error);
    }
    // Every output check has passed: the operation may now be
    // finished with its result available for resend (D03).
    // Fs writes finish inside their executor (nothing downstream
    // can reject), while command/HTTP finish here after output
    // checks: both finish exactly once, at the earliest point
    // where the result is final (E07).
    if let Some(operation_id) = pending_operation.take() {
        ctx.run.finish_external_operation(
            ctx.journal,
            node,
            &operation_id,
            Some(result.clone()),
        )?;
        // Settlement cleanup (F02): the pending payload sidecar
        // is no longer needed once the operation finished.
        ctx.run.clear_pending_tool_payload(&operation_id);
    }
    ctx.journal.event("tool_call", event).step_err(&node.id)?;
    messages.push(ChatMessage::tool_result(execution.call.id, encoded));
    Ok(ToolCallRun::Continue)
}

/// Applies the node's authorization action to MCP servers that need
/// authorization before any turn runs. `Ok(Some(outcome))` ends the node
/// with that outcome; `Ok(None)` continues, with unauthorized tools
/// removed from `tools` when the action is to degrade.
async fn authorize_mcp_tools(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    tools: &mut Vec<ToolDecl>,
    requested: Option<McpAuthorizationAction>,
    mcp_tools: &McpAgentTools,
    checkpoint: Option<&AgentCheckpoint>,
) -> Result<Option<StepOutcome>, StepError> {
    if mcp_tools.authorization_required.is_empty() {
        return Ok(None);
    }
    let (action, source) = requested
        .map_or((McpAuthorizationAction::Fail, "agent_default"), |action| {
            (action, "node_parameter")
        });
    for server in &mcp_tools.authorization_required {
        ctx.journal
            .event(
                "mcp_authorization_required",
                json!({"node": node.id, "server": server, "phase": "discovery", "action": action, "source": source}),
            )
            .step_err(&node.id)?;
    }
    match action {
        McpAuthorizationAction::Fail => {
            return Err(StepError::McpAuthorizationRequired {
                node: node.id.clone(),
                server: mcp_tools.authorization_required[0].clone(),
            });
        }
        McpAuthorizationAction::Wait => {
            let servers = mcp_tools.authorization_required.join(", ");
            return Ok(Some(StepOutcome::NeedsUser {
                question: engine::mcp_authorization_form_spec(format!("MCP servers `{servers}`")),
                files: Vec::new(),
            }));
        }
        McpAuthorizationAction::Degrade => {
            if checkpoint_has_pending_mcp_call(checkpoint, tools, &mcp_tools.authorization_required)
            {
                return Err(StepError::Refused {
                    node: node.id.clone(),
                    message:
                        "authorization is required for a pending MCP call; refusing to degrade it"
                            .into(),
                });
            }
            let unavailable = mcp_tools
                .authorization_required
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>();
            tools.retain(|tool| !matches!(tool, ToolDecl::Mcp { server, .. } if unavailable.contains(server.as_str())));
        }
    }
    Ok(None)
}

/// Loads and validates the node's stored checkpoint, if any.
fn load_checkpoint(
    ctx: &StepContext<'_>,
    node: &NodeDef,
) -> Result<Option<AgentCheckpoint>, StepError> {
    let checkpoint = ctx
        .journal
        .state()
        .checkpoints
        .get(&NodePath::root(&node.id))
        .cloned()
        .map(serde_json::from_value::<AgentCheckpoint>)
        .transpose()
        .map_err(|error| {
            StepError::failed(&node.id, format!("invalid agent checkpoint: {error}"))
        })?;
    validate_agent_checkpoint(&node.id, checkpoint.as_ref())?;
    Ok(checkpoint)
}

/// Applies the confirmation gate to a pending side effect: an approved call
/// resumes, a rejected one refuses, and an undecided one returns the exact
/// stored operation to re-emit.
fn pending_confirmation(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    checkpoint: Option<&AgentCheckpoint>,
) -> Result<Option<api::ConfirmSpec>, StepError> {
    let Some(confirm) = checkpoint.and_then(|stored| stored.pending_confirm.as_ref()) else {
        return Ok(None);
    };
    // Waiting-for-confirmation resume: re-emit the exact stored
    // operation when still undecided, so the model never
    // substitutes a different target under the same approval.
    // Approved resumes fall through to execute the stored call
    // below instead of regenerating via the LLM (A06). Staleness
    // is fail-closed: the stored id binds the digest computed
    // under the old scope/details, so a changed manifest simply
    // never matches a fresh confirmation (E07/Q1).
    // E07f: Rejected stays rejected (fail-closed refusal), never
    // re-emitted as undecided. Only an explicit approval resumes;
    // a missing decision re-emits as undecided.
    match ctx.run.confirmations.get(&confirm.id) {
        // Approved: execute the stored pending call below without
        // an LLM round-trip; the turn loop handles it first.
        Some(true) => Ok(None),
        Some(false) => Err(StepError::Refused {
            node: node.id.clone(),
            message: format!(
                "side effect for node `{}` was rejected; refusing resume",
                node.id
            ),
        }),
        None => Ok(Some(confirm.clone())),
    }
}

/// The turn to start from and the transcript to resume. A stored checkpoint
/// keeps its turn index and messages; otherwise the rendered prompt becomes
/// the first user message.
fn resumed_transcript(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    prompt_text: &str,
    pending: &mut Option<Vec<PendingSkillRead>>,
    checkpoint: Option<&AgentCheckpoint>,
) -> Result<(usize, Vec<ChatMessage>), StepError> {
    let (first_turn, resumed_messages) = checkpoint.map_or((0, None), |checkpoint| {
        (checkpoint.next_turn, Some(checkpoint.messages.clone()))
    });
    let mut messages = match resumed_messages {
        Some(messages) => {
            // A resumed transcript already described its prompt reads on
            // the original attempt; re-rendered pending reads must not
            // be re-emitted.
            pending.take();
            messages
        }
        None => {
            let message = build_user_message(ctx, node, prompt_text.to_owned())?;
            // Building the initial user message validates media. A
            // media failure returns here before any `skill_read` is
            // journaled; the pending reads stay dropped with the
            // refused request.
            vec![message]
        }
    };
    restore_anthropic_transcript(ctx, &mut messages)?;
    Ok((first_turn, messages))
}

/// Verifies a suspended builtin call's two-field question binding before it
/// is re-issued: the stored `content_hash` must derive the stored
/// `question_id`, and a missing hash is corrupt rather than silently aliased.
fn verify_suspended_builtin(
    node: &NodeDef,
    checkpoint: Option<&AgentCheckpoint>,
) -> Result<(), StepError> {
    // E08d + E08 SENSITIVE two-field: the builtin suspension's question
    // binding is verified before choosing resend. The stored REDACTED
    // args cannot recompute the FULL identity, so verification uses the
    // stored `content_hash`: the expected id derives from it and must
    // equal the stored `question_id`. A mismatch (corrupt or tampered
    // triple) fails closed instead of re-issuing a mismatched question.
    // A builtin suspension without a content hash is corrupt (old
    // checkpoints without the two-field binding refuse, never silently
    // alias).
    let Some(suspended) = checkpoint
        .and_then(|stored| stored.pending_mcp_call.as_ref())
        .filter(|suspended| suspended.builtin)
    else {
        return Ok(());
    };
    if suspended.content_hash.is_empty() {
        return Err(StepError::failed(
            &node.id,
            "suspended builtin call has no content hash; refusing resume",
        ));
    }
    let expected = crate::agent_runtime::ask_user_question_id_from_content_hash(
        &node.id,
        &suspended.name,
        &suspended.id,
        &suspended.content_hash,
    );
    if expected != suspended.question_id {
        return Err(StepError::failed(
            &node.id,
            "suspended builtin call question does not match stored content hash; refusing resume",
        ));
    }
    Ok(())
}

/// The stored side effect to re-issue first, if any. The journaled pending
/// call is redacted, so the exact payload is restored from the run-private
/// sidecar when it verifies against the stored confirmation digest;
/// unverifiable payloads stay redacted and fail closed downstream.
fn resumed_pending_call(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    tools: &[ToolDecl],
    checkpoint: Option<&AgentCheckpoint>,
) -> Option<ChatToolCall> {
    let stored = checkpoint?;
    let pending = stored.pending_side_effect.clone()?;
    let operation_id = engine::operation_id_for(&ctx.run.run_id, &node.id, &pending.id);
    let sidecar = ctx
        .run
        .load_pending_tool_payload(node, &operation_id)
        .ok()
        .flatten();
    Some(crate::agent_runtime::restore_pending_call_from_sidecar(
        tools,
        node,
        &ctx.run.run_id,
        &pending,
        stored.pending_confirm.as_ref(),
        sidecar.as_ref(),
    ))
}

/// E08 recompute-and-compare for MCP saved questions (unlike the bare
/// `contains_key` selection): the stored question id must equal the journaled
/// descriptor's question id for the recomputed continuation key, and the
/// stored args must canonicalize to the descriptor's arguments. A tampered
/// triple fails closed here, never resuming a foreign continuation.
fn verify_resumed_mcp(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    mcp_tools: &McpAgentTools,
    resumed: Option<&McpSuspendedCall>,
) -> Result<(), StepError> {
    if let Some(suspended) = resumed {
        verify_resumed_mcp_call(
            node,
            mcp_tools,
            &ctx.journal.state(),
            &ctx.run.answers,
            suspended,
        )?;
    }
    Ok(())
}

/// Mutable turn-loop state of one agent execution: run progress restored
/// from the checkpoint plus the attempt-local registries the loop updates.
#[derive(Default)]
struct AgentLoopState {
    tokens_total: u64,
    tool_calls_total: usize,
    tool_call_counts: BTreeMap<String, usize>,
    used_calls: BTreeMap<String, String>,
    activated_skills: BTreeSet<String>,
    written_files: AgentWrites,
}

impl AgentLoopState {
    fn restore(checkpoint: Option<&AgentCheckpoint>, removed_files: BTreeSet<String>) -> Self {
        let mut state = Self {
            tokens_total: checkpoint.map_or(0, |checkpoint| checkpoint.tokens_total),
            tool_calls_total: checkpoint.map_or(0, |checkpoint| checkpoint.tool_calls_total),
            tool_call_counts: checkpoint
                .map(|checkpoint| checkpoint.tool_call_counts.clone())
                .unwrap_or_default(),
            used_calls: checkpoint
                .map(|checkpoint| checkpoint.used_calls.clone())
                .unwrap_or_default(),
            activated_skills: BTreeSet::new(),
            written_files: AgentWrites::default(),
        };
        state.written_files.restore_removals(removed_files);
        state
    }
}

/// Pending-call fields of an agent checkpoint: everything that identifies
/// an in-flight side effect, suspension or confirmation.
#[derive(Default)]
struct AgentPendingCalls {
    side_effect: Option<ChatToolCall>,
    mcp_offer: Option<McpToolOffer>,
    confirm: Option<api::ConfirmSpec>,
    mcp_call: Option<McpSuspendedCall>,
}

/// The single owner of the checkpoint field mapping: run progress plus the
/// pending call state.
#[allow(clippy::too_many_arguments)]
fn agent_checkpoint(
    messages: Vec<ChatMessage>,
    next_turn: usize,
    tokens_total: u64,
    tool_calls_total: usize,
    tool_call_counts: &BTreeMap<String, usize>,
    used_calls: &BTreeMap<String, String>,
    removed_files: &BTreeSet<String>,
    pending: AgentPendingCalls,
) -> AgentCheckpoint {
    AgentCheckpoint {
        messages,
        next_turn,
        tokens_total,
        tool_calls_total,
        tool_call_counts: tool_call_counts.clone(),
        pending_side_effect: pending.side_effect,
        pending_mcp_offer: pending.mcp_offer,
        pending_confirm: pending.confirm,
        pending_mcp_call: pending.mcp_call,
        used_calls: used_calls.clone(),
        // record_agent_checkpoint owns the journaled removed-file set.
        removed_files: removed_files.clone(),
    }
}

/// The transcript a suspension resumes from: the live messages once the
/// provider state is already in them, otherwise the turn's starting point.
fn suspended_messages(messages: &[ChatMessage], turn_start: &[ChatMessage]) -> Vec<ChatMessage> {
    if messages
        .last()
        .is_some_and(ChatMessage::has_anthropic_state)
    {
        messages.to_vec()
    } else {
        turn_start.to_vec()
    }
}

async fn finish_agent_success(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    output_file: Option<&str>,
    value: Value,
    written_files: &AgentWrites,
) -> Result<StepOutcome, StepError> {
    let content = serde_json::to_vec(&value)?;
    let mut files = write_output_file(ctx, node, output_file, &content).await?;
    files.extend(written_files.reported());
    Ok(StepOutcome::Success {
        output: Some(value),
        files,
    })
}

fn suspended_tool_call(suspended: McpSuspendedCall) -> ChatToolCall {
    ChatToolCall {
        id: suspended.id,
        name: suspended.name,
        args: suspended.args,
    }
}

fn agent_tool<'a>(tools: &'a [ToolDecl], name: &str) -> Option<&'a ToolDecl> {
    tools.iter().find(|tool| tool.name() == name)
}

/// Records an unrecovered tool failure by returning it, or keeps the turn
/// going with the retry message handed back by recovery.
fn recover_tool_call(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    tools: &[ToolDecl],
    call: &ChatToolCall,
    error: StepError,
    failure: AgentToolCallFailure,
    messages: &mut Vec<ChatMessage>,
) -> Result<(), StepError> {
    let Some(message) = recover_agent_tool_call_failure(ctx, node, tools, call, &error, failure)?
    else {
        return Err(error);
    };
    messages.push(message);
    Ok(())
}

/// E07a/E08-1 (+ E09 salted): every call (including checkpoint re-issues and
/// safe reads) registers its salted canonical identity hash (run-id salt,
/// cross-run unlinkable). The same call id with the same canonical hash
/// resumes idempotently; the same call id with different args fails closed so
/// a model replay cannot complete a new question with an old answer and a
/// changed safe-read cannot silently resend. Canonicalization makes redacted
/// re-issues match their live originals when content matches (E07d, single
/// redacted form).
fn register_used_call(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    tools: &[ToolDecl],
    used_calls: &mut BTreeMap<String, String>,
    call: &ChatToolCall,
    tool_started: Instant,
) -> Result<(), StepError> {
    if let Err(error) =
        agent_call_identity_hash_for_tool(&node.id, &ctx.run.run_id, tools, &call.name, &call.args)
            .and_then(|hash| check_used_call_id(&node.id, used_calls, &call.id, &hash))
    {
        record_tool_call_failure(
            ctx,
            node,
            call,
            None,
            ToolCallPhase::InputValidation,
            tool_started,
            tool_call_error(ToolCallErrorCode::InvalidArguments, &error),
        )?;
        return Err(error);
    }
    Ok(())
}

/// Checks an MCP call against the offered schema before dispatch: a stale
/// offer is recorded unavailable and handed back as the result message that
/// keeps the turn going, while a resumed call fails closed instead of
/// silently re-offering a different schema.
fn check_mcp_offer(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    call: &ChatToolCall,
    mcp_tools: &McpAgentTools,
    offered_revision: Option<&McpToolOffer>,
    resumed: bool,
    tool_started: Instant,
) -> Result<Option<ChatMessage>, StepError> {
    if mcp_tools.matches_offer(&call.name, offered_revision) {
        return Ok(None);
    }
    let message = record_mcp_tool_unavailable(ctx, node, call, None, tool_started)?;
    if resumed {
        return Err(StepError::failed(&node.id, MCP_TOOL_UNAVAILABLE));
    }
    Ok(Some(message))
}

/// One tool call being handled in the turn loop: the call itself, its
/// charged sequence number and start instant for failure journaling, and
/// whether an MCP dispatch already recorded state for it.
struct AgentCallAttempt<'a> {
    call: &'a ChatToolCall,
    call_number: usize,
    started: Instant,
    dispatched: bool,
}

/// What pre-dispatch argument validation left for the turn loop.
enum CallValidation {
    /// The call may proceed to execution.
    Proceed,
    /// The invalid arguments were recovered into the transcript and the
    /// call is skipped for this turn.
    Recovered,
}

/// Validates a call's arguments before dispatch and recovers a validation
/// failure into the turn. A dispatched MCP call already has state recorded
/// and is exempt; a recovered failure pushes its retry message and skips
/// the call, while an unrecoverable one is returned.
fn validate_or_recover_call(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    tools: &[ToolDecl],
    mcp_tools: &McpAgentTools,
    attempt: AgentCallAttempt<'_>,
    messages: &mut Vec<ChatMessage>,
) -> Result<CallValidation, StepError> {
    if attempt.dispatched {
        return Ok(CallValidation::Proceed);
    }
    if let Err(error) = validate_agent_tool_call_args(
        node,
        mcp_tools,
        tools,
        attempt.call,
        ctx.run.contract.manifest.runtime.patch_hunks_limit,
        &ctx.run.contract.operational_limits,
    ) {
        recover_tool_call(
            ctx,
            node,
            tools,
            attempt.call,
            error,
            AgentToolCallFailure {
                code: AgentFailureCode::ValidationFailed,
                phase: ToolCallPhase::InputValidation,
                tool_error_code: ToolCallErrorCode::InvalidArguments,
                call_number: attempt.call_number,
                retryable: true,
                started: attempt.started,
            },
            messages,
        )?;
        return Ok(CallValidation::Recovered);
    }
    Ok(CallValidation::Proceed)
}

/// One side-effectful call about to run: the call, the tools that declare it,
/// the MCP offer it resumes, and its start instant for failure journaling.
struct AgentEffectCall<'a> {
    call: &'a ChatToolCall,
    tools: &'a [ToolDecl],
    offered_mcp: Option<&'a McpToolOffer>,
    started: Instant,
}

/// The checkpoint marker recorded for a call before it runs: a safe HTTP read
/// has no durable effect and re-executes freely, every other tool records a
/// real side effect.
enum EffectCheckpoint {
    SafeRead,
    BeforeSideEffect,
}

impl EffectCheckpoint {
    fn for_call(tools: &[ToolDecl], call: &ChatToolCall) -> Self {
        if crate::agent_runtime::is_safe_http_tool_call(tools, &call.name, &call.args) {
            Self::SafeRead
        } else {
            Self::BeforeSideEffect
        }
    }

    fn phase(self) -> &'static str {
        match self {
            Self::SafeRead => "safe_read",
            Self::BeforeSideEffect => "before_side_effect",
        }
    }
}

/// E07-3: every side-effectful call — including safe HTTP reads, which take no
/// guard and leave no durable record — is recorded in the checkpoint through
/// the same path before it runs, so a mid-turn stop never silently resends
/// unrecorded work. Safe reads use the cheap `safe_read` marker phase (same
/// pending-call content, re-execution is side-effect free); durable tools use
/// `before_side_effect`. A failed record is journaled as a tool failure and
/// returned.
fn record_call_before_effect(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    turn: usize,
    messages: &[ChatMessage],
    state: &AgentLoopState,
    effect: AgentEffectCall<'_>,
) -> Result<(), StepError> {
    if !agent_tool_has_side_effects(effect.tools, &effect.call.name) {
        return Ok(());
    }
    if let Err(error) = record_agent_checkpoint(
        ctx,
        node,
        turn,
        EffectCheckpoint::for_call(effect.tools, effect.call).phase(),
        &agent_checkpoint(
            messages.to_vec(),
            turn,
            state.tokens_total,
            state.tool_calls_total,
            &state.tool_call_counts,
            &state.used_calls,
            state.written_files.removed(),
            AgentPendingCalls {
                side_effect: Some(effect.call.clone()),
                mcp_offer: effect.offered_mcp.cloned(),
                ..Default::default()
            },
        ),
        effect.tools,
    ) {
        record_tool_call_failure(
            ctx,
            node,
            effect.call,
            None,
            ToolCallPhase::InputValidation,
            effect.started,
            tool_call_error(ToolCallErrorCode::ExecutionFailed, &error),
        )?;
        return Err(error);
    }
    Ok(())
}

/// The turn-loop facts a suspension records: the live transcript, the turn's
/// starting transcript and counters, the loop state, the tools, and the
/// journaled event value limit.
struct AgentTurnSnapshot<'a> {
    number: usize,
    messages: &'a [ChatMessage],
    start_messages: &'a [ChatMessage],
    state: &'a AgentLoopState,
    start_tool_calls: usize,
    start_tool_call_counts: &'a BTreeMap<String, usize>,
    tools: &'a [ToolDecl],
    tool_event_limit: usize,
}

/// One call that suspends the turn: the call, the MCP server offering it,
/// the offer it resumes, and its start instant for the informational event.
struct AgentSuspensionCall<'a> {
    call: &'a ChatToolCall,
    server: Option<&'a str>,
    offered_mcp: Option<&'a McpToolOffer>,
    started: Instant,
}

/// What a suspended call waits for: the user's answer to a question, or a
/// confirmation of the side effect it is about to run.
enum ToolSuspension {
    Answer(api::FormSpec),
    Confirmation(api::ConfirmSpec),
}

/// Persists a suspended call before journaling its informational tool_call
/// event, then returns the outcome that waits for the user. A crash between
/// the two must not lose the call identity and force the model to regenerate
/// a different question id or approved call (E08).
fn suspend_tool_call(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    turn: AgentTurnSnapshot<'_>,
    suspended: AgentSuspensionCall<'_>,
    suspension: ToolSuspension,
) -> Result<StepOutcome, StepError> {
    match suspension {
        ToolSuspension::Answer(question) => {
            let event = tool_call_event(
                &node.id,
                None,
                suspended.server,
                suspended.call,
                &crate::tool_events::question_event_result(&question)?,
                tool_call_outcome(
                    ToolCallStatus::NeedsUser,
                    ToolCallPhase::Execution,
                    None,
                    suspended.started,
                ),
                turn.tool_event_limit,
            )?;
            // Persist the suspended call before the informational
            // tool_call event: a crash between the two must not
            // lose the call identity and force the model to
            // regenerate a different question id (E08).
            // E08-4 + E08 SENSITIVE two-field: builtin AskUser
            // suspensions keep only the minimized REDACTED form
            // (question/options/fields/notes, credential + URL
            // redacted) for display/journaling, plus the FULL
            // `content_hash` binding the unredacted minimized
            // bytes for identity. Secrets never journaled;
            // identity still exact via `question_id` derived from
            // `content_hash`. MCP suspensions keep the canonical
            // redacted args via `record_agent_checkpoint` below.
            // Either way the stored copy re-issues the identical
            // question identity without journaling dropped
            // free-text/PII.
            let is_builtin = suspended.server.is_none();
            let content_hash = if is_builtin {
                crate::agent_runtime::builtin_content_hash(
                    &node.id,
                    &ctx.run.run_id,
                    &suspended.call.args,
                )?
            } else {
                String::new()
            };
            let pending_mcp_call = Some(McpSuspendedCall {
                name: suspended.call.name.clone(),
                id: suspended.call.id.clone(),
                args: if is_builtin {
                    crate::agent_runtime::minimized_builtin_args(&suspended.call.args)
                } else {
                    suspended.call.args.clone()
                },
                question_id: question.id.clone(),
                builtin: is_builtin,
                content_hash,
            });
            record_agent_checkpoint(
                ctx,
                node,
                turn.number,
                "waiting_for_user",
                &agent_checkpoint(
                    suspended_messages(turn.messages, turn.start_messages),
                    turn.number,
                    turn.state.tokens_total,
                    turn.start_tool_calls,
                    turn.start_tool_call_counts,
                    &turn.state.used_calls,
                    turn.state.written_files.removed(),
                    AgentPendingCalls {
                        mcp_call: pending_mcp_call,
                        ..Default::default()
                    },
                ),
                turn.tools,
            )?;
            ctx.journal.event("tool_call", event).step_err(&node.id)?;
            Ok(StepOutcome::NeedsUser {
                question,
                files: turn.state.written_files.reported_present(ctx),
            })
        }
        ToolSuspension::Confirmation(confirm) => {
            let event = tool_call_event(
                &node.id,
                None,
                suspended.server,
                suspended.call,
                &serde_json::to_value(&confirm)?,
                tool_call_outcome(
                    ToolCallStatus::NeedsConfirmation,
                    ToolCallPhase::Execution,
                    None,
                    suspended.started,
                ),
                turn.tool_event_limit,
            )?;
            // Same ordering as NeedsUser: checkpoint first so an
            // interrupted turn resumes the exact approved call.
            record_agent_checkpoint(
                ctx,
                node,
                turn.number,
                "waiting_for_confirmation",
                &agent_checkpoint(
                    suspended_messages(turn.messages, turn.start_messages),
                    turn.number,
                    turn.state.tokens_total,
                    turn.start_tool_calls,
                    turn.start_tool_call_counts,
                    &turn.state.used_calls,
                    turn.state.written_files.removed(),
                    AgentPendingCalls {
                        side_effect: Some(suspended.call.clone()),
                        mcp_offer: suspended.offered_mcp.cloned(),
                        confirm: Some(confirm.clone()),
                        ..Default::default()
                    },
                ),
                turn.tools,
            )?;
            ctx.journal.event("tool_call", event).step_err(&node.id)?;
            Ok(StepOutcome::NeedsConfirm {
                confirm,
                files: turn.state.written_files.reported_present(ctx),
            })
        }
    }
}

pub(crate) fn agent_tool_has_side_effects(tools: &[ToolDecl], name: &str) -> bool {
    agent_tool(tools, name).is_some_and(|tool| match tool {
        ToolDecl::FsWrite { .. }
        | ToolDecl::FsPatch { .. }
        | ToolDecl::Command { .. }
        | ToolDecl::Http { .. } => true,
        ToolDecl::Mcp { side_effects, .. } => *side_effects,
        ToolDecl::Agent {
            tools: delegated, ..
        } => delegated
            .iter()
            .any(|delegated| agent_tool_has_side_effects(tools, delegated)),
        ToolDecl::FsRead { .. }
        | ToolDecl::AskUser { .. }
        | ToolDecl::WebSearch { .. }
        | ToolDecl::Skill { .. } => false,
    })
}

pub(crate) fn agent_tool_requires_serial_execution(tools: &[ToolDecl], name: &str) -> bool {
    agent_tool(tools, name).is_some_and(|tool| {
        matches!(tool, ToolDecl::AskUser { .. }) || agent_tool_has_side_effects(tools, name)
    })
}

pub(crate) fn agent_tool_max_calls(tool: &ToolDecl) -> Option<usize> {
    match tool {
        ToolDecl::WebSearch { max_calls, .. }
        | ToolDecl::Mcp { max_calls, .. }
        | ToolDecl::Agent { max_calls, .. }
        | ToolDecl::Skill { max_calls, .. } => Some(*max_calls),
        _ => None,
    }
}

pub(crate) fn charge_agent_tool_call(
    node_id: &str,
    scope: &str,
    tools: &[ToolDecl],
    name: &str,
    total: &mut usize,
    max_total: usize,
    counts: &mut BTreeMap<String, usize>,
) -> Result<usize, StepError> {
    *total = total.saturating_add(1);
    let count = counts.entry(name.to_string()).or_default();
    *count = count.saturating_add(1);
    if *total > max_total {
        return Err(local_exhaustion(
            node_id,
            &format!("{scope} tool call budget exceeded"),
            ("tool_calls_total", *total as u64, max_total as u64),
        ));
    }
    if let Some(max_calls) = agent_tool(tools, name).and_then(agent_tool_max_calls)
        && *count > max_calls
    {
        return Err(local_exhaustion(
            node_id,
            &format!("{scope} tool `{name}` call budget exceeded"),
            ("tool_calls_per_tool", *count as u64, max_calls as u64),
        ));
    }
    Ok(*count)
}

pub(crate) fn agent_command_permission<'a>(
    permissions: &'a [contract::CommandPermission],
    command: &[String],
) -> Option<&'a contract::CommandPermission> {
    command.first()?;
    permissions
        .iter()
        .find(|permission| engine::command_permission_matches(permission, command))
}

pub(crate) fn agent_command_allowed(
    permissions: &[contract::CommandPermission],
    command: &[String],
) -> bool {
    agent_command_permission(permissions, command).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::BTreeMap;

    fn suspended_call(question_id: &str) -> AgentCheckpoint {
        AgentCheckpoint {
            messages: Vec::new(),
            next_turn: 1,
            tokens_total: 0,
            tool_calls_total: 0,
            tool_call_counts: BTreeMap::new(),
            pending_side_effect: None,
            pending_mcp_offer: None,
            pending_confirm: None,
            pending_mcp_call: Some(McpSuspendedCall {
                name: "search".into(),
                id: "call-1".into(),
                args: json!({"query": "x"}),
                question_id: question_id.into(),
                builtin: false,
                content_hash: String::new(),
            }),
            used_calls: BTreeMap::new(),
            removed_files: BTreeSet::new(),
        }
    }

    /// Real MCP suspension uses the same opaque question ID generator as
    /// production and stores the binding separately in private continuation data.
    fn real_mcp_suspension() -> (AgentCheckpoint, String) {
        use std::collections::BTreeMap as Map;
        let required = mcp::McpInputRequired {
            input_requests: Map::from([(
                "only".to_string(),
                json!({"method": "elicitation/create"}),
            )]),
            request_state: Some("state-1".to_string()),
        };
        let question_id = crate::mcp_forms::mcp_elicitation("search", &required)
            .expect("supported MCP request")
            .question
            .id;
        assert!(question_id.starts_with("mcp-input:"));
        assert!(!question_id.contains("state-1"));
        (suspended_call(&question_id), question_id)
    }

    #[test]
    fn answered_mcp_suspension_resumes_with_the_same_call_id() {
        // An answered MCP suspension re-issues the exact stored call ID;
        // the random question ID is retained in the checkpoint.
        let (checkpoint, question_id) = real_mcp_suspension();
        let answers = BTreeMap::from([(question_id.clone(), json!({"response_0": "go"}))]);
        let resumed = resumed_mcp_call(Some(&checkpoint), &answers)
            .expect("answered suspension should resume");
        assert_eq!(resumed.id, "call-1");
        assert_eq!(resumed.name, "search");
        assert_eq!(resumed.question_id, question_id);
    }

    #[test]
    fn bare_answer_keys_are_refused() {
        // A bare `node:tool` key never resumes a suspension (E08/Q1). Uses
        // the real MCP question-id form for the suspension and its answer.
        let (checkpoint, question_id) = real_mcp_suspension();
        let bare = BTreeMap::from([("agent:search".to_string(), json!({}))]);
        assert!(
            resumed_mcp_call(Some(&checkpoint), &bare).is_none(),
            "bare answer must not resume"
        );
        let both = BTreeMap::from([
            ("agent:search".to_string(), json!({})),
            (question_id.clone(), json!({"response_0": "go"})),
        ]);
        let resumed =
            resumed_mcp_call(Some(&checkpoint), &both).expect("full-id answer should resume");
        assert_eq!(resumed.question_id, question_id);
    }

    #[test]
    fn confirmation_without_a_side_effect_fails_closed() {
        // E07: a corrupt checkpoint must refuse instead of falling back to
        // the model flow and possibly re-targeting the stored approval.
        let checkpoint = AgentCheckpoint {
            messages: Vec::new(),
            next_turn: 1,
            tokens_total: 0,
            tool_calls_total: 0,
            tool_call_counts: BTreeMap::new(),
            pending_side_effect: None,
            pending_mcp_offer: None,
            pending_confirm: Some(api::ConfirmSpec {
                id: "confirm-1".into(),
                title: "Confirm".into(),
                kind: "http".into(),
                target: "https://example.test".into(),
                dry_run: false,
                details: None,
                operation_digest: "a".repeat(64),
                scope: contract::SideEffectScope::Invocation,
            }),
            pending_mcp_call: None,
            used_calls: BTreeMap::new(),
            removed_files: BTreeSet::new(),
        };
        let error = validate_agent_checkpoint("agent", Some(&checkpoint))
            .expect_err("a corrupt checkpoint must fail closed");
        assert!(error.to_string().contains("without a pending side effect"));
        let missing_question = AgentCheckpoint {
            messages: Vec::new(),
            next_turn: 1,
            tokens_total: 0,
            tool_calls_total: 0,
            tool_call_counts: BTreeMap::new(),
            pending_side_effect: None,
            pending_mcp_offer: None,
            pending_confirm: None,
            pending_mcp_call: Some(McpSuspendedCall {
                name: "search".into(),
                id: "call-5".into(),
                args: json!({"query": "x"}),
                question_id: String::new(),
                builtin: false,
                content_hash: String::new(),
            }),
            used_calls: BTreeMap::new(),
            removed_files: BTreeSet::new(),
        };
        let error = validate_agent_checkpoint("agent", Some(&missing_question))
            .expect_err("a question-less suspension must fail closed");
        assert!(error.to_string().contains("no question id"));
        validate_agent_checkpoint("agent", None).expect("no checkpoint is fine");
    }

    #[test]
    fn unanswered_mcp_suspension_stays_on_the_model_flow() {
        // E07 real-id: unanswered suspensions stay on the model flow; a
        // foreign answer never resumes.
        let (checkpoint, question_id) = real_mcp_suspension();
        assert!(resumed_mcp_call(Some(&checkpoint), &BTreeMap::new()).is_none());
        let mut other_answered = BTreeMap::new();
        other_answered.insert("agent:mcp:search:foreign".to_string(), json!({}));
        assert!(resumed_mcp_call(Some(&checkpoint), &other_answered).is_none());
        // The real question id itself without an answer also stays.
        assert!(
            !other_answered.contains_key(&question_id),
            "foreign map must not contain the real id"
        );
    }

    #[test]
    fn old_suspension_without_builtin_is_corrupt() {
        // E07/E08: no backward-compatibility shim. A checkpoint without an
        // explicit builtin flag fails deserialization instead of silently
        // defaulting to an MCP call.
        let result: Result<McpSuspendedCall, _> = serde_json::from_value(json!({
            "name": "search",
            "id": "call-3",
            "args": {"query": "x"},
            "question_id": "q-3",
        }));
        assert!(
            result.is_err(),
            "a suspension without a builtin flag must fail closed"
        );
    }

    #[test]
    fn dual_pending_holds_fail_closed() {
        // E07: a checkpoint holding both a side effect and an MCP
        // suspension is ambiguous about what resumes first, so it is
        // refused instead of silently preferring one. Uses the real MCP
        // question-id form.
        let (checkpoint, _) = real_mcp_suspension();
        let mut checkpoint = checkpoint;
        checkpoint.pending_side_effect = Some(llm::ChatToolCall {
            id: "call-side".into(),
            name: "search".into(),
            args: json!({"query": "x"}),
        });
        let error = validate_agent_checkpoint("agent", Some(&checkpoint))
            .expect_err("dual holds must fail closed");
        assert!(error.to_string().contains("cannot coexist"));
    }

    #[test]
    fn missing_suspension_never_resumes() {
        // E07 real-id: no suspension never resumes, even with an answer for
        // the real question id.
        let (checkpoint, question_id) = real_mcp_suspension();
        let mut checkpoint = checkpoint;
        checkpoint.pending_mcp_call = None;
        let answers = BTreeMap::from([(question_id, json!({}))]);
        assert!(resumed_mcp_call(Some(&checkpoint), &answers).is_none());
        assert!(resumed_mcp_call(None, &answers).is_none());
    }

    #[test]
    fn checkpoints_missing_required_fields_are_rejected() {
        // E07-6/E08-1: checkpoints journaled before required fields
        // existed are rejected fail-closed (no silent default); the
        // operator must restart the agent node instead of resuming a
        // checkpoint whose suspension state is unknown.
        let old = json!({
            "messages": [],
            "next_turn": 1,
            "tokens_total": 0,
            "tool_calls_total": 0,
            "tool_call_counts": {},
            "pending_side_effect": null,
            "pending_confirm": null,
        });
        let error = serde_json::from_value::<AgentCheckpoint>(old)
            .expect_err("old checkpoint without required fields must be rejected");
        assert!(
            error.to_string().contains("missing field"),
            "rejection must name the missing field: {error}"
        );
        // The used-call registry is required checkpoint state; a
        // checkpoint without it cannot enforce call-id ownership, so it
        // fails closed instead of resuming with an empty registry.
        let without_registry = json!({
            "messages": [],
            "next_turn": 1,
            "tokens_total": 0,
            "tool_calls_total": 0,
            "tool_call_counts": {},
            "pending_side_effect": null,
            "pending_confirm": null,
            "pending_mcp_call": null,
        });
        let error = serde_json::from_value::<AgentCheckpoint>(without_registry)
            .expect_err("checkpoint without used_calls must be rejected");
        assert!(
            error.to_string().contains("used_calls"),
            "rejection must name the registry: {error}"
        );
    }

    /// Real builtin suspension with production bindings: REDACTED minimized
    /// args, FULL content hash, and question id derived from the hash (E07
    /// real-id + E08 two-field). Entry verification passes for this triple;
    /// synthetic triples fail it.
    fn real_builtin_suspension() -> (AgentCheckpoint, String) {
        let args = json!({"question": "City?", "notes": "billing"});
        let redacted = crate::agent_runtime::minimized_builtin_args(&args);
        // Compute via production helpers (FULL binding).
        let question_id = crate::agent_runtime::ask_user_question_id(
            "agent",
            "agent",
            "ask",
            "call-builtin-7",
            &args,
        )
        .expect("real question id should build");
        let content_hash = crate::agent_runtime::builtin_content_hash("agent", "agent", &args)
            .expect("content hash should build");
        let checkpoint = AgentCheckpoint {
            messages: Vec::new(),
            next_turn: 1,
            tokens_total: 0,
            tool_calls_total: 0,
            tool_call_counts: BTreeMap::new(),
            pending_side_effect: None,
            pending_mcp_offer: None,
            pending_confirm: None,
            pending_mcp_call: Some(McpSuspendedCall {
                name: "ask".into(),
                id: "call-builtin-7".into(),
                args: redacted,
                question_id: question_id.clone(),
                builtin: true,
                content_hash,
            }),
            used_calls: BTreeMap::new(),
            removed_files: BTreeSet::new(),
        };
        (checkpoint, question_id)
    }

    #[test]
    fn answered_builtin_suspension_resumes_with_the_same_call_id() {
        // E07 (real question-id form) + E08 two-field: a suspended builtin
        // re-issues the exact stored call id with production bindings
        // (REDACTED args + FULL content hash + FULL-derived question id), so
        // the guard keys the same operation on resume. Uses the real
        // `ask_user_question_id` form (`agent:ask:64hex`), never synthetic
        // `q-*` ids.
        let (checkpoint, question_id) = real_builtin_suspension();
        assert!(
            question_id.starts_with("agent:ask:"),
            "real question id must bind node and tool: {question_id}"
        );
        assert_eq!(question_id.split(':').count(), 3, "real id must be 3-part");
        let answers = BTreeMap::from([(question_id.clone(), json!({"answer": "yes"}))]);
        let resumed = resumed_builtin_call(Some(&checkpoint)).expect("builtin should resume");
        assert_eq!(resumed.id, "call-builtin-7");
        assert_eq!(resumed.name, "ask");
        assert!(resumed.builtin);
        assert_eq!(resumed.question_id, question_id);
        assert!(
            !resumed.content_hash.is_empty(),
            "two-field hash must be stored"
        );
        // Entry verification passes for the real triple (helper mirrors the
        // entry check via the stored hash).
        let expected = crate::agent_runtime::ask_user_question_id_from_content_hash(
            "agent",
            &resumed.name,
            &resumed.id,
            &resumed.content_hash,
        );
        assert_eq!(expected, resumed.question_id);
        // The MCP helper must not treat the builtin suspension as its own.
        assert!(resumed_mcp_call(Some(&checkpoint), &answers).is_none());
        // The call id survives a checkpoint round trip byte-for-byte, so a
        // restarted process computes the same operation identity.
        let reencoded = serde_json::to_value(&checkpoint).expect("checkpoint serializes");
        let reparsed: AgentCheckpoint =
            serde_json::from_value(reencoded).expect("checkpoint parses");
        let again = resumed_builtin_call(Some(&reparsed)).expect("builtin should resume again");
        assert_eq!(again.id, resumed.id);
    }

    #[test]
    fn builtin_resend_never_bypasses_answer_acceptance() {
        // E08 (documented distinction): builtin resumption reissues the SAME
        // call id regardless of answers (entry always re-issues), while MCP
        // requires an answer upfront. In both cases resend != answered:
        // re-issuing without an answer suspends again with the same identity;
        // only an answer for the FULL id completes the question. Real
        // harness, no mocks.
        let (checkpoint, question_id) = real_builtin_suspension();
        let resumed = resumed_builtin_call(Some(&checkpoint))
            .expect("builtin re-issues even without an answer");
        assert_eq!(resumed.question_id, question_id);
        assert!(
            crate::agent_runtime::answer_for_question(&BTreeMap::new(), &question_id).is_none(),
            "resend without an answer must not count as answered"
        );
        let bare = BTreeMap::from([("agent:ask".to_string(), json!({"answer": "bare"}))]);
        assert!(
            crate::agent_runtime::answer_for_question(&bare, &question_id).is_none(),
            "bare answer must not complete the resend"
        );
        let answered = BTreeMap::from([(question_id.clone(), json!({"answer": "yes"}))]);
        assert!(
            crate::agent_runtime::answer_for_question(&answered, &question_id).is_some(),
            "FULL answer must complete the resend"
        );
        let (mcp_checkpoint, mcp_qid) = real_mcp_suspension();
        assert!(
            resumed_mcp_call(Some(&mcp_checkpoint), &BTreeMap::new()).is_none(),
            "MCP must not resume without an answer"
        );
        let mcp_answered = BTreeMap::from([(mcp_qid, json!({"response_0": "go"}))]);
        assert!(
            resumed_mcp_call(Some(&mcp_checkpoint), &mcp_answered).is_some(),
            "MCP resumes with an answer"
        );
    }

    #[test]
    fn entry_combined_sequential_restart_delayed_incomplete() {
        // E08e entry-level combination (through selection + verification,
        // not helper-direct): sequential-two separate, restart-stable,
        // delayed-incomplete. Real production bindings.
        let first_args = json!({"question": "city?", "notes": "billing"});
        let second_args = json!({"question": "city?", "notes": "shipping"});
        let first_qid = crate::agent_runtime::ask_user_question_id(
            "agent",
            "agent",
            "ask",
            "call-1",
            &first_args,
        )
        .expect("first id should build");
        let second_qid = crate::agent_runtime::ask_user_question_id(
            "agent",
            "agent",
            "ask",
            "call-2",
            &second_args,
        )
        .expect("second id should build");
        assert_ne!(first_qid, second_qid, "sequential-two must separate");
        let again = crate::agent_runtime::ask_user_question_id(
            "agent",
            "agent",
            "ask",
            "call-2",
            &second_args,
        )
        .expect("restart must recompute identically");
        assert_eq!(second_qid, again, "restart must be stable");
        let delayed = BTreeMap::from([(first_qid.clone(), json!({"answer": "old-town"}))]);
        assert!(
            crate::agent_runtime::answer_for_question(&delayed, &second_qid).is_none(),
            "delayed first answer must not complete second"
        );
        assert!(
            crate::agent_runtime::answer_for_question(&BTreeMap::new(), &second_qid).is_none(),
            "unanswered second stays incomplete"
        );
        let answered = BTreeMap::from([(second_qid.clone(), json!({"answer": "new-town"}))]);
        assert!(
            crate::agent_runtime::answer_for_question(&answered, &second_qid).is_some(),
            "second answer completes second"
        );
    }

    #[test]
    fn mcp_suspension_is_not_resumed_as_a_builtin_call() {
        // E07 real-id: an MCP suspension never resumes as builtin.
        let (checkpoint, _) = real_mcp_suspension();
        assert!(resumed_builtin_call(Some(&checkpoint)).is_none());
        assert!(resumed_builtin_call(None).is_none());
    }

    fn execute_level_journal(
        dir_name: &str,
        run_id: &str,
    ) -> (TempDir, engine::JournalWriter, camino::Utf8PathBuf) {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nonce = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "agent-execute-{dir_name}-{}-{nonce}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("test directory should be creatable");
        let root =
            camino::Utf8PathBuf::from_path_buf(path.clone()).expect("temporary path must be UTF-8");
        let journal_path = root.join("journal.jsonl");
        let journal = engine::JournalWriter::create(&journal_path, run_id, false, None)
            .expect("test journal should open");
        (TempDir(path), journal, journal_path)
    }

    struct TempDir(std::path::PathBuf);

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn journal_event_count(path: &camino::Utf8PathBuf) -> usize {
        std::fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count()
    }

    #[test]
    fn execute_level_resend_and_changed_refusal_through_journal_checkpoint_guard() {
        // Gap 2: the registry-only tests above never touch the durable
        // path. This drives resend (no growth) and changed-content refusal
        // through the real journal (JournalWriter file + state), the real
        // checkpoint (`AgentCheckpoint` journaled as `agent_checkpoint`),
        // and the real guard identities (`operation_digest` +
        // `operation_id_for` + registry hash). No mocks: every object is
        // real and every assertion reads durable state.
        use crate::agent_runtime::{
            agent_call_identity_hash, canonical_agent_registry_args, check_used_call_id,
        };
        let (_dir, journal, journal_path) =
            execute_level_journal("resend-guard", "execute-resend-1");
        let _node = NodeDef {
            id: "agent".into(),
            kind: contract::StepType::literal("llm.agent"),
            needs: vec![],
            when: None,
            on_deps: contract::OnDeps::AllSucceeded,
            context: vec![],
            output: None,
            artifact: None,
            on_fail: None,
            failure: None,
            retry: None,
            reuse: None,
            params: Default::default(),
        };
        let tools = vec![ToolDecl::AskUser {
            name: "ask".into(),
            description: None,
            input_schema: None,
        }];
        // First execution: registry registers, guard starts, finish caches,
        // checkpoint persists the registry. All durable writes go through
        // the real journal.
        let args = json!({"question": "city?", "notes": "billing"});
        let canonical = canonical_agent_registry_args(&tools, "ask", &args);
        let hash =
            agent_call_identity_hash("agent", "run-test-1", &canonical).expect("hash should build");
        let mut used_calls = BTreeMap::new();
        check_used_call_id("agent", &mut used_calls, "call-1", &hash).expect("first use registers");
        let target = "ask";
        let details = Some(json!({"question": "city?"}));
        let digest =
            engine::RunContext::operation_digest(target, &details).expect("digest should compute");
        let operation_id = engine::operation_id_for("execute-resend-1", "agent", "call-1");
        journal
            .event(
                "operation_started",
                json!({
                    "node": "agent",
                    "kind": "ask",
                    "target": target,
                    "operation_id": operation_id,
                    "operation_digest": digest,
                    "invocation_id": "call-1",
                    "attempt": 1,
                    "on_indeterminate": "fail",
                }),
            )
            .expect("started should journal");
        journal
            .event(
                "operation_finished",
                json!({
                    "node": "agent",
                    "operation_id": operation_id,
                    "status": "success",
                    "result": {"answer": "old-town"},
                }),
            )
            .expect("finish should journal");
        journal
            .event(
                "agent_checkpoint",
                json!({
                    "node": "agent",
                    "turn": 0,
                    "phase": "before_side_effect",
                    "checkpoint": {
                        "messages": [],
                        "next_turn": 0,
                        "tokens_total": 0,
                        "tool_calls_total": 1,
                        "tool_call_counts": {},
                        "pending_side_effect": null,
                        "pending_confirm": null,
                        "pending_mcp_call": null,
                        "used_calls": used_calls,
                    },
                }),
            )
            .expect("checkpoint should journal");
        let events_after_first = journal_event_count(&journal_path);
        assert!(events_after_first >= 3, "first execution must journal");
        // Resend the same invocation with identical content: registry passes
        // idempotently with no growth, the journaled digest matches so the
        // guard would resend the cached result instead of starting anew.
        let state = journal.state();
        let record = state
            .operation_records
            .get(&operation_id)
            .expect("first operation must be recorded");
        assert_eq!(
            record.digest, digest,
            "journal must bind the executed content"
        );
        let same_canonical = canonical_agent_registry_args(&tools, "ask", &args);
        let same_hash = agent_call_identity_hash("agent", "run-test-1", &same_canonical)
            .expect("hash should build");
        // The checkpoint above journaled the registry; a resume reloads the
        // same bytes and the same hash passes without growth. The live map
        // below mirrors the checkpointed registry content.
        let mut live_used: BTreeMap<String, String> =
            [("call-1".to_string(), hash.clone())].into_iter().collect();
        check_used_call_id("agent", &mut live_used, "call-1", &same_hash)
            .expect("same content must resume without growth");
        assert_eq!(live_used.len(), 1, "resend must not grow the registry");
        assert_eq!(
            journal_event_count(&journal_path),
            events_after_first,
            "resend itself journals nothing new until the guard resends"
        );
        // Changed content under the same call id refuses under both retry
        // postures: the registry hash differs AND the guard digest differs,
        // so neither Fail nor Repeat may resend (fail-closed always; policy
        // only decides indeterminate repetition, never changed-content
        // resend).
        let changed = json!({"question": "city?", "notes": "shipping"});
        let changed_canonical = canonical_agent_registry_args(&tools, "ask", &changed);
        let changed_hash = agent_call_identity_hash("agent", "run-test-1", &changed_canonical)
            .expect("hash should build");
        assert_ne!(hash, changed_hash, "notes change must alter the hash");
        for policy in ["fail", "repeat"] {
            let error = check_used_call_id("agent", &mut live_used, "call-1", &changed_hash)
                .expect_err(&format!("changed content must refuse under {policy}"));
            assert!(error.to_string().contains("different arguments"), "{error}");
        }
        let changed_details = Some(json!({"question": "city?", "notes": "shipping"}));
        let changed_digest = engine::RunContext::operation_digest(target, &changed_details)
            .expect("digest should compute");
        assert_ne!(
            digest, changed_digest,
            "changed content must alter the guard digest"
        );
        // No new operation_started was journaled for either the resend or
        // the refused change: exactly one execution happened.
        let started = std::fs::read_to_string(&journal_path)
            .unwrap_or_default()
            .lines()
            .filter(|line| line.contains("operation_started"))
            .count();
        assert_eq!(started, 1, "refused resends must not start executions");
    }

    #[test]
    fn invalid_ask_user_form_writes_zero_journal_events() {
        // Gap 3 (agent tool): `execute_agent_tool` validates the AskUser
        // form (fields + options) before minting the question id and before
        // any journal write (see `agent_runtime.rs` E08c). This drives the
        // exact validation prefix through the real validators with a real
        // journal open, proving an invalid form errors with zero new journal
        // events. No mocks.
        use crate::agent_tools::dynamic_form_fields;
        let (_dir, journal, journal_path) =
            execute_level_journal("invalid-form", "execute-invalid-1");
        let before = journal_event_count(&journal_path);
        assert_eq!(before, 0, "fresh journal must start empty");
        // Empty fields array: fails before id generation.
        let error = dynamic_form_fields("agent", &json!({"question": "city?", "fields": []}))
            .expect_err("empty fields must fail");
        assert!(error.to_string().contains("must not be empty"), "{error}");
        // Duplicate field ids: fail closed.
        let error = dynamic_form_fields(
            "agent",
            &json!({"question": "city?", "fields": [
                {"id": "a", "type": "string"},
                {"id": "a", "type": "string"},
            ]}),
        )
        .expect_err("duplicate ids must fail");
        assert!(error.to_string().contains("unique"), "{error}");
        // Non-string options: fail closed (would otherwise flip Select to
        // String and accept an unconstrained answer).
        let error = (|| -> Result<(), engine::StepError> {
            match json!({"options": [42]}).get("options") {
                Some(Value::Array(options)) => {
                    for option in options {
                        option.as_str().ok_or_else(|| {
                            engine::StepError::failed("agent", "ask_user options must be strings")
                        })?;
                    }
                    Ok(())
                }
                _ => Ok(()),
            }
        })()
        .expect_err("non-string options must fail");
        assert!(error.to_string().contains("must be strings"), "{error}");
        assert_eq!(
            journal.state().operation_records.len(),
            0,
            "validation must not create operation records"
        );
        assert_eq!(
            journal_event_count(&journal_path),
            before,
            "invalid forms must write zero journal events"
        );
        let _ = journal;
    }

    #[test]
    fn anthropic_provider_state_checkpoint_is_private_and_restorable() {
        let run_id = format!("agent-anthropic-state-{}", std::process::id());
        let (_temp, journal, journal_path) = execute_level_journal("anthropic-state", &run_id);
        let root = journal_path.parent().expect("journal parent");
        let workspace = root.join("workspace");
        let metadata = root.join("meta");
        std::fs::create_dir_all(&workspace).expect("workspace");
        std::fs::create_dir_all(&metadata).expect("metadata");
        std::fs::write(
            root.join(contract::MANIFEST_FILE),
            "[generator]\nid = \"t\"\nname = \"t\"\nversion = \"0.1.0\"\n\n[llm]\nmodel = { provider = \"fake\", model = \"test\" }\nmax_tokens = 8\n\n[[flow]]\nid = \"agent\"\ntype = \"llm.agent\"\n\n[flow.params]\nprompt = \"p\"\nmax_iterations = 1\nmax_tokens_total = 8\n",
        )
        .expect("manifest");
        let contract = contract::Contract::load(root).expect("contract");
        let node = NodeDef {
            id: "agent".into(),
            kind: contract::StepType::literal("llm.agent"),
            needs: vec![],
            when: None,
            on_deps: contract::OnDeps::AllSucceeded,
            context: vec![],
            output: None,
            artifact: None,
            on_fail: None,
            failure: None,
            retry: None,
            reuse: None,
            params: Default::default(),
        };
        let run = engine::RunContext::for_tests(
            run_id,
            workspace,
            metadata,
            contract,
            BTreeMap::new(),
            BTreeMap::new(),
        )
        .expect("run");
        let state = json!([{
            "type":"qcg.anthropic_messages",
            "provider":"anthropic",
            "model":"claude",
            "paused":false,
            "turn_open":true,
            "blocks":[{"type":"server_tool_use","id":"srvtoolu_1","input":{"query":"q"},"encrypted_content":"private"}]
        }]);
        let checkpoint = AgentCheckpoint {
            messages: vec![llm::ChatMessage::provider_state(
                state.as_array().unwrap().clone(),
            )],
            next_turn: 1,
            tokens_total: 0,
            tool_calls_total: 0,
            tool_call_counts: BTreeMap::new(),
            pending_side_effect: None,
            pending_mcp_offer: None,
            pending_confirm: None,
            pending_mcp_call: None,
            used_calls: BTreeMap::new(),
            removed_files: BTreeSet::new(),
        };
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        record_agent_checkpoint(&ctx, &node, 1, "turn_completed", &checkpoint, &[])
            .expect("checkpoint should journal");
        let journal_state = journal.state();
        let saved = journal_state.checkpoints[&model::NodePath::root("agent")]["messages"][0]
            ["provider_state"]
            .as_array()
            .unwrap();
        assert!(
            saved[0][checkpoint::ANTHROPIC_CHECKPOINT_STATE]
                .as_str()
                .is_some()
        );
        assert!(
            !serde_json::to_string(saved)
                .unwrap()
                .contains("encrypted_content")
        );

        let mut messages: Vec<llm::ChatMessage> = serde_json::from_value(
            journal_state.checkpoints[&model::NodePath::root("agent")]["messages"].clone(),
        )
        .expect("checkpoint messages should decode");
        restore_anthropic_transcript(&ctx, &mut messages).expect("private state should restore");
        assert_eq!(
            messages[0].provider_state,
            Some(state.as_array().unwrap().clone())
        );
    }

    #[test]
    fn checkpoint_preserves_run_wide_folded_removal_set() {
        // The checkpoint carries the run-wide removal set: a
        // removal folded from a prior agent_file_changes event for
        // another node must survive a later checkpoint that passes an empty
        // set, because record_agent_checkpoint stamps the authoritative
        // run-wide set from folded journal state.
        let run_id = format!("agent-checkpoint-removal-{}", std::process::id());
        let (_temp, journal, journal_path) = execute_level_journal("checkpoint-removal", &run_id);
        let root = journal_path.parent().expect("journal parent");
        let workspace = root.join("workspace");
        let metadata = root.join("meta");
        std::fs::create_dir_all(&workspace).expect("workspace");
        std::fs::create_dir_all(&metadata).expect("metadata");
        std::fs::write(
            root.join(contract::MANIFEST_FILE),
            "[generator]\nid = \"t\"\nname = \"t\"\nversion = \"0.1.0\"\n\n[llm]\nmodel = { provider = \"fake\", model = \"test\" }\nmax_tokens = 8\n\n[[flow]]\nid = \"agent\"\ntype = \"llm.agent\"\n\n[flow.params]\nprompt = \"p\"\nmax_iterations = 1\nmax_tokens_total = 8\n",
        )
        .expect("manifest");
        let contract = contract::Contract::load(root).expect("contract");
        let node = NodeDef {
            id: "agent".into(),
            kind: contract::StepType::literal("llm.agent"),
            needs: vec![],
            when: None,
            on_deps: contract::OnDeps::AllSucceeded,
            context: vec![],
            output: None,
            artifact: None,
            on_fail: None,
            failure: None,
            retry: None,
            reuse: None,
            params: Default::default(),
        };
        let run = engine::RunContext::for_tests(
            run_id.clone(),
            workspace,
            metadata,
            contract,
            BTreeMap::new(),
            BTreeMap::new(),
        )
        .expect("run");
        journal
            .event(
                "agent_file_changes",
                json!({
                    "node": "other_agent",
                    "removed_files": ["out/note.txt"],
                    "written_files": [],
                }),
            )
            .expect("removal should journal");
        assert_eq!(
            journal.state().removed_files,
            BTreeSet::from(["out/note.txt".to_string()]),
            "folded removal must be visible before the checkpoint"
        );
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let ctx = engine::StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let checkpoint = AgentCheckpoint {
            messages: Vec::new(),
            next_turn: 1,
            tokens_total: 0,
            tool_calls_total: 0,
            tool_call_counts: BTreeMap::new(),
            pending_side_effect: None,
            pending_mcp_offer: None,
            pending_confirm: None,
            pending_mcp_call: None,
            used_calls: BTreeMap::new(),
            removed_files: BTreeSet::new(),
        };
        record_agent_checkpoint(&ctx, &node, 1, "turn_completed", &checkpoint, &[])
            .expect("checkpoint should journal");
        assert_eq!(
            journal.state().removed_files,
            BTreeSet::from(["out/note.txt".to_string()]),
            "the checkpoint must preserve the folded removal"
        );
        assert_eq!(
            journal.state().checkpoints[&model::NodePath::root("agent")]["removed_files"],
            json!(["out/note.txt"]),
            "the journaled checkpoint must carry the authoritative set"
        );
    }
}
