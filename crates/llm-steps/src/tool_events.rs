use api::{ToolCallError, ToolCallErrorCode, ToolCallEventData, ToolCallPhase, ToolCallStatus};
use contract::NodeDef;
use engine::{ResultExt, StepContext, StepError, tool_call_sources};
use llm::{ChatMessage, ChatToolCall};
use mcp::McpCallOutcome;
use serde_json::{Value, json};
use sha2::Digest;
use std::collections::BTreeMap;
use std::time::Instant;

use crate::mcp_forms::mcp_elicitation;
use crate::mcp_tools::{AgentToolOutcome, McpAgentTools, McpDispatch, McpToolOffer};
use crate::prompting::utf8_head;
use engine::{McpElicitation, McpResumeInput, McpTaskBinding, PendingMcpTask};

pub(crate) struct ToolCallEventOutcome {
    pub(crate) status: ToolCallStatus,
    pub(crate) phase: ToolCallPhase,
    pub(crate) error: Option<ToolCallError>,
    pub(crate) duration: std::time::Duration,
}

pub(crate) fn tool_call_outcome(
    status: ToolCallStatus,
    phase: ToolCallPhase,
    error: Option<ToolCallError>,
    started: Instant,
) -> ToolCallEventOutcome {
    ToolCallEventOutcome {
        status,
        phase,
        error,
        duration: started.elapsed(),
    }
}

pub(crate) fn question_event_result(question: &api::FormSpec) -> Result<Value, serde_json::Error> {
    if question.mcp_urls.is_some() {
        // The durable question is the only user-facing copy of the URL.
        return Ok(json!({"question_id": question.id}));
    }
    serde_json::to_value(question)
}

pub(crate) fn tool_call_event(
    node: &str,
    agent: Option<&str>,
    server: Option<&str>,
    call: &ChatToolCall,
    result: &Value,
    outcome: ToolCallEventOutcome,
    value_limit_bytes: usize,
) -> Result<Value, serde_json::Error> {
    let sources = tool_call_sources(result);
    // Journaled arguments never carry plaintext secrets: HTTP query,
    // credential headers, and bodies plus `fs.write` contents and
    // `fs.patch` replacement lines are redacted via the shared gateway
    // helpers, and any other credential-like keys are redacted generically
    // (E09). Every remaining URL query VALUE is
    // additionally redacted by default (keys stay visible) so an
    // undeclared secret never reaches the journal (E09-1). Execution
    // always uses the raw call; only this journaled copy is redacted.
    let (arguments, arguments_truncated) =
        bounded_event_value(&redacted_tool_call_args(&call.args), value_limit_bytes)?;
    // E09-3: journaled results never carry plaintext credential headers or
    // query values. Authorization-like response headers are redacted and
    // result URLs are query-redacted before the configured truncation below;
    // that per-value limit defaults to 32 KiB and may be raised to the
    // deployment ceiling. Truncation bounds size, redaction removes secrets.
    // The live tool result keeps full headers for execution.
    let mut redacted_result = result.clone();
    if let Some(url) = redacted_result
        .get("url")
        .and_then(Value::as_str)
        .map(str::to_owned)
        && let Some(object) = redacted_result.as_object_mut()
    {
        object.insert(
            "url".into(),
            Value::String(policy::redact_all_query_values(&url)),
        );
    }
    if let Some(headers) = redacted_result
        .get("headers")
        .and_then(Value::as_object)
        .map(|headers| {
            headers
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<std::collections::BTreeMap<String, Value>>()
        })
    {
        let string_headers = headers
            .iter()
            .filter_map(|(key, value)| value.as_str().map(|value| (key.clone(), value.to_owned())))
            .collect::<std::collections::BTreeMap<String, String>>();
        let redacted_headers = policy::redact_header_values(&string_headers);
        if let Some(object) = redacted_result.as_object_mut()
            && let Some(headers_value) = object.get_mut("headers").and_then(Value::as_object_mut)
        {
            for (key, value) in redacted_headers {
                headers_value.insert(key, Value::String(value));
            }
        }
    }
    let (result, result_truncated) = bounded_event_value(&redacted_result, value_limit_bytes)?;
    let data = ToolCallEventData {
        server: server.map(str::to_owned),
        tool: call.name.clone(),
        id: call.id.clone(),
        status: outcome.status,
        phase: outcome.phase,
        agent: agent.map(str::to_owned),
        error: outcome.error,
        // An agent tool call has no session to clean up.
        cleanup_error: None,
        cleanup_settlement: None,
        duration_ms: outcome.duration.as_millis().min(u128::from(u64::MAX)) as u64,
        arguments,
        result,
        sources: serde_json::from_value(Value::Array(sources))?,
        truncated: arguments_truncated || result_truncated,
    };
    let mut event = serde_json::to_value(data)?;
    event["node"] = Value::String(node.to_owned());
    Ok(event)
}

pub(crate) fn tool_call_error(code: ToolCallErrorCode, error: &StepError) -> ToolCallError {
    let code = match error {
        StepError::Cancelled => ToolCallErrorCode::Cancelled,
        StepError::BudgetExceeded { .. } => ToolCallErrorCode::BudgetExceeded,
        StepError::TimedOut { .. } => ToolCallErrorCode::TimedOut,
        StepError::ElapsedExceeded { .. } | StepError::ElapsedExpiredBeforeStart { .. } => {
            ToolCallErrorCode::ElapsedExceeded
        }
        _ => code,
    };
    // E09-2: truncation is not redaction. URL secrets and credential
    // assignments are stripped from the message first; only then is the
    // length bounded.
    let message = policy::redact_credential_assignments_in_text(&policy::redact_urls_in_text(
        &error.to_string(),
    ));
    ToolCallError {
        code,
        message: utf8_head(&message, 2_048).to_string(),
    }
}

pub(crate) fn record_tool_call_failure(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    call: &ChatToolCall,
    agent: Option<&str>,
    phase: ToolCallPhase,
    started: Instant,
    error: ToolCallError,
) -> Result<(), StepError> {
    let event = tool_call_event(
        &node.id,
        agent,
        None,
        call,
        &Value::Null,
        ToolCallEventOutcome {
            status: ToolCallStatus::Failed,
            phase,
            error: Some(error),
            duration: started.elapsed(),
        },
        ctx.run
            .contract
            .manifest
            .audit
            .tool_event_value_limit_bytes_with(&ctx.run.contract.operational_limits),
    )?;
    ctx.journal.event("tool_call", event).step_err(&node.id)
}

pub(crate) fn record_tool_call_failures(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    calls: &[ChatToolCall],
    error: &StepError,
    agent: Option<&str>,
    phase: ToolCallPhase,
    code: ToolCallErrorCode,
) -> Result<(), StepError> {
    for call in calls {
        record_tool_call_failure(
            ctx,
            node,
            call,
            agent,
            phase,
            Instant::now(),
            tool_call_error(code, error),
        )?;
    }
    Ok(())
}

pub(crate) fn tool_reported_error(result: &Value) -> ToolCallError {
    let message = result
        .pointer("/error/message")
        .and_then(Value::as_str)
        .or_else(|| result.pointer("/content/0/text").and_then(Value::as_str))
        .unwrap_or("tool returned an error result");
    // Tool-reported text is untrusted and may echo URLs with secrets or
    // credential assignments; redact both shapes before journaling,
    // matching the gateway redaction (E09).
    let message =
        policy::redact_credential_assignments_in_text(&policy::redact_urls_in_text(message));
    ToolCallError {
        code: ToolCallErrorCode::ToolReportedError,
        message: utf8_head(&message, 2_048).to_string(),
    }
}

pub(crate) fn bounded_event_value(
    value: &Value,
    value_limit_bytes: usize,
) -> Result<(Value, bool), serde_json::Error> {
    let bytes = serde_json::to_vec(value)?;
    // The limit is the resolved configured value: contract validation refuses
    // values above the deployment ceiling, so a valid configured value is
    // honored here even above the shipped default, never clamped silently.
    // Credential redaction and the fail-closed `{type, bytes, truncated}`
    // marker below are unchanged.
    if bytes.len() <= value_limit_bytes {
        Ok((value.clone(), false))
    } else {
        Ok((
            json!({
                "type": match value {
                    Value::Array(_) => "array",
                    Value::Object(_) => "object",
                    Value::String(_) => "string",
                    Value::Bool(_) => "boolean",
                    Value::Number(_) => "number",
                    Value::Null => "null",
                },
                "bytes": bytes.len(),
                "truncated": true,
            }),
            true,
        ))
    }
}

/// Redacts one tool call's arguments for every out-of-band surface: HTTP query
/// values, credential headers, bodies, `fs.write` contents, `fs.patch`
/// replacement lines, and any remaining credential-like key. Keys stay
/// visible. Execution always uses the raw arguments; this is the only copy
/// that may be journaled, emitted, or logged.
pub(crate) fn redacted_tool_call_args(args: &Value) -> Value {
    let mut redacted = engine::redact_credential_values(&engine::redact_fs_patch_args_for_journal(
        &engine::redact_fs_write_args_for_journal(&engine::redact_http_args_for_journal(args)),
    ));
    if let Some(url) = redacted
        .get("url")
        .and_then(Value::as_str)
        .map(str::to_owned)
        && let Some(object) = redacted.as_object_mut()
    {
        object.insert(
            "url".into(),
            Value::String(policy::redact_all_query_values(&url)),
        );
    }
    redacted
}

pub(crate) const MCP_TOOL_UNAVAILABLE: &str =
    "MCP tool is no longer available with the offered schema";

pub(crate) fn record_mcp_tool_unavailable(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    call: &ChatToolCall,
    agent: Option<&str>,
    started: Instant,
) -> Result<ChatMessage, StepError> {
    record_tool_call_failure(
        ctx,
        node,
        call,
        agent,
        ToolCallPhase::InputValidation,
        started,
        ToolCallError {
            code: ToolCallErrorCode::ExecutionFailed,
            message: MCP_TOOL_UNAVAILABLE.into(),
        },
    )?;
    let result = json!({"isError": true, "error": {"code": "tool_unavailable", "message": MCP_TOOL_UNAVAILABLE}}).to_string();
    crate::request::scan_llm_text(ctx, node, &result)?;
    Ok(ChatMessage::tool_result(call.id.clone(), result))
}

// This only exempts the early offer and schema checks. Execution still
// verifies the task/elicitation binding or settles the durable operation.
pub(crate) fn mcp_call_has_dispatch_state(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    call_id: &str,
) -> bool {
    let id = engine::operation_id_for(&ctx.run.run_id, &node.id, call_id);
    matches!(
        ctx.journal.operation_status(&id),
        Some(
            engine::OperationStatus::Started
                | engine::OperationStatus::Succeeded
                | engine::OperationStatus::FailedNoReplay
        )
    )
}

pub(crate) async fn execute_mcp_tool(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    mcp: &McpAgentTools,
    alias: &str,
    args: Value,
    call_id: &str,
    offered_mcp: Option<&McpToolOffer>,
) -> Result<AgentToolOutcome, StepError> {
    let server = mcp
        .server_for(alias)
        .ok_or_else(|| StepError::failed(&node.id, format!("unknown MCP tool alias `{alias}`")))?;
    let remote_name = mcp.remote_name_for(alias).unwrap_or(alias);
    let task_capable = mcp.supports_tasks_for(alias).unwrap_or(true);
    let operation_kind = if task_capable {
        format!("mcp-task:{alias}")
    } else {
        format!("mcp:{alias}")
    };
    let binding = McpTaskBinding {
        node: &node.id,
        server,
        tool: remote_name,
        alias: Some(alias),
        invocation: call_id,
    };
    let operation_id = engine::operation_id_for(&ctx.run.run_id, &node.id, call_id);
    let state = ctx.journal.state();
    let status = state
        .operation_records
        .get(&operation_id)
        .map(|record| record.status);
    let placeholders = || StepError::Refused {
        node: node.id.clone(),
        message: format!(
            "MCP call `{alias}` holds redacted arguments after a restart; refusing to execute placeholders remotely"
        ),
    };
    let (task, task_input_requests, preserved_output_schema, args) = match ctx
        .run
        .load_pending_mcp_task(ctx.journal, node, &binding, &args)
    {
        Ok(Some(task)) => (
            Some(task.handle),
            task.input_requests,
            task.output_schema,
            task.arguments,
        ),
        Ok(None) => (None, None, None, args),
        Err(_) if status.is_none() && engine::contains_redaction_marker(&args.to_string()) => {
            return Err(placeholders());
        }
        Err(error) => return Err(error),
    };
    let pending_key = pending_key_for_agent_mcp(&node.id, server, alias, call_id, &args)?;
    let pending = state.mcp_pending.get(&pending_key);
    engine::check_mcp_task_pending(&node.id, pending, task.is_some())?;
    if pending.is_some() && status != Some(engine::OperationStatus::Started) {
        return Err(StepError::failed(
            &node.id,
            "MCP continuation has no in-flight operation",
        ));
    }
    if pending
        .and_then(|entry| entry.get("tool"))
        .is_some_and(|tool| tool.as_str() != Some(remote_name))
    {
        return Err(StepError::failed(
            &node.id,
            "MCP continuation no longer matches its remote tool",
        ));
    }
    if task.is_none() && pending.is_none() {
        // An in-flight call without a receiver-issued continuation cannot
        // be repeated, including when the server does not advertise Tasks.
        engine::refuse_mcp_without_continuation(&node.id, status, true)?;
    }
    let is_continuation = task.is_some();
    let settled = matches!(
        status,
        Some(engine::OperationStatus::Succeeded | engine::OperationStatus::FailedNoReplay)
    );
    if !is_continuation && pending.is_none() && !settled && !mcp.matches_offer(alias, offered_mcp) {
        return Ok(AgentToolOutcome::McpToolUnavailable);
    }
    // Reapply the current destination policy even for continuations.
    mcp.authorize_destinations(ctx, node, alias, &args).await?;
    let (mut resume, fresh) =
        match resume_agent_mcp_continuation(ctx, node, server, alias, &args, call_id)? {
            ContinuationDecision::Fresh if pending.is_some() => {
                return Err(StepError::failed(
                    &node.id,
                    "MCP call still requires an answer to its pending question",
                ));
            }
            ContinuationDecision::Fresh => (McpResumeInput::default(), task.is_none()),
            ContinuationDecision::Resume(input) => (input, false),
        };
    resume.task = task;
    resume.task_input_requests = task_input_requests;
    if engine::contains_redaction_marker(&args.to_string())
        && !(fresh && status == Some(engine::OperationStatus::Succeeded))
    {
        return Err(placeholders());
    }
    if fresh {
        supersede_agent_mcp_continuations(ctx, node, server, alias, call_id, &args)?;
        let details = Some(canonical_mcp_key_args(&args));
        if let engine::GuardDecision::Resend { result, .. } = ctx.run.guard_external_operation(
            ctx.journal,
            node,
            &operation_kind,
            alias,
            &details,
            call_id,
        )? {
            return Ok(AgentToolOutcome::Result(result));
        }
    }
    let consume = || consume_agent_mcp_continuation(ctx, node, server, alias, call_id, &args);
    let fail_task_with_reason = |reason: &str| -> StepError {
        let settled = ctx
            .run
            .settle_failed_mcp_task(ctx.journal, node, &operation_id)
            .and_then(|()| consume())
            .is_ok();
        StepError::Refused {
            node: node.id.clone(),
            message: if settled {
                reason.into()
            } else {
                format!("{reason}; durable task state needs manual recovery")
            },
        }
    };
    let fail_task = || fail_task_with_reason(engine::MCP_TASK_CONTINUATION_FAILED);
    let mut dispatch = if fresh {
        // The early check proved a fresh offer was present. A settled call
        // must have returned from the guard without a dispatch permit.
        let offer = offered_mcp
            .filter(|_| !settled)
            .ok_or_else(|| StepError::failed(&node.id, MCP_TOOL_UNAVAILABLE))?;
        McpDispatch::Offered(offer)
    } else {
        McpDispatch::Continuation
    };
    let mut rounds = 0;
    while rounds < 10 {
        let call_result = mcp
            .call(
                node,
                alias,
                args.clone(),
                &mut resume,
                api::traceparent_for_scope(&ctx.run.run_id, &format!("step:{}", node.id)),
                ctx.run,
                preserved_output_schema.as_ref(),
                dispatch,
            )
            .await;
        let outcome = match call_result {
            Ok(Some(outcome)) => outcome,
            Ok(None) if fresh && rounds == 0 => {
                // This invocation obtained a guard, but the stale list was
                // detected before a tools/call could be sent.
                ctx.run.finish_external_operation_with(
                    ctx.journal,
                    node,
                    &operation_id,
                    engine::OperationOutcome::CleanError,
                )?;
                return Ok(AgentToolOutcome::McpToolUnavailable);
            }
            // An already suspended invocation remains pending; do not turn
            // a refused continuation into a new model-generated operation.
            Ok(None) => return Err(StepError::failed(&node.id, MCP_TOOL_UNAVAILABLE)),
            Err(error) => {
                if matches!(error, StepError::Cancelled) {
                    return Err(error);
                }
                if matches!(
                    &error,
                    StepError::Refused { message, .. }
                        if message == engine::MCP_TASK_CONTINUATION_FAILED
                ) {
                    return Err(fail_task());
                }
                if resume.task.is_some() {
                    return Err(fail_task());
                }
                let error = if resume.private_urls.is_empty() {
                    error
                } else {
                    StepError::failed(&node.id, engine::MCP_URL_CONTINUATION_FAILED)
                };
                ctx.run.finish_external_operation_with_warn(
                    ctx.journal,
                    node,
                    &operation_id,
                    engine::OperationOutcome::Indeterminate {
                        reason: format!("MCP call failed: {error}"),
                    },
                );
                return Err(error);
            }
        };
        dispatch = McpDispatch::Continuation;
        match outcome {
            McpCallOutcome::Complete(value) => {
                consume()?;
                return Ok(AgentToolOutcome::OperationResult {
                    value,
                    operation_id,
                });
            }
            McpCallOutcome::TaskStarted(handle) => {
                // For a durable task the sidecar schema (including explicit
                // `None`) is authoritative: a fresh task stores the active
                // catalog schema, while a continuation preserves the loaded
                // value so a newer catalog schema never applies to a task
                // that started without one.
                let output_schema = if is_continuation {
                    preserved_output_schema.clone()
                } else {
                    mcp.output_schema_for(alias)
                };
                match ctx.run.store_pending_mcp_task(
                    ctx.journal,
                    node,
                    &binding,
                    PendingMcpTask {
                        handle: handle.clone(),
                        arguments: args.clone(),
                        output_schema,
                        input_requests: None,
                    },
                ) {
                    Ok(handle) => resume.task = Some(handle),
                    Err(error) => {
                        mcp.cancel_task(alias, &handle);
                        return Err(error);
                    }
                }
            }
            McpCallOutcome::InputRequired(required) => {
                rounds += 1;
                if resume.task.is_none()
                    && required.input_requests.is_empty()
                    && !resume.url_consent
                {
                    resume.request_state = required.request_state;
                    tokio::task::yield_now().await;
                    continue;
                }
                if let Some(handle) = resume.task.as_ref()
                    && !mcp.supports_task_resume_after_session_close(alias)
                {
                    mcp.cancel_task(alias, handle);
                    return Err(fail_task_with_reason(
                        "MCP task requires input but its receiver cannot resume it after the session closes",
                    ));
                }
                let requester = format!("{server}/{remote_name}");
                let elicitation = if required.input_requests.is_empty() {
                    // Consent is per question; the URL set is invocation-wide for result scrubbing.
                    McpElicitation::retry(&requester, &resume.private_urls)
                } else {
                    match mcp_elicitation(&requester, &required)
                        .and_then(|elicitation| elicitation.with_private_urls(&resume.private_urls))
                    {
                        Ok(elicitation) => elicitation,
                        Err(_) => {
                            if resume.task.is_some() {
                                return Err(fail_task());
                            }
                            ctx.run.finish_external_operation_with_warn(
                                ctx.journal,
                                node,
                                &operation_id,
                                engine::OperationOutcome::Indeterminate {
                                    reason: "MCP elicitation could not be safely presented".into(),
                                },
                            );
                            return Err(StepError::failed(
                                &node.id,
                                "MCP elicitation could not be safely presented",
                            ));
                        }
                    }
                };
                if resume.task.is_some() {
                    let input_requests = required.input_requests.clone();
                    if ctx
                        .run
                        .store_pending_mcp_task_input(
                            ctx.journal,
                            node,
                            &binding,
                            &args,
                            input_requests.clone(),
                            Some(&elicitation.question.id),
                        )
                        .is_err()
                    {
                        return Err(fail_task());
                    }
                    resume.task_input_requests = Some(input_requests);
                }
                // Task updates require a durable question and a resume marker,
                // even when an answer with the same deterministic ID exists.
                let answer = if resume.task.is_none() {
                    elicitation.supplied_answer(&ctx.run.answers)
                } else {
                    None
                };
                let Some(answer) = answer else {
                    // Journaled MCP arguments never carry plaintext
                    // secrets (E09): the stored descriptor keeps the
                    // canonical (redacted) form only, and the pending key
                    // hashes that same form, so the resume-time
                    // recomputation from the checkpointed copy agrees
                    // (E07-5/E08-3). The live `args` keeps raw values for
                    // execution.
                    let journal_args = canonical_mcp_key_args(&args);
                    // Journaled destinations bind this suspension for
                    // replay: resume recomputes the extraction from live
                    // args and refuses on mismatch. Hosts are not secrets,
                    // mirroring HTTP targets journaled in plaintext.
                    // Classification failure aborts suspension recording;
                    // it is not an empty destination set. Reusing the same
                    // classifier on resume keeps these bindings comparable.
                    let journal_destinations = Value::Array(
                        policy::extract_mcp_destinations(&journal_args)
                            .map_err(|message| StepError::Refused {
                                node: node.id.clone(),
                                message: message.into(),
                            })?
                            .into_iter()
                            .map(Value::String)
                            .collect(),
                    );
                    ctx.journal
                        .mcp_input_pending(
                            json!({
                                "node": node.id,
                                "operation_id": operation_id,
                                "task": resume.task.is_some(),
                                "pending_key": pending_key,
                                "server": server,
                                "alias": alias,
                                "tool": remote_name,
                                "call_id": call_id,
                                "arguments": journal_args,
                                "destinations": journal_destinations,
                            }),
                            &elicitation,
                            required.request_state,
                        )
                        .step_err(&node.id)?;
                    return Ok(AgentToolOutcome::NeedsUser(elicitation.question));
                };
                // A form continuation may follow URL consent without becoming a URL-consent prompt.
                resume.url_consent = elicitation.question.mcp_urls.is_some();
                resume.request_state = required.request_state;
                resume.input_responses = Some(elicitation.responses(answer, &node.id)?);
            }
        }
    }
    if resume.task.is_some() {
        return Err(fail_task());
    }
    Err(StepError::failed(
        &node.id,
        format!("MCP tool `{alias}` exceeded 10 input-required rounds"),
    ))
}

/// Canonical args for MCP continuation identity (E07-5/E08-3). The
/// pending key and the stored descriptor arguments both derive from this
/// form — never from raw secrets — so a resume re-issuing the checkpointed
/// (redacted) copy recomputes the identical key. Redaction is idempotent,
/// therefore canonicalizing the already-redacted resume args yields the
/// same bytes as canonicalizing the original suspension args. The live
/// remote call always uses the raw args; only identity and journal copies
/// use this form. This mirrors the checkpoint redaction in
/// `record_agent_checkpoint`, which must stay byte-identical.
pub(crate) fn canonical_mcp_key_args(args: &Value) -> Value {
    engine::redact_mcp_args_for_journal(args)
}

/// Recomputes the journaled destination list from live args and refuses
/// on mismatch (replay binding for the destination policy). The comparison
/// runs over the canonical (redacted) form, matching what the suspend site
/// journals, so a checkpointed copy recomputes identically. Descriptors
/// written before this policy carry no `destinations` field and skip the
/// comparison; the execution-time gate still applies the current
/// `allowed_destinations` to those resumes.
/// Validate the live shape before redaction, too: credential-name redaction
/// may replace a value, but must never hide a malformed live reference.
/// The canonical extraction then preserves existing checkpoint identity;
/// neither extraction can replace an error with a query-only empty list.
/// Old descriptors skip only comparison, not destination classification.
pub(crate) fn check_resumed_mcp_destinations(
    pending_key: &str,
    pending: &Value,
    args: &Value,
) -> Result<(), String> {
    policy::extract_mcp_destinations(args)?;
    let live = Value::Array(
        policy::extract_mcp_destinations(&canonical_mcp_key_args(args))?
            .into_iter()
            .map(Value::String)
            .collect(),
    );
    let Some(journaled) = pending.get("destinations") else {
        return Ok(());
    };
    if journaled != &live {
        return Err(format!(
            "MCP continuation `{pending_key}` holds different destinations; refusing resume"
        ));
    }
    Ok(())
}

/// Invocation-scoped continuation key binding run node, resolved server,
/// tool alias, model call id, and arguments. Repeated calls with identical
/// arguments get distinct continuations, and a re-resolved alias never
/// resumes a foreign server's continuation.
pub(crate) fn pending_key_for_agent_mcp(
    node_id: &str,
    server: &str,
    alias: &str,
    call_id: &str,
    args: &Value,
) -> Result<String, StepError> {
    // E07-5/E08-3: the key hashes the canonical (redacted) args, so the
    // suspension-time key and the resume-time recomputation agree even
    // though the journal never holds the original secrets.
    // Serialization of `Value` is infallible in practice; on theoretical
    // failure fail closed instead of hashing a shared marker that would
    // alias distinct failures onto one pending key (E07).
    let canonical = canonical_mcp_key_args(args);
    let bytes =
        serde_json::to_vec(&json!({"server": server, "call_id": call_id, "args": canonical}))
            .map_err(|error| {
                StepError::failed(
                    node_id,
                    format!("failed to serialize MCP pending key: {error}"),
                )
            })?;
    let invocation_hash = hex::encode(sha2::Sha256::digest(bytes));
    Ok(format!(
        "{node_id}:agentmcp:{alias}:{invocation_hash}#__mcp_pending"
    ))
}

/// Retires abandoned pendings for the same node and alias under a different
/// key. Only the current invocation key survives; each retired key journals
/// a consumed marker so a later restart never resumes it.
fn supersede_agent_mcp_continuations(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    server: &str,
    alias: &str,
    call_id: &str,
    args: &Value,
) -> Result<(), StepError> {
    let current = pending_key_for_agent_mcp(&node.id, server, alias, call_id, args)?;
    let state = ctx.journal.state();
    let stale: Vec<_> = state
        .mcp_pending
        .iter()
        .filter(|(key, pending)| {
            key.as_str() != current
                && pending.get("node").and_then(Value::as_str) == Some(node.id.as_str())
                && pending.get("server").and_then(Value::as_str) == Some(server)
                && pending.get("alias").and_then(Value::as_str) == Some(alias)
        })
        .collect();
    if stale
        .iter()
        .any(|(_, pending)| pending.get("task").and_then(Value::as_bool) == Some(true))
    {
        return Err(StepError::Refused {
            node: node.id.clone(),
            message: "MCP tool has an unsettled task; refusing to replace it with a new call"
                .into(),
        });
    }
    for (key, _) in stale {
        ctx.journal
            .event(
                "mcp_continuation_consumed",
                json!({ "node": node.id, "pending_key": key }),
            )
            .step_err(&node.id)?;
    }
    Ok(())
}

/// Marks the invocation continuation consumed so later calls never resume
/// a completed remote request.
fn consume_agent_mcp_continuation(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    server: &str,
    alias: &str,
    call_id: &str,
    args: &Value,
) -> Result<(), StepError> {
    ctx.journal
        .event(
            "mcp_continuation_consumed",
            json!({
                "node": node.id,
                "pending_key": pending_key_for_agent_mcp(&node.id, server, alias, call_id, args)?,
            }),
        )
        .step_err(&node.id)
}

/// Resume decision for one MCP invocation: start fresh, continue a
/// suspended remote request, or refuse when a previous resume proves a
/// crash mid-remote-call with an indeterminate remote outcome.
enum ContinuationDecision {
    Fresh,
    Resume(McpResumeInput),
}

/// Pure lookup half of [`resume_agent_mcp_continuation`]: decides from
/// folded state alone, without touching the journal, so the full decision
/// matrix is unit-testable without a step harness.
/// Debug is redacting (E09h): input responses may carry user answers.
#[derive(Debug, PartialEq)]
enum AgentResumeLookup {
    Absent,
    Resume {
        pending_key: String,
        question_id: String,
        input: McpResumeInput,
    },
}

fn decide_agent_mcp_continuation(
    (state, metadata): (&engine::RunState, &camino::Utf8Path),
    answers: &BTreeMap<String, Value>,
    node_id: &str,
    server: &str,
    alias: &str,
    args: &Value,
    call_id: &str,
) -> Result<AgentResumeLookup, String> {
    // Exact-key lookup in the typed journal continuation store. The key
    // embeds node, server, alias, call id, and the canonical (redacted)
    // arguments; consumed continuations are removed from the store on
    // completion, so cross-node reuse, repeated-call reuse, and
    // completed-request reuse are all impossible.
    let pending_key = pending_key_for_agent_mcp(node_id, server, alias, call_id, args)
        .map_err(|error| error.to_string())?;
    let Some(pending) = state.mcp_pending.get(&pending_key) else {
        return Ok(AgentResumeLookup::Absent);
    };
    for (field, expected) in [
        ("node", node_id),
        ("server", server),
        ("alias", alias),
        ("call_id", call_id),
    ] {
        if pending.get(field).and_then(Value::as_str) != Some(expected) {
            return Err(format!(
                "MCP continuation `{pending_key}` does not match this invocation; refusing resume"
            ));
        }
    }
    // E07-5/E08-3: the descriptor holds the canonical (redacted) args, so
    // the live args are canonicalized before comparison. A resume
    // re-issuing the checkpointed copy compares equal; genuinely different
    // args still refuse.
    if pending.get("arguments") != Some(&canonical_mcp_key_args(args)) {
        return Err(format!(
            "MCP continuation `{pending_key}` holds different arguments; refusing resume"
        ));
    }
    check_resumed_mcp_destinations(&pending_key, pending, args)?;
    // Every writer records the suspending question: a pending continuation
    // without one is corrupt, and starting fresh would duplicate the remote
    // call while orphaning this state. (An unanswered question below is the
    // legitimate waiting path, not corruption.)
    let Some(question_id) = pending.get("question_id").and_then(Value::as_str) else {
        return Err(format!(
            "MCP continuation `{pending_key}` has no question; refusing resume"
        ));
    };
    // The pending continuation is bound to its question: an answer for
    // a different question never resumes this request. Legacy bare keys
    // never resume (E08/Q1).
    let Some(input) =
        engine::mcp_resume_input(state, &pending_key, pending, question_id, answers, metadata)?
    else {
        return Ok(AgentResumeLookup::Absent);
    };
    Ok(AgentResumeLookup::Resume {
        pending_key,
        question_id: question_id.to_string(),
        input,
    })
}

fn resume_agent_mcp_continuation(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    server: &str,
    alias: &str,
    args: &Value,
    call_id: &str,
) -> Result<ContinuationDecision, StepError> {
    let state = ctx.journal.state();
    let lookup = decide_agent_mcp_continuation(
        (&state, &ctx.run.metadata),
        &ctx.run.answers,
        &node.id,
        server,
        alias,
        args,
        call_id,
    )
    .map_err(|message| StepError::failed(&node.id, message))?;
    let AgentResumeLookup::Resume {
        pending_key,
        question_id,
        input,
    } = lookup
    else {
        return Ok(ContinuationDecision::Fresh);
    };
    // Record the resume before touching the remote so a crash from here on
    // is distinguishable from a clean suspension.
    ctx.journal
        .event(
            "mcp_continuation_resumed",
            json!({
                "node": node.id,
                "pending_key": pending_key,
                "question_id": question_id,
            }),
        )
        .step_err(&node.id)?;
    Ok(ContinuationDecision::Resume(input))
}

#[cfg(test)]
mod tests {
    use super::*;
    use engine::RunState;

    fn pending(
        node: &str,
        server: &str,
        alias: &str,
        call_id: &str,
        args: Value,
        question_id: Option<&str>,
    ) -> (String, Value) {
        let key = pending_key_for_agent_mcp(node, server, alias, call_id, &args)
            .expect("pending key serialization is infallible in tests");
        let mut descriptor = json!({
            "node": node,
            "server": server,
            "alias": alias,
            "call_id": call_id,
            "arguments": args,
            "request_state": "state-1",
            "input_requests": [["only", "form"]],
        });
        if let Some(question_id) = question_id {
            descriptor["question_id"] = json!(question_id);
        }
        (key, descriptor)
    }

    fn state_with(key: &str, descriptor: Value) -> RunState {
        let mut state = RunState::default();
        state.mcp_pending.insert(key.to_string(), descriptor);
        state
    }

    fn decide(
        state: &RunState,
        answers: &BTreeMap<String, Value>,
        node: &str,
        server: &str,
        alias: &str,
        args: &Value,
        call_id: &str,
    ) -> Result<AgentResumeLookup, String> {
        decide_agent_mcp_continuation(
            (state, camino::Utf8Path::new("")),
            answers,
            node,
            server,
            alias,
            args,
            call_id,
        )
    }

    #[test]
    fn pending_keys_differ_by_call_id() {
        // E08: the continuation key names the invocation, so two model
        // calls with identical arguments never share a pending.
        let args = json!({"q": "x"});
        let (first, _) = pending("node", "server", "alias", "call-1", args.clone(), None);
        let (second, _) = pending("node", "server", "alias", "call-2", args, None);
        assert_ne!(first, second);
    }

    #[test]
    fn redacted_resume_recomputes_the_same_key() {
        // E07-5/E08-3: suspension hashes the canonical (redacted) args, so
        // a resume re-issuing the checkpointed copy — whose secrets are
        // already placeholders — recomputes the identical key instead of
        // losing the answer to a forked identity.
        let original = json!({"query": "x", "api_key": "s3cret"});
        let redacted_copy = canonical_mcp_key_args(&original);
        assert_ne!(
            redacted_copy, original,
            "the canonical form must not carry the secret"
        );
        assert!(
            !redacted_copy.to_string().contains("s3cret"),
            "no plaintext secret in the canonical form: {redacted_copy}"
        );
        let first = pending_key_for_agent_mcp("node", "server", "alias", "call-1", &original)
            .expect("pending key serialization is infallible in tests");
        let second = pending_key_for_agent_mcp("node", "server", "alias", "call-1", &redacted_copy)
            .expect("pending key serialization is infallible in tests");
        assert_eq!(
            first, second,
            "suspension and redacted reissue must share one key"
        );
        // The stored descriptor (canonical form) matches the reissued
        // copy, so the answered continuation resumes.
        let key = first;
        let descriptor = json!({
            "node": "node",
            "server": "server",
            "alias": "alias",
            "call_id": "call-1",
            "arguments": redacted_copy,
            "question_id": "q-9",
            "request_state": "state-1",
            "input_requests": [["only", "form"]],
        });
        let state = state_with(&key, descriptor);
        let answers = BTreeMap::from([("q-9".to_string(), json!({"response_0": "go"}))]);
        assert!(
            matches!(
                decide(
                    &state,
                    &answers,
                    "node",
                    "server",
                    "alias",
                    &redacted_copy,
                    "call-1"
                ),
                Ok(AgentResumeLookup::Resume { .. })
            ),
            "the redacted reissue must resume its own answered continuation"
        );
    }

    #[test]
    fn bare_answer_keys_are_refused() {
        // A bare `node:alias` answer never resumes a suspension (E08/Q1).
        let args = json!({"q": "x"});
        let (key, descriptor) = pending(
            "node",
            "server",
            "alias",
            "call-1",
            args.clone(),
            Some("node:mcp:alias:deadbeef"),
        );
        let state = state_with(&key, descriptor);
        let bare = BTreeMap::from([("node:alias".to_string(), json!({"response_0": "go"}))]);
        assert!(
            matches!(
                decide(&state, &bare, "node", "server", "alias", &args, "call-1"),
                Ok(AgentResumeLookup::Absent)
            ),
            "bare answer must not resume"
        );
        let both = BTreeMap::from([
            ("node:alias".to_string(), json!({"response_0": "stale"})),
            (
                "node:mcp:alias:deadbeef".to_string(),
                json!({"response_0": "fresh"}),
            ),
        ]);
        match decide(&state, &both, "node", "server", "alias", &args, "call-1") {
            Ok(AgentResumeLookup::Resume {
                input: McpResumeInput {
                    input_responses, ..
                },
                ..
            }) => {
                assert_eq!(
                    input_responses
                        .as_ref()
                        .expect("answered continuation has responses")
                        .get("only")
                        .and_then(|response| response.get("content"))
                        .cloned(),
                    Some(json!("fresh")),
                    "the new-style answer must win when present"
                );
            }
            other => panic!("expected resume, got {other:?}"),
        }
    }

    #[test]
    fn answered_agent_continuation_resumes() {
        let args = json!({"q": "x"});
        let (key, descriptor) = pending(
            "node",
            "server",
            "alias",
            "call-1",
            args.clone(),
            Some("q-1"),
        );
        let state = state_with(&key, descriptor);
        let answers = BTreeMap::from([("q-1".to_string(), json!({"response_0": "go"}))]);
        match decide(&state, &answers, "node", "server", "alias", &args, "call-1") {
            Ok(AgentResumeLookup::Resume {
                pending_key,
                question_id,
                input:
                    McpResumeInput {
                        request_state,
                        input_responses,
                        ..
                    },
            }) => {
                assert_eq!(pending_key, key);
                assert_eq!(question_id, "q-1");
                assert_eq!(request_state.as_deref(), Some("state-1"));
                assert_eq!(
                    input_responses
                        .as_ref()
                        .expect("answered continuation has responses")
                        .get("only")
                        .and_then(|response| response.get("content"))
                        .cloned(),
                    Some(json!("go"))
                );
            }
            other => panic!("expected resume, got {other:?}"),
        }

        let mut old_raw_requests = state.clone();
        old_raw_requests.mcp_pending.get_mut(&key).unwrap()["input_requests"] = json!({
            "only": {"method": "elicitation/create"}
        });
        assert!(
            decide(
                &old_raw_requests,
                &answers,
                "node",
                "server",
                "alias",
                &args,
                "call-1"
            )
            .is_err()
        );
    }

    #[test]
    fn regenerated_call_id_misses_instead_of_resuming_foreign_state() {
        // The model regenerating a call mints a fresh call id, which keys a
        // different continuation: the old pending is left for supersede
        // retirement, never resumed under the new id.
        let args = json!({"q": "x"});
        let (key, descriptor) = pending(
            "node",
            "server",
            "alias",
            "call-1",
            args.clone(),
            Some("q-1"),
        );
        let state = state_with(&key, descriptor);
        assert_eq!(
            decide(
                &state,
                &BTreeMap::new(),
                "node",
                "server",
                "alias",
                &args,
                "call-2"
            ),
            Ok(AgentResumeLookup::Absent)
        );
    }

    #[test]
    fn single_shot_approval_never_authorizes_an_agent_call() {
        // Q1/E08: single-shot `mcp.call` approvals bind
        // `execution:<node>:<count>` while agent continuations bind
        // `<node>:agentmcp:<alias>:<hash>#__mcp_pending`: the namespaces
        // never intersect, so one cannot authorize the other.
        let args = json!({"q": "x"});
        let agent_key = pending_key_for_agent_mcp("node", "server", "alias", "call-1", &args)
            .expect("pending key serialization is infallible in tests");
        assert!(
            agent_key.contains(":agentmcp:") && agent_key.ends_with("#__mcp_pending"),
            "agent continuation keys must carry their namespace: {agent_key}"
        );
        assert!(
            !agent_key.starts_with("execution:"),
            "agent keys must never collide with single-shot execution ids: {agent_key}"
        );
        // A re-resolved server yields a different key: the old approval
        // cannot authorize the new server's call.
        let other = pending_key_for_agent_mcp("node", "server-2", "alias", "call-1", &args)
            .expect("pending key serialization is infallible in tests");
        assert_ne!(agent_key, other, "server must separate continuations");
    }

    #[test]
    fn resumed_destinations_classify_schemeless_and_refuse_ambiguity() {
        let pending = json!({"destinations":["example.test"]});
        for args in [
            json!({"urls":["example.test/path", "//example.test/x"]}),
            json!({"url":"https://example.test/x?secret=value"}),
        ] {
            check_resumed_mcp_destinations("key", &pending, &args).unwrap();
            assert!(
                check_resumed_mcp_destinations("key", &json!({"destinations":[]}), &args).is_err()
            );
        }
        for pending in [pending, json!({"destinations":[]}), json!({})] {
            assert!(
                check_resumed_mcp_destinations("key", &pending, &json!({"urls":["//"]})).is_err()
            );
        }
    }

    #[test]
    fn resumed_destinations_recompute_and_compare() {
        // The suspend site journals the canonical-form extraction; resume
        // recomputes from live args and refuses on mismatch.
        let args = json!({"url": "https://example.test/x"});
        let journaled = json!({
            "destinations": ["example.test"],
        });
        check_resumed_mcp_destinations("key", &journaled, &args)
            .expect("identical destinations must resume");
        let tampered = json!({
            "destinations": ["other.test"],
        });
        let error = check_resumed_mcp_destinations("key", &tampered, &args)
            .expect_err("changed destinations must refuse");
        assert!(error.contains("different destinations"), "{error}");
        // Descriptors written before this policy carry no field and skip
        // the comparison; the execution-time gate still applies current
        // policy to those resumes.
        check_resumed_mcp_destinations("key", &json!({}), &args)
            .expect("absent field must not block pre-policy journals");
    }

    #[test]
    fn cross_node_agent_continuation_misses() {
        let args = json!({"q": "x"});
        let (key, descriptor) = pending(
            "node",
            "server",
            "alias",
            "call-1",
            args.clone(),
            Some("q-1"),
        );
        let state = state_with(&key, descriptor);
        assert_eq!(
            decide(
                &state,
                &BTreeMap::new(),
                "other-node",
                "server",
                "alias",
                &args,
                "call-1"
            ),
            Ok(AgentResumeLookup::Absent)
        );
    }

    #[test]
    fn corrupt_or_replayed_agent_continuation_is_refused() {
        let args = json!({"q": "x"});
        let (key, descriptor) = pending("node", "server", "alias", "call-1", args.clone(), None);
        let state = state_with(&key, descriptor);
        assert!(
            decide(
                &state,
                &BTreeMap::new(),
                "node",
                "server",
                "alias",
                &args,
                "call-1"
            )
            .is_err()
        );
        let (key, descriptor) = pending(
            "node",
            "server",
            "alias",
            "call-1",
            args.clone(),
            Some("q-1"),
        );
        let mut state = state_with(&key, descriptor);
        state.mcp_resumed.insert(key.clone(), "q-1".into());
        let answers = BTreeMap::from([("q-1".to_string(), json!({"response_0": "go"}))]);
        assert!(decide(&state, &answers, "node", "server", "alias", &args, "call-1").is_err());
    }

    #[test]
    fn tool_call_event_redacts_secrets_from_journal() {
        // E09/E09-1: the journaled tool_call arguments must not contain
        // plaintext query secrets or credential headers — including
        // undeclared query values, which are redacted by default.
        use llm::ChatToolCall;
        let call = ChatToolCall {
            id: "call-1".into(),
            name: "fetch".into(),
            args: json!({
                "url": "https://example.test/search?q=x&api_key=s3cret",
                "headers": {"Authorization": "Bearer s3cret"},
                "sensitive_query": ["api_key"],
            }),
        };
        let event = tool_call_event(
            "node",
            None,
            None,
            &call,
            &json!({"ok": true}),
            tool_call_outcome(
                api::ToolCallStatus::Succeeded,
                api::ToolCallPhase::Completed,
                None,
                Instant::now(),
            ),
            policy::AuditConfig::default()
                .tool_event_value_limit_bytes_with(&policy::OperationalLimits::default()),
        )
        .expect("event should build");
        let event_str = event.to_string();
        assert!(
            !event_str.contains("s3cret"),
            "journaled tool_call must not leak the secret: {event_str}"
        );
        assert!(
            !event_str.contains("q=x"),
            "undeclared query values must be redacted by default: {event_str}"
        );
        // fs.patch replacement lines are file content: they must reach the
        // journal as a hash placeholder while path and anchors stay visible.
        let patch_call = ChatToolCall {
            id: "call-2".into(),
            name: "apply_patch".into(),
            args: json!({
                "path": "notes.txt",
                "expected_base_sha256": "abc123",
                "edits": [{"op": "replace", "anchor": "2:015cadfe", "lines": ["S3CRET_PATCH_LINE"]}],
            }),
        };
        let patch_event = tool_call_event(
            "node",
            None,
            None,
            &patch_call,
            &json!({"ok": true}),
            tool_call_outcome(
                api::ToolCallStatus::Succeeded,
                api::ToolCallPhase::Completed,
                None,
                Instant::now(),
            ),
            policy::AuditConfig::default()
                .tool_event_value_limit_bytes_with(&policy::OperationalLimits::default()),
        )
        .expect("patch event should build");
        let patch_str = patch_event.to_string();
        assert!(
            !patch_str.contains("S3CRET_PATCH_LINE"),
            "journaled fs.patch lines must not leak plaintext: {patch_str}"
        );
        assert!(
            patch_str.contains("2:015cadfe"),
            "patch anchors stay visible for review: {patch_str}"
        );
    }

    #[test]
    fn tool_call_error_strips_query_values_before_truncating() {
        // E09-2: truncation is not redaction — credentials and query values
        // are stripped from error strings first.
        let error = tool_call_error(
            ToolCallErrorCode::ExecutionFailed,
            &engine::StepError::Failed {
                node: "n".into(),
                message: "tool `fetch` url `https://example.test/search?q=x&api_key=s3cret` is outside declared hosts".into(),
            },
        );
        assert!(
            !error.message.contains("s3cret"),
            "error text must not echo the secret: {}",
            error.message
        );
        assert!(
            error.message.contains("api_key="),
            "parameter names stay visible: {}",
            error.message
        );
    }

    #[test]
    fn tool_call_error_preserves_timeout_and_elapsed() {
        // E11: timeout and elapsed classifications must survive the tool
        // event mapping instead of collapsing to ExecutionFailed.
        let timed_out = tool_call_error(
            ToolCallErrorCode::ExecutionFailed,
            &engine::StepError::TimedOut {
                node: "n".into(),
                timeout_secs: 1,
            },
        );
        assert_eq!(timed_out.code, ToolCallErrorCode::TimedOut);
        let elapsed = tool_call_error(
            ToolCallErrorCode::ExecutionFailed,
            &engine::StepError::ElapsedExceeded {
                node: "n".into(),
                limit_secs: 1,
                used: std::time::Duration::from_secs(1),
            },
        );
        assert_eq!(elapsed.code, ToolCallErrorCode::ElapsedExceeded);
    }

    #[test]
    fn redacted_tool_call_args_cover_url_header_body_and_args() {
        // E09h: args-carrying values must never reach a journal, event, or log
        // in plaintext, and `redacted_tool_call_args` is the one function every
        // such surface must use. Sentinel secrets cover URL query values,
        // credential headers, bodies, fs.write contents, fs.patch lines, and
        // generic credential-like args.
        use llm::ChatToolCall;
        let call = ChatToolCall {
            id: "call-sentinel".into(),
            name: "fetch-sentinel".into(),
            args: json!({
                "url": "https://example.test/search?q=SENTINEL_URL_SECRET&api_key=SENTINEL_KEY_SECRET",
                "headers": {
                    "Authorization": "Bearer SENTINEL_HEADER_SECRET",
                    "X-Tenant": "alpha"
                },
                "body": "token=SENTINEL_BODY_SECRET",
                "api_key": "SENTINEL_ARGS_SECRET",
                "content": "SENTINEL_WRITE_SECRET",
                "edits": [{"op": "replace", "anchor": "2:015cadfe", "lines": ["SENTINEL_PATCH_SECRET"]}],
            }),
        };
        let debug = serde_json::to_string(&super::redacted_tool_call_args(&call.args))
            .expect("redacted args should serialize");
        for sentinel in [
            "SENTINEL_URL_SECRET",
            "SENTINEL_KEY_SECRET",
            "SENTINEL_HEADER_SECRET",
            "SENTINEL_BODY_SECRET",
            "SENTINEL_ARGS_SECRET",
            "SENTINEL_WRITE_SECRET",
            "SENTINEL_PATCH_SECRET",
        ] {
            assert!(
                !debug.contains(sentinel),
                "redacted tool-call Debug must not leak {sentinel}: {debug}"
            );
        }
        assert!(debug.contains("api_key="), "keys stay visible: {debug}");
        assert!(
            debug.contains("X-Tenant"),
            "non-credential headers stay visible: {debug}"
        );
        // Message text travels through the same helpers before it can be
        // logged: credential assignments and URL query values are redacted
        // while the key stays visible.
        let text = policy::redact_credential_assignments_in_text(&policy::redact_urls_in_text(
            "deploy with api_key=SENTINEL_CONTENT_SECRET at https://example.test/?token=SENTINEL_URL2",
        ));
        assert!(!text.contains("SENTINEL_CONTENT_SECRET"), "{text}");
        assert!(!text.contains("SENTINEL_URL2"), "{text}");
        assert!(text.contains("api_key="), "keys stay visible: {text}");
    }

    #[test]
    fn tool_call_error_from_gateway_omits_sensitive_payloads() {
        // Gateway-derived step diagnostics must already be category-only, so
        // the public tool-call message never echoes paths, args, or URLs.
        let gateway = engine::GatewayError::PathDenied {
            path: camino::Utf8PathBuf::from("/tmp/SENTINEL_TOOL_PATH_7f31a4/secret.txt"),
            workspace: camino::Utf8PathBuf::from("/tmp/SENTINEL_TOOL_WS_7f31a4"),
        };
        let step_error = engine::StepError::from_gateway("node", gateway);
        let error = tool_call_error(ToolCallErrorCode::ExecutionFailed, &step_error);
        let message = error.message.clone();
        for sentinel in ["SENTINEL_TOOL_PATH_7f31a4", "SENTINEL_TOOL_WS_7f31a4"] {
            assert!(
                !message.contains(sentinel),
                "public tool-call error must not leak {sentinel}: {message}"
            );
        }
        assert!(
            message.contains("outside the allowed workspace"),
            "public tool-call error keeps its safe category: {message}"
        );
    }
}
