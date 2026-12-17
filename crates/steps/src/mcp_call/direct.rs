use super::validate::DirectMcpCallOutcome;
use api::{ToolCallError, ToolCallEventData, ToolCallSource};
use api::{ToolCallErrorCode, ToolCallPhase, ToolCallStatus};
use contract::NodeDef;
use engine::{
    McpElicitation, McpResumeInput, McpTaskBinding, PendingMcpTask, ResultExt, RunContext,
    StepContext, StepError, tool_call_sources,
};
use mcp::{McpCallInput, McpCallOutcome, McpError, McpInputRequired, McpSession};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(crate) fn has_operation_record(ctx: &StepContext<'_>, node: &NodeDef) -> bool {
    let invocation = RunContext::execution_invocation(ctx.journal, node);
    let id = engine::operation_id_for(&ctx.run.run_id, &node.id, &invocation);
    ctx.journal.state().operation_records.contains_key(&id)
}
pub(crate) async fn execute_direct_mcp_call(
    session: &McpSession,
    tool_name: &str,
    arguments: Value,
    ctx: &StepContext<'_>,
    node: &NodeDef,
    timeout_seconds: u64,
    result_limit_bytes: usize,
) -> Result<DirectMcpCallOutcome, StepError> {
    let invocation = RunContext::execution_invocation(ctx.journal, node);
    let server = session.server_id();
    let task_capable = session.supports_tasks().unwrap_or(true);
    let operation_kind = if task_capable {
        format!("mcp-task:{server}/{tool_name}")
    } else {
        format!("mcp:{server}/{tool_name}")
    };
    let binding = McpTaskBinding {
        node: &node.id,
        server,
        tool: tool_name,
        alias: None,
        invocation: &invocation,
    };
    let operation_id = engine::operation_id_for(&ctx.run.run_id, &node.id, &invocation);
    let task = ctx
        .run
        .load_pending_mcp_task(ctx.journal, node, &binding, &arguments)?;
    let pending_key = mcp_pending_reserved_key(&mcp_continuation_key(
        &node.id,
        server,
        tool_name,
        &arguments,
        &invocation,
    ));
    let state = ctx.journal.state();
    let pending = state.mcp_pending.get(&pending_key);
    engine::check_mcp_task_pending(&node.id, pending, task.is_some())?;
    let status = state
        .operation_records
        .get(&operation_id)
        .map(|record| record.status);
    if task.is_none() && pending.is_none() {
        engine::refuse_mcp_without_continuation(&node.id, status, task_capable)?;
    }
    let output_schema = if let Some(task) = &task {
        task.output_schema.clone()
    } else {
        let tools = tokio::time::timeout(
            std::time::Duration::from_secs(timeout_seconds),
            session.list_tools(),
        )
        .await
        .map_err(|_| StepError::failed(&node.id, "MCP tools/list timed out"))?
        .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
        let tool = tools
            .iter()
            .find(|tool| tool.name == tool_name)
            .ok_or_else(|| {
                StepError::failed(
                    &node.id,
                    format!(
                        "MCP server {} does not expose tool {}",
                        session.server_id(),
                        tool_name
                    ),
                )
            })?;
        let input_validator =
            policy::compile_bounded_validator(&tool.input_schema).map_err(|error| {
                StepError::failed(
                    &node.id,
                    format!("MCP tool {tool_name} input schema is invalid or unsafe: {error}"),
                )
            })?;
        if let Err(error) = input_validator.validate(&arguments) {
            return Err(StepError::failed(
                &node.id,
                format!(
                    "MCP tool {} arguments failed input schema at {}: {error}",
                    tool_name,
                    error.instance_path()
                ),
            ));
        }
        tool.output_schema.clone()
    };
    let output_validator = output_schema
        .as_ref()
        .map(|schema| {
            policy::compile_bounded_validator(schema).map_err(|error| {
                StepError::failed(
                    &node.id,
                    format!("MCP tool {tool_name} output schema is invalid or unsafe: {error}"),
                )
            })
        })
        .transpose()?;
    let mut resume = match resume_direct_mcp_continuation(
        ctx,
        node,
        server,
        tool_name,
        &arguments,
        &invocation,
    )? {
        ContinuationDecision::Fresh if task.is_some() && pending.is_some() => {
            return Err(StepError::failed(
                &node.id,
                "MCP task still requires an answer to its pending question",
            ));
        }
        ContinuationDecision::Fresh => McpResumeInput::default(),
        ContinuationDecision::Resume(input) => input,
    };
    if let Some(task) = task {
        resume.task = Some(task.handle);
        resume.task_input_requests = task.input_requests;
    }
    let fresh =
        resume.task.is_none() && resume.request_state.is_none() && resume.input_responses.is_none();
    if fresh {
        let target = format!("{server}/{tool_name}");
        if let engine::GuardDecision::Resend { result, .. } = ctx.run.guard_external_operation(
            ctx.journal,
            node,
            &operation_kind,
            &target,
            &Some(arguments.clone()),
            &invocation,
        )? {
            return Ok(DirectMcpCallOutcome::Complete {
                value: result,
                private_url: false,
            });
        }
    }
    let private_url = !resume.private_urls.is_empty();
    let consume =
        || consume_direct_mcp_continuation(ctx, node, server, tool_name, &arguments, &invocation);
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
    let mut rounds = 0;
    while rounds < 10 {
        // Node token covers this later wait and timeout/parent cancel; connect token cannot cover it. Cancellation records no completion.
        let outcome = tokio::select! {
            biased;
            _ = ctx.run.cancellation.cancelled() => return Err(StepError::Cancelled),
            outcome = tokio::time::timeout(
                std::time::Duration::from_secs(timeout_seconds),
                session.call_tool_in_attempt(
                    tool_name,
                    arguments.clone(),
                    McpCallInput {
                        input_responses: resume.input_responses.take(),
                        request_state: resume.request_state.take(),
                        task: resume.task.as_ref(),
                        task_input_requests: resume.task_input_requests.as_ref(),
                        poll_empty_task_input: !resume.url_consent,
                        traceparent: Some(api::traceparent_for_scope(
                            &ctx.run.run_id,
                            &format!("step:{}", node.id),
                        )),
                    },
                    &ctx.run.cancellation,
                    || ctx.run.is_terminal_stop(),
                ),
            ) => outcome,
        };
        session
            .check_attempt_handoff(
                &ctx.run.cancellation,
                outcome
                    .as_ref()
                    .ok()
                    .and_then(|result| result.as_ref().ok()),
            )
            .map_err(|_| StepError::Cancelled)?;
        let outcome = match outcome {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(McpError::TaskUnrecoverable | McpError::TaskFailed)) => {
                return Err(fail_task());
            }
            Ok(Err(McpError::ToolFailed { .. })) if resume.task.is_some() => {
                return Err(fail_task());
            }
            Ok(Err(McpError::ToolFailed { .. })) if private_url => {
                if resume.task.is_some() {
                    return Err(fail_task());
                }
                consume()?;
                return Err(fail_direct_url_continuation(ctx, node, &operation_id));
            }
            Ok(Err(McpError::ToolFailed { result, .. })) => McpCallOutcome::Complete(result),
            other => {
                if resume.task.is_some() {
                    return Err(fail_task());
                }
                let (message, outcome) = match other {
                    Ok(Err(error)) => {
                        let message = if private_url {
                            engine::MCP_URL_CONTINUATION_FAILED.into()
                        } else {
                            error.to_string()
                        };
                        let outcome = if matches!(error, McpError::Canceled) {
                            None
                        } else if private_url {
                            Some(engine::OperationOutcome::Indeterminate {
                                reason: message.clone(),
                            })
                        } else {
                            Some(direct_mcp_error_outcome(&error))
                        };
                        (message, outcome)
                    }
                    Err(_) => {
                        let message = "MCP tools/call timed out".to_string();
                        let outcome = engine::OperationOutcome::Indeterminate {
                            reason: message.clone(),
                        };
                        (message, Some(outcome))
                    }
                    Ok(Ok(_)) => unreachable!(),
                };
                if let Some(outcome) = outcome {
                    ctx.run.finish_external_operation_with_warn(
                        ctx.journal,
                        node,
                        &operation_id,
                        outcome,
                    );
                }
                return Err(StepError::failed(&node.id, message));
            }
        };
        match outcome {
            McpCallOutcome::Complete(value) => {
                // A server may echo validation details after an external
                // authorization response. Keep that result out of operation
                // records, the model, and diagnostics.
                if private_url && value.get("isError").and_then(Value::as_bool) == Some(true) {
                    if resume.task.is_some() {
                        return Err(fail_task());
                    }
                    consume()?;
                    return Err(fail_direct_url_continuation(ctx, node, &operation_id));
                }
                if resume.check_task_result_privacy(&node.id, &value).is_err() {
                    return Err(fail_task());
                }
                let fail = |message: String| {
                    if resume.task.is_some() {
                        return fail_task();
                    }
                    let message = if private_url {
                        engine::MCP_URL_CONTINUATION_FAILED.into()
                    } else {
                        message
                    };
                    ctx.run.finish_external_operation_with_warn(
                        ctx.journal,
                        node,
                        &operation_id,
                        engine::OperationOutcome::Indeterminate {
                            reason: message.clone(),
                        },
                    );
                    StepError::failed(&node.id, message)
                };
                let size = serde_json::to_vec(&value)?.len();
                if size > result_limit_bytes {
                    return Err(fail(format!(
                        "MCP tool {} result exceeded {result_limit_bytes} bytes",
                        tool_name
                    )));
                }
                // Validate the server value, not a projection that can change schema validity.
                if !value
                    .get("isError")
                    .is_some_and(|is_error| is_error == &Value::Bool(true))
                    && let Some(validator) = &output_validator
                {
                    let structured = value
                        .get("structuredContent")
                        .or_else(|| value.get("structured_content"))
                        .ok_or_else(|| {
                            fail(
                                format!(
                                    "MCP tool {tool_name} declared outputSchema but omitted structuredContent"
                                ),
                            )
                        })?;
                    if let Err(error) = validator.validate(structured) {
                        return Err(fail(format!(
                            "MCP tool {tool_name} result failed output schema at {}: {error}",
                            error.instance_path()
                        )));
                    }
                }
                let value = engine::redact_mcp_urls(value, &resume.private_urls)
                    .map_err(|message| fail(message.into()))?;
                consume()?;
                ctx.run.finish_external_operation(
                    ctx.journal,
                    node,
                    &operation_id,
                    Some(value.clone()),
                )?;
                if resume.task.is_some() {
                    ctx.run.clear_pending_tool_payload(&operation_id);
                }
                return Ok(DirectMcpCallOutcome::Complete { value, private_url });
            }
            McpCallOutcome::TaskStarted(handle) => {
                match ctx.run.store_pending_mcp_task(
                    ctx.journal,
                    node,
                    &binding,
                    PendingMcpTask {
                        handle: handle.clone(),
                        arguments: arguments.clone(),
                        output_schema: output_schema.clone(),
                        input_requests: None,
                    },
                ) {
                    Ok(handle) => resume.task = Some(handle),
                    Err(error) => {
                        session.cancel_task(&handle);
                        return Err(error);
                    }
                }
            }
            McpCallOutcome::InputRequired(required) => {
                rounds += 1;
                if resume.check_task_privacy(&node.id, &required).is_err() {
                    return Err(fail_task());
                }
                if resume.task.is_none()
                    && required.input_requests.is_empty()
                    && !resume.url_consent
                {
                    resume.request_state = required.request_state;
                    continue;
                }
                if let Some(handle) = resume.task.as_ref()
                    && !session.supports_task_resume_after_session_close()
                {
                    session.cancel_task(handle);
                    return Err(fail_task_with_reason(
                        "MCP task requires input but its receiver cannot resume it after the session closes",
                    ));
                }
                let requester = format!("{server}/{tool_name}");
                let elicitation = if required.input_requests.is_empty() {
                    // Consent is per question; the URL set is invocation-wide for result scrubbing.
                    McpElicitation::retry(&requester, &resume.private_urls)
                } else {
                    match direct_mcp_elicitation(&requester, &required)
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
                            &arguments,
                            input_requests.clone(),
                            Some(&elicitation.question.id),
                        )
                        .is_err()
                    {
                        return Err(fail_task());
                    }
                    resume.task_input_requests = Some(input_requests);
                }
                // Updates use only answers accepted for a durable task question.
                let answer = if resume.task.is_none() {
                    elicitation.supplied_answer(&ctx.run.answers)
                } else {
                    None
                };
                let Some(answer) = answer else {
                    // Durably record the continuation before suspending so a
                    // restart resumes this remote call instead of starting a
                    // new one with request_state=None.
                    ctx.journal
                        .mcp_input_pending(
                            json!({
                                "node": node.id,
                                "operation_id": operation_id,
                                "task": resume.task.is_some(),
                                "pending_key": pending_key,
                                "call_id": invocation,
                                "server": session.server_id(),
                                "tool": tool_name,
                                "arguments": engine::redact_mcp_args_for_journal(&arguments),
                            }),
                            &elicitation,
                            required.request_state,
                        )
                        .step_err(&node.id)?;
                    return Ok(DirectMcpCallOutcome::NeedsUser(elicitation.question));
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
        "MCP tool exceeded 10 input-required rounds",
    ))
}
pub(crate) fn validate_direct_mcp_result(
    node: &NodeDef,
    server: &str,
    tool: &str,
    output_schema: Option<&Value>,
    result: Value,
) -> Result<Value, StepError> {
    let object = result.as_object().ok_or_else(|| {
        StepError::failed(
            &node.id,
            format!("MCP tool {server}/{tool} result is not an object"),
        )
    })?;
    if object
        .get("isError")
        .is_some_and(|value| value != &Value::Bool(false))
    {
        return Err(StepError::failed(
            &node.id,
            format!("MCP tool {server}/{tool} returned an error result"),
        ));
    }
    if let Some(schema) = output_schema {
        let value = object
            .get("structuredContent")
            .or_else(|| object.get("structured_content"))
            .unwrap_or(&result);
        let validator = policy::compile_bounded_validator(schema).map_err(|error| {
            StepError::failed(&node.id, format!("invalid mcp.call output_schema: {error}"))
        })?;
        if let Err(error) = validator.validate(value) {
            return Err(StepError::failed(
                &node.id,
                format!(
                    "MCP tool {server}/{tool} output failed output_schema at {}: {error}",
                    error.instance_path()
                ),
            ));
        }
    }
    Ok(result)
}
fn direct_mcp_elicitation(
    requester: &str,
    required: &McpInputRequired,
) -> Result<McpElicitation, StepError> {
    McpElicitation::new(requester, &direct_mcp_requests(required))
}
fn mcp_continuation_key(
    node_id: &str,
    server: &str,
    tool: &str,
    arguments: &Value,
    invocation: &str,
) -> String {
    let bytes = serde_json::to_vec(&json!({
        "node": node_id,
        "server": server,
        "tool": tool,
        "arguments": arguments,
        "invocation": invocation,
    }))
    .expect("MCP continuation identity is always serializable");
    let digest = hex::encode(Sha256::digest(bytes));
    format!("{node_id}:mcpcont:{server}/{tool}:{digest}")
}
fn mcp_pending_reserved_key(continuation_key: &str) -> String {
    format!("{continuation_key}#__mcp_pending")
}
/// Resume decision for one direct MCP call: start fresh, continue a
/// suspended remote request, or refuse when a previous resume proves a
/// crash mid-remote-call with an indeterminate remote outcome.
enum ContinuationDecision {
    Fresh,
    Resume(McpResumeInput),
}
/// Pure lookup half of [`resume_direct_mcp_continuation`]: decides from
/// folded state alone, without touching the journal, so the full decision
/// matrix is unit-testable without a step harness.
#[derive(Debug, PartialEq)]
enum DirectResumeLookup {
    Absent,
    Resume {
        pending_key: String,
        question_id: String,
        input: McpResumeInput,
    },
}
fn decide_direct_mcp_continuation(
    (state, metadata): (&engine::RunState, &camino::Utf8Path),
    answers: &BTreeMap<String, Value>,
    node_id: &str,
    server: &str,
    tool: &str,
    arguments: &Value,
    invocation: &str,
) -> Result<DirectResumeLookup, String> {
    let cont_key = mcp_continuation_key(node_id, server, tool, arguments, invocation);
    let pending_key = mcp_pending_reserved_key(&cont_key);
    let Some(pending) = state.mcp_pending.get(&pending_key) else {
        return Ok(DirectResumeLookup::Absent);
    };
    if pending.get("node").and_then(Value::as_str) != Some(node_id) {
        return Err(format!(
            "MCP continuation `{pending_key}` does not match this invocation; refusing resume"
        ));
    }
    let pending_server = pending
        .get("server")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            format!("MCP continuation `{pending_key}` has no server; refusing resume")
        })?;
    let pending_tool = pending
        .get("tool")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("MCP continuation `{pending_key}` has no tool; refusing resume"))?;
    if pending_server != server || pending_tool != tool {
        return Err(format!(
            "MCP continuation `{pending_key}` targets a different remote; refusing resume"
        ));
    }
    let canonical_arguments = engine::redact_mcp_args_for_journal(arguments);
    if pending.get("arguments") != Some(&canonical_arguments) {
        return Err(format!(
            "MCP continuation `{pending_key}` holds different arguments; refusing resume"
        ));
    }
    // Every writer records the suspending question: a pending continuation
    // without one is corrupt, and starting fresh would duplicate the remote
    // call while orphaning this state. (An unanswered question below is the
    // legitimate waiting path, not corruption.)
    let Some(question_id) = pending.get("question_id").and_then(Value::as_str) else {
        return Err(format!(
            "MCP continuation `{pending_key}` has no question; refusing resume"
        ));
    };
    let Some(input) =
        engine::mcp_resume_input(state, &pending_key, pending, question_id, answers, metadata)?
    else {
        return Ok(DirectResumeLookup::Absent);
    };
    Ok(DirectResumeLookup::Resume {
        pending_key,
        question_id: question_id.to_string(),
        input,
    })
}
/// Finds a journaled continuation matching this exact remote call and
/// records the resume before touching the remote.
///
/// Returns the stored request_state and the user-derived input_responses so
/// the next transport call continues the original remote request instead of
/// starting a duplicate one. Lookup hits the typed journal continuation
/// store by exact key only: consumed continuations are removed on
/// completion, so cross-node reuse and completed-request reuse cannot
/// happen and no legacy scan exists to resurrect them.
fn resume_direct_mcp_continuation(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    server: &str,
    tool: &str,
    arguments: &Value,
    invocation: &str,
) -> Result<ContinuationDecision, StepError> {
    let state = ctx.journal.state();
    match decide_direct_mcp_continuation(
        (&state, &ctx.run.metadata),
        &ctx.run.answers,
        &node.id,
        server,
        tool,
        arguments,
        invocation,
    )
    .map_err(|message| StepError::failed(&node.id, message))?
    {
        DirectResumeLookup::Absent => Ok(ContinuationDecision::Fresh),
        DirectResumeLookup::Resume {
            pending_key,
            question_id,
            input,
        } => {
            ctx.journal
                .event(
                    "mcp_continuation_resumed",
                    json!({
                        "node": node.id,
                        "pending_key": pending_key,
                        "question_id": question_id,
                    }),
                )
                .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
            Ok(ContinuationDecision::Resume(input))
        }
    }
}
/// Classifies a direct-call transport failure: refused-before-dispatch is
/// clean, while timeouts and transport I/O may have applied remote effects.
fn fail_direct_url_continuation(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    operation_id: &str,
) -> StepError {
    ctx.run.finish_external_operation_with_warn(
        ctx.journal,
        node,
        operation_id,
        engine::OperationOutcome::Indeterminate {
            reason: engine::MCP_URL_CONTINUATION_FAILED.into(),
        },
    );
    StepError::failed(&node.id, engine::MCP_URL_CONTINUATION_FAILED)
}

fn direct_mcp_error_outcome(error: &McpError) -> engine::OperationOutcome {
    match error {
        McpError::Configuration(_)
        | McpError::AuthorizationRequired { .. }
        | McpError::Authorization(_) => engine::OperationOutcome::CleanError,
        McpError::Canceled => engine::OperationOutcome::Indeterminate {
            reason: "cancelled operation reached error classification".into(),
        },
        _ => engine::OperationOutcome::Indeterminate {
            reason: format!("MCP transport failure may have applied effects: {error}"),
        },
    }
}
/// Marks the direct-call continuation consumed so a later identical call
/// starts a fresh remote request instead of resuming a completed one.
fn consume_direct_mcp_continuation(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    server: &str,
    tool: &str,
    arguments: &Value,
    invocation: &str,
) -> Result<(), StepError> {
    use engine::ResultExt as _;
    let cont_key = mcp_continuation_key(&node.id, server, tool, arguments, invocation);
    ctx.journal
        .event(
            "mcp_continuation_consumed",
            json!({
                "node": node.id,
                "pending_key": mcp_pending_reserved_key(&cont_key),
            }),
        )
        .step_err(&node.id)
}
fn direct_mcp_requests(required: &McpInputRequired) -> Vec<(&String, &Value)> {
    let mut requests = required.input_requests.iter().collect::<Vec<_>>();
    // Deterministic order over the serialized request; a JSON value always
    // serializes, so this cannot silently fall back to empty bytes.
    requests.sort_by_key(|(_id, request)| request.to_string());
    requests
}
pub(crate) struct DirectMcpToolEvent<'a> {
    pub(crate) server: &'a str,
    pub(crate) tool: &'a str,
    pub(crate) arguments: &'a Value,
    pub(crate) result: Option<&'a Value>,
    pub(crate) error: Option<&'a StepError>,
    /// The session cleanup that followed the tool call failed. Retained
    /// beside the execution fact: it never replaces the call's outcome.
    pub(crate) cleanup_error: Option<&'a StepError>,
    pub(crate) cleanup_settlement: Option<api::McpCleanupSettlement>,
    pub(crate) duration_ms: u64,
    pub(crate) degraded: bool,
}
pub(crate) fn record_direct_mcp_tool_event(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    details: DirectMcpToolEvent<'_>,
) -> Result<(), StepError> {
    let DirectMcpToolEvent {
        server,
        tool,
        arguments,
        result,
        error,
        cleanup_error,
        cleanup_settlement,
        duration_ms,
        degraded,
    } = details;
    let argument_bytes = serde_json::to_vec(arguments)?.len();
    let argument_names = arguments
        .as_object()
        .map(|object| {
            object
                .keys()
                .take(128)
                .map(|name| name.chars().take(256).collect::<String>())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let arguments = json!({
        "argument_names": argument_names,
        "bytes": argument_bytes,
    });
    let (status, phase, error_value) = match error {
        Some(error) if degraded => (
            ToolCallStatus::Degraded,
            ToolCallPhase::Completed,
            Some(ToolCallError {
                code: ToolCallErrorCode::ExecutionFailed,
                message: error.to_string(),
            }),
        ),
        Some(error) => (
            ToolCallStatus::Failed,
            ToolCallPhase::Execution,
            Some(ToolCallError {
                code: ToolCallErrorCode::ExecutionFailed,
                message: error.to_string(),
            }),
        ),
        None if result.is_none() => (ToolCallStatus::NeedsUser, ToolCallPhase::Execution, None),
        None => (ToolCallStatus::Succeeded, ToolCallPhase::Completed, None),
    };
    // The cleanup failure is a fact of its own: it is recorded next to
    // the execution outcome, never in place of it.
    let cleanup_error = cleanup_error.map(|error| ToolCallError {
        code: ToolCallErrorCode::CleanupFailed,
        message: error.to_string(),
    });
    let sources = result
        .map(tool_call_sources)
        .unwrap_or_default()
        .into_iter()
        .map(serde_json::from_value::<ToolCallSource>)
        .collect::<Result<Vec<_>, _>>()?;
    let value_limit_bytes = ctx
        .run
        .contract
        .manifest
        .audit
        .direct_tool_event_value_limit_bytes_with(&ctx.run.contract.operational_limits);
    let (result, result_truncated) = result
        .map(|value| bounded_direct_mcp_event_value(value, value_limit_bytes))
        .unwrap_or((Value::Null, false));
    let result_summary = match result {
        Value::Null => Value::Null,
        value => {
            let bytes = serde_json::to_vec(&value)?.len();
            json!({ "bytes": bytes, "value": value })
        }
    };
    let id = format!(
        "mcp-{}",
        hex::encode(Sha256::digest(format!("{}/{}/{}", node.id, server, tool)))
    );
    let event = ToolCallEventData {
        server: Some(server.to_owned()),
        tool: format!("mcp:{server}/{tool}"),
        id,
        status,
        phase,
        agent: None,
        error: error_value,
        cleanup_settlement: cleanup_error.as_ref().and(cleanup_settlement),
        cleanup_error,
        duration_ms,
        arguments,
        result: result_summary,
        sources,
        truncated: result_truncated,
    };
    let mut event = serde_json::to_value(event)?;
    event["node"] = Value::String(node.id.clone());
    // Settlement facts must survive even when observation auditing is off.
    if event["cleanup_error"].is_object() {
        ctx.journal
            .event("mcp_cleanup_settled", &event)
            .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
    }
    ctx.journal
        .event("tool_call", event)
        .map_err(|journal_error| StepError::failed(&node.id, journal_error.to_string()))
}
fn bounded_direct_mcp_event_value(value: &Value, limit_bytes: usize) -> (Value, bool) {
    let Ok(bytes) = serde_json::to_vec(value) else {
        return (json!({ "summary": "result serialization failed" }), true);
    };
    if bytes.len() <= limit_bytes {
        return (value.clone(), false);
    }
    (
        json!({
            "summary": "result omitted because it exceeded the event detail limit",
            "bytes": bytes.len(),
        }),
        true,
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    use engine::RunState;

    fn pending(
        node: &str,
        server: &str,
        tool: &str,
        arguments: Value,
        question_id: Option<&str>,
    ) -> (String, Value) {
        let key = mcp_pending_reserved_key(&mcp_continuation_key(
            node,
            server,
            tool,
            &arguments,
            "invocation-1",
        ));
        let mut descriptor = json!({
            "node": node,
            "server": server,
            "tool": tool,
            "arguments": arguments,
            "request_state": "state-1",
            "input_requests": [["a", "form"], ["b", "form"]],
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

    fn answers(question_id: &str) -> BTreeMap<String, Value> {
        BTreeMap::from([(
            question_id.to_string(),
            json!({"response_0": "first", "response_1": "second"}),
        )])
    }

    #[test]
    fn direct_form_preserves_request_order_and_alias_diagnostics() {
        let required = McpInputRequired {
            input_requests: BTreeMap::from([
                (
                    "request-a".into(),
                    json!({
                        "method": "elicitation/create",
                        "params": { "message": "Zebra" }
                    }),
                ),
                (
                    "request-z".into(),
                    json!({
                        "method": "elicitation/create",
                        "params": { "message": "Apple" }
                    }),
                ),
            ]),
            request_state: None,
        };
        let form = direct_mcp_elicitation("server/tool", &required)
            .expect("supported requests build a direct-call form")
            .question;
        let labels = form
            .fields
            .iter()
            .map(|field| field.label.as_deref())
            .collect::<Vec<_>>();
        assert_eq!(labels, [Some("Apple"), Some("Zebra")]);

        let invalid = McpInputRequired {
            input_requests: BTreeMap::from([(
                "request-1".into(),
                json!({ "method": "sampling/createMessage" }),
            )]),
            request_state: None,
        };
        let error = direct_mcp_elicitation("server/tool", &invalid)
            .err()
            .expect("unsupported requests fail closed");
        assert_eq!(
            error.to_string(),
            "step `mcp.elicitation` failed: MCP input request uses an unsupported method"
        );
    }

    #[test]
    fn direct_event_value_keeps_shipped_default_and_honors_configured_limit() {
        let value = json!({ "payload": "x".repeat(40 * 1024) });
        let limits = policy::OperationalLimits::default();
        let default_limit =
            policy::AuditConfig::default().direct_tool_event_value_limit_bytes_with(&limits);
        assert_eq!(default_limit, 64 * 1024, "shipped default must not change");
        let (kept, truncated) = bounded_direct_mcp_event_value(&value, default_limit);
        assert!(!truncated, "a 40 KiB result fits the shipped 64 KiB limit");
        assert_eq!(kept, value);

        let configured = policy::AuditConfig {
            max_tool_value_bytes: Some(1024),
            ..policy::AuditConfig::default()
        };
        let (kept, truncated) = bounded_direct_mcp_event_value(
            &value,
            configured.direct_tool_event_value_limit_bytes_with(&limits),
        );
        assert!(truncated, "configured max_tool_value_bytes must be honored");
        assert_eq!(kept["bytes"], serde_json::to_vec(&value).unwrap().len());

        // A configured value above the shipped default is honored, not
        // clamped: an 80 KiB result fits a 96 KiB configured limit.
        let raised = policy::AuditConfig {
            max_tool_value_bytes: Some(96 * 1024),
            ..policy::AuditConfig::default()
        };
        assert_eq!(
            raised.direct_tool_event_value_limit_bytes_with(&limits),
            96 * 1024,
            "a configured direct value must not be clamped to 64 KiB"
        );
        let large = json!({ "payload": "x".repeat(80 * 1024) });
        let (kept, truncated) = bounded_direct_mcp_event_value(
            &large,
            raised.direct_tool_event_value_limit_bytes_with(&limits),
        );
        assert!(
            !truncated,
            "an 80 KiB result fits a raised 96 KiB configured limit"
        );
        assert_eq!(kept, large);
    }

    #[test]
    fn absent_continuation_starts_fresh() {
        let state = RunState::default();
        assert_eq!(
            decide_direct_mcp_continuation(
                (&state, camino::Utf8Path::new("")),
                &BTreeMap::new(),
                "node",
                "server",
                "tool",
                &json!({"q": "x"}),
                "invocation-1",
            ),
            Ok(DirectResumeLookup::Absent)
        );
    }

    #[test]
    fn answered_continuation_resumes_with_rebuilt_responses() {
        let arguments = json!({"q": "x"});
        let (key, descriptor) = pending("node", "server", "tool", arguments.clone(), Some("q-1"));
        let state = state_with(&key, descriptor);
        match decide_direct_mcp_continuation(
            (&state, camino::Utf8Path::new("")),
            &answers("q-1"),
            "node",
            "server",
            "tool",
            &arguments,
            "invocation-1",
        ) {
            Ok(DirectResumeLookup::Resume {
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
                // Responses follow sorted input-request order, not answer order.
                assert_eq!(
                    input_responses
                        .as_ref()
                        .expect("answered continuation has responses")
                        .get("a")
                        .and_then(|response| response.get("content"))
                        .cloned(),
                    Some(json!("first"))
                );
                assert_eq!(
                    input_responses
                        .as_ref()
                        .expect("answered continuation has responses")
                        .get("b")
                        .and_then(|response| response.get("content"))
                        .cloned(),
                    Some(json!("second"))
                );
            }
            other => panic!("expected resume, got {other:?}"),
        }
    }

    #[test]
    fn foreign_invocation_never_resumes() {
        let arguments = json!({"q": "x"});
        let (key, descriptor) = pending("node", "server", "tool", arguments.clone(), Some("q-1"));
        let state = state_with(&key, descriptor);
        let stored_answers = answers("q-1");
        // A different invocation computes a different key and simply misses:
        // no resume happens. Cross-node reuse with identical
        // server/tool/arguments...
        assert_eq!(
            decide_direct_mcp_continuation(
                (&state, camino::Utf8Path::new("")),
                &stored_answers,
                "other-node",
                "server",
                "tool",
                &arguments,
                "invocation-1",
            ),
            Ok(DirectResumeLookup::Absent)
        );
        // ...same node with regenerated arguments...
        assert_eq!(
            decide_direct_mcp_continuation(
                (&state, camino::Utf8Path::new("")),
                &stored_answers,
                "node",
                "server",
                "tool",
                &json!({"q": "y"}),
                "invocation-1",
            ),
            Ok(DirectResumeLookup::Absent)
        );
        // ...and the same node and arguments against a different remote.
        assert_eq!(
            decide_direct_mcp_continuation(
                (&state, camino::Utf8Path::new("")),
                &stored_answers,
                "node",
                "other-server",
                "tool",
                &arguments,
                "invocation-1",
            ),
            Ok(DirectResumeLookup::Absent)
        );
        // A record whose stored fields disagree with its own key is corrupt:
        // refusing beats resuming blindly.
        let mut tampered = state
            .mcp_pending
            .get(&key)
            .expect("pending should exist")
            .clone();
        tampered["node"] = json!("other-node");
        let mut tampered_state = RunState::default();
        tampered_state.mcp_pending.insert(key.clone(), tampered);
        assert!(
            decide_direct_mcp_continuation(
                (&tampered_state, camino::Utf8Path::new("")),
                &stored_answers,
                "node",
                "server",
                "tool",
                &arguments,
                "invocation-1",
            )
            .is_err()
        );
    }

    #[test]
    fn corrupt_or_replayed_continuation_is_refused() {
        let arguments = json!({"q": "x"});
        // Missing question id: corrupt, must not start fresh.
        let (key, descriptor) = pending("node", "server", "tool", arguments.clone(), None);
        let state = state_with(&key, descriptor);
        assert!(
            decide_direct_mcp_continuation(
                (&state, camino::Utf8Path::new("")),
                &BTreeMap::new(),
                "node",
                "server",
                "tool",
                &arguments,
                "invocation-1",
            )
            .is_err()
        );
        // Already resumed for the same question: crash mid-call with an
        // indeterminate remote outcome.
        let (key, descriptor) = pending("node", "server", "tool", arguments.clone(), Some("q-1"));
        let mut state = state_with(&key, descriptor);
        state.mcp_resumed.insert(key.clone(), "q-1".into());
        assert!(
            decide_direct_mcp_continuation(
                (&state, camino::Utf8Path::new("")),
                &answers("q-1"),
                "node",
                "server",
                "tool",
                &arguments,
                "invocation-1",
            )
            .is_err()
        );
        // A stale marker for another question does not block this resume.
        state.mcp_resumed.insert(key.clone(), "q-0".into());
        assert!(matches!(
            decide_direct_mcp_continuation(
                (&state, camino::Utf8Path::new("")),
                &answers("q-1"),
                "node",
                "server",
                "tool",
                &arguments,
                "invocation-1",
            ),
            Ok(DirectResumeLookup::Resume { .. })
        ));
    }

    #[test]
    fn unanswered_continuation_stays_on_the_waiting_path() {
        let arguments = json!({"q": "x"});
        let (key, descriptor) = pending("node", "server", "tool", arguments.clone(), Some("q-1"));
        let state = state_with(&key, descriptor);
        assert_eq!(
            decide_direct_mcp_continuation(
                (&state, camino::Utf8Path::new("")),
                &BTreeMap::new(),
                "node",
                "server",
                "tool",
                &arguments,
                "invocation-1",
            ),
            Ok(DirectResumeLookup::Absent)
        );
    }

    #[test]
    fn continuation_keys_bind_the_full_invocation() {
        let arguments = json!({"q": "x"});
        let local = mcp_continuation_key("node", "server", "tool", &arguments, "invocation-1");
        assert_ne!(
            local,
            mcp_continuation_key("other-node", "server", "tool", &arguments, "invocation-1")
        );
        assert_ne!(
            local,
            mcp_continuation_key("node", "server", "tool", &json!({"q": "y"}), "invocation-1")
        );
        assert_ne!(
            local,
            mcp_continuation_key("node", "other-server", "tool", &arguments, "invocation-1")
        );
    }
}
