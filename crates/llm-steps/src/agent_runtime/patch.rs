use super::*;

/// Converts a tool call's `edits` array into the mechanism's raw edits.
///
/// A call shape the model got wrong is reported with a code and a detail,
/// so the agent can correct the call instead of failing the node.
pub(super) fn raw_patch_edits(
    edits: &[Value],
) -> Result<Vec<files::RawPatchEdit>, (&'static str, String)> {
    let mut raw = Vec::with_capacity(edits.len());
    for edit in edits {
        let Some(object) = edit.as_object() else {
            return Err(("edit_invalid", "fs.patch edit must be an object".into()));
        };
        let Some(op) = object.get("op").and_then(Value::as_str) else {
            return Err(("op_missing", "fs.patch edit requires op".into()));
        };
        if !matches!(op, "replace" | "append" | "prepend") {
            return Err((
                "op_invalid",
                "fs.patch edit op must be replace, append, or prepend".into(),
            ));
        }
        let Some(anchor) = object.get("anchor").and_then(Value::as_str) else {
            return Err(("anchor_missing", "fs.patch edit requires anchor".into()));
        };
        let Some(lines) = object.get("lines").and_then(Value::as_array) else {
            return Err(("lines_missing", "fs.patch edit requires lines".into()));
        };
        let mut text = Vec::with_capacity(lines.len());
        for line in lines {
            let Some(line) = line.as_str() else {
                return Err((
                    "lines_invalid",
                    "fs.patch edit lines must be strings".into(),
                ));
            };
            text.push(line.to_string());
        }
        raw.push(files::RawPatchEdit {
            op: op.to_string(),
            anchor: anchor.to_string(),
            lines: text,
        });
    }
    Ok(raw)
}

/// The tool result the model reads for its own mistake in a patch call.
///
/// The call's pending payload is released with it: the operation never
/// started, and a retrying agent must not accumulate one unredacted
/// sidecar per attempt.
fn agent_fs_patch_rejection_result(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    call_id: &str,
    value: Value,
) -> AgentToolOutcome {
    ctx.run
        .clear_pending_tool_payload(&engine::operation_id_for(
            &ctx.run.run_id,
            &node.id,
            call_id,
        ));
    AgentToolOutcome::Result(value)
}

/// The tool result the model reads when its own patch call has the wrong
/// shape.
fn patch_call_rejection(path: &str, code: &str, detail: &str) -> Value {
    json!({
        "file": path,
        "ok": false,
        "error": code,
        "detail": detail,
    })
}

/// The tool result the model reads when its own `fs.patch` edit cannot be
/// applied as sent.
///
/// A malformed anchor, an anchor that names a missing line, a stale anchor,
/// a file that changed under the model, an empty edit list, and two edits on
/// one line are the model's own mistakes: the agent can correct them by
/// re-reading the file, so they come back as tool results instead of
/// failing the node. Limit violations stay fatal, because no correction
/// satisfies them.
pub(super) fn agent_fs_patch_rejection(
    path: &str,
    error: &files::AnchoredPatchError,
) -> Option<Value> {
    match error {
        files::AnchoredPatchError::AnchorStale {
            anchor,
            remaps,
            current_base,
        } => Some(json!({
            "file": path,
            "ok": false,
            "error": "anchor_stale",
            "stale_anchor": anchor,
            "current_base_sha256": current_base,
            "remaps": remaps.iter().map(|remap| json!({
                "stale_anchor": remap.stale_anchor,
                "current_anchor": remap.current_anchor,
            })).collect::<Vec<_>>(),
        })),
        files::AnchoredPatchError::BaseMismatch { expected, actual } => Some(json!({
            "file": path,
            "ok": false,
            "error": "base_mismatch",
            "expected_base_sha256": expected,
            "current_base_sha256": actual,
        })),
        files::AnchoredPatchError::AnchorInvalid { anchor } => Some(json!({
            "file": path,
            "ok": false,
            "error": "anchor_invalid",
            "invalid_anchor": anchor,
        })),
        files::AnchoredPatchError::AnchorNotFound { anchor } => Some(json!({
            "file": path,
            "ok": false,
            "error": "anchor_not_found",
            "missing_anchor": anchor,
        })),
        files::AnchoredPatchError::EmptyEdits => Some(json!({
            "file": path,
            "ok": false,
            "error": "empty_edits",
        })),
        files::AnchoredPatchError::OverlappingEdits { line_no } => Some(json!({
            "file": path,
            "ok": false,
            "error": "overlapping_edits",
            "line_no": line_no,
        })),
        _ => None,
    }
}

/// Recomputes the approval digest for a pending call (F02). Returns `None`
/// for tool kinds without a content-bound digest reconstructible here
/// (command tools bind through gateway-built plans); those keep the
/// redacted-equality check above, which still requires the private sidecar
/// to match the journaled operation exactly.
pub(super) fn pending_call_digest(
    tools: &[ToolDecl],
    node: &NodeDef,
    run_id: &str,
    call: &llm::ChatToolCall,
) -> Option<String> {
    let tool = tools.iter().find(|tool| tool.name() == call.name)?;
    match tool {
        ToolDecl::FsWrite { path_prefix, .. } => {
            let path = call.args.get("path")?.as_str()?;
            let content = call.args.get("content")?.as_str()?;
            let details = Some(json!({
                "path_prefix": path_prefix,
                "content_sha256": engine::salted_binding_digest(
                    "fswrite-content-v1",
                    run_id,
                    content.as_bytes()
                ),
            }));
            engine::RunContext::operation_digest(path, &details).ok()
        }
        ToolDecl::FsPatch { path_prefix, .. } => {
            let path = call.args.get("path")?.as_str()?;
            let base = call.args.get("expected_base_sha256")?.as_str()?;
            let raw = raw_patch_edits(call.args.get("edits")?.as_array()?).ok()?;
            let canonical = canonical_patch_edits(&raw);
            let bytes = serde_json::to_vec(&canonical).ok()?;
            let details = Some(json!({
                "path_prefix": path_prefix,
                "expected_base_sha256": base,
                "edits_sha256": engine::salted_binding_digest(
                    "fspatch-edits-v1",
                    run_id,
                    &bytes
                ),
            }));
            engine::RunContext::operation_digest(path, &details).ok()
        }
        ToolDecl::Http { .. } => {
            let method = call
                .args
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or("GET")
                .to_ascii_uppercase();
            let url = call.args.get("url")?.as_str()?;
            let mut headers = BTreeMap::new();
            if let Some(object) = call.args.get("headers").and_then(Value::as_object) {
                for (key, value) in object {
                    headers.insert(key.clone(), value.as_str()?.to_string());
                }
            }
            let body = call.args.get("body").and_then(Value::as_str);
            let sensitive =
                agent_sensitive_query(&node.id, url, call.args.get("sensitive_query")).ok()?;
            let journal_url = policy::redact_all_query_values(
                &engine::redact_query_parameters(url, &sensitive).ok()?,
            );
            let details = http_details_with_url(
                &method,
                &headers,
                body.map(str::as_bytes),
                &sensitive,
                run_id,
                url,
            );
            engine::RunContext::operation_digest(&journal_url, &details).ok()
        }
        ToolDecl::Mcp { server, tool, .. } => {
            // Same target/details shape as the MCP approval site, so a
            // swapped payload recomputes a different digest and fails the
            // confirm binding below instead of riding it.
            let target = format!("{server}/{tool}");
            let details = Some(crate::mcp_forms::mcp_argument_summary(&call.args).ok()?);
            engine::RunContext::operation_digest(&target, &details).ok()
        }
        _ => None,
    }
}

/// The patch inputs of one fs.patch call.
pub(crate) struct PatchInputs {
    pub(crate) edits: Vec<files::PatchEdit>,
    pub(crate) limits: files::PatchLimits,
}

/// Restores a guard-replayed output; missing produced files must fail the pin step.
pub(super) fn record_replayed_write(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    path: &str,
    writes: &mut AgentWrites,
) -> Result<(), StepError> {
    let target = ctx
        .run
        .fs
        .resolve_write(path)
        .map_err(|error| StepError::from_gateway(&node.id, error))?;
    let file_key = agent_output_file_key(ctx, node, &target)?;
    writes.record_replay(&file_key, target);
    Ok(())
}

pub(crate) async fn execute_agent_fs_write(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    path: &str,
    content: &str,
    operation_id: &str,
    writes: &mut AgentWrites,
) -> Result<AgentToolOutcome, StepError> {
    let target = ctx
        .run
        .fs
        .resolve_write(path)
        .map_err(|error| StepError::from_gateway(&node.id, error))?;
    let file_key = agent_output_file_key(ctx, node, &target)?;
    ctx.run
        .fs
        .write_file_atomic(&target, content.as_bytes())
        .await
        .map_err(|error| ctx.side_effecting_gateway_error(node, operation_id, error))?;
    writes.record_write(&file_key, target.clone());
    record_agent_file_changes(ctx, node, &[], std::slice::from_ref(&file_key))?;
    let value = json!({ "file": path });
    ctx.run
        .finish_external_operation(ctx.journal, node, operation_id, Some(value.clone()))?;
    // Settlement cleanup (F02): the pending payload is no longer
    // needed once the operation finished.
    ctx.run.clear_pending_tool_payload(operation_id);
    Ok(AgentToolOutcome::Result(value))
}

/// Applies policy-checked patches, settles operations, and preserves typed, correctable anchor/base errors.
pub(crate) async fn execute_agent_fs_patch(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    path: &str,
    expected_base: &str,
    inputs: PatchInputs,
    operation_id: &str,
    writes: &mut AgentWrites,
) -> Result<AgentToolOutcome, StepError> {
    let target = ctx
        .run
        .fs
        .resolve_write(path)
        .map_err(|error| StepError::from_gateway(&node.id, error))?;
    let file_key = agent_output_file_key(ctx, node, &target)?;
    match ctx
        .run
        .fs
        .apply_anchored_patch(&target, Some(expected_base), inputs.edits, inputs.limits)
        .await
    {
        Ok(outcome) => {
            let value = json!({
                "file": path,
                "applied": outcome.applied,
                "base_sha256": outcome.new_base_sha256,
            });
            writes.record_write(&file_key, target.clone());
            record_agent_file_changes(ctx, node, &[], std::slice::from_ref(&file_key))?;
            ctx.run.finish_external_operation(
                ctx.journal,
                node,
                operation_id,
                Some(value.clone()),
            )?;
            ctx.run.clear_pending_tool_payload(operation_id);
            Ok(AgentToolOutcome::Result(value))
        }
        Err(error) => {
            if !matches!(error, engine::GatewayError::Canceled) {
                ctx.run.finish_external_operation_with_warn(
                    ctx.journal,
                    node,
                    operation_id,
                    engine::OperationOutcome::gateway_error(&error, false),
                );
            }
            // Mechanism errors stay typed through the gateway; translate the
            // failures the model can correct into model-readable tool
            // results instead of failing the node.
            if let engine::GatewayError::AnchoredPatch(error) = &error
                && let Some(value) = agent_fs_patch_rejection(path, error)
            {
                // The operation is settled above; the payload it was given
                // must go with it, so a retrying agent does not accumulate
                // one unredacted sidecar per attempt.
                ctx.run.clear_pending_tool_payload(operation_id);
                return Ok(AgentToolOutcome::Result(value));
            }
            Err(StepError::from_gateway(&node.id, error))
        }
    }
}

pub(super) async fn execute_agent_fs_patch_call(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    name: &str,
    call_id: &str,
    args: &Value,
    path_prefix: &str,
    writes: &mut AgentWrites,
) -> Result<AgentToolOutcome, StepError> {
    let path = args
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| StepError::failed(&node.id, "fs.patch tool requires path"))?;
    let expected_base = args
        .get("expected_base_sha256")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            StepError::failed(&node.id, "fs.patch tool requires expected_base_sha256")
        })?;
    let raw_edits = args
        .get("edits")
        .and_then(Value::as_array)
        .ok_or_else(|| StepError::failed(&node.id, "fs.patch tool requires edits"))?;
    ensure_path_within_prefix(node, name, path, path_prefix)?;
    let salt = ctx.run.run_id.clone();
    // The model's own call shape is checked first: a call the agent
    // can correct comes back to it instead of failing the node, and
    // it never reaches the approval.
    let raw_edits = match raw_patch_edits(raw_edits) {
        Ok(raw) => raw,
        Err((code, detail)) => {
            return Ok(agent_fs_patch_rejection_result(
                ctx,
                node,
                call_id,
                patch_call_rejection(path, code, &detail),
            ));
        }
    };
    // The anchor's format and the edit list are the model's own mistakes
    // too, so they are checked here rather than after the confirmation.
    let edits = match files::parse_edits(&raw_edits) {
        Ok(edits) => edits,
        Err(error) => {
            return Ok(agent_fs_patch_rejection_result(
                ctx,
                node,
                call_id,
                agent_fs_patch_rejection(path, &error).unwrap_or_else(
                    || json!({ "file": path, "ok": false, "error": "patch_rejected" }),
                ),
            ));
        }
    };
    // The limits are static contract facts and the call's own size is known
    // here, so a call that cannot apply never spends the confirmation.
    let limits = resolve_patch_limits(ctx, node)?;
    files::check_patch_limits(&edits, &limits)
        .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
    let canonical = canonical_patch_edits(&raw_edits);
    let canonical_bytes = serde_json::to_vec(&canonical).map_err(|error| {
        StepError::failed(
            &node.id,
            format!("fs.patch edits are not serializable: {error}"),
        )
    })?;
    let details = Some(json!({
        "path_prefix": path_prefix,
        "expected_base_sha256": expected_base,
        "edits_sha256": engine::salted_binding_digest(
            "fspatch-edits-v1",
            &salt,
            &canonical_bytes
        ),
    }));
    if args_contain_redaction_marker(args) {
        let operation_id = engine::operation_id_for(&ctx.run.run_id, &node.id, call_id);
        let state = ctx.journal.state();
        let record = state.operation_records.get(&operation_id).cloned();
        if let Some(result) = redacted_success_resend(record.as_ref()) {
            record_replayed_write(ctx, node, path, writes)?;
            return Ok(AgentToolOutcome::Result(result));
        }
        let had_record = record.is_some();
        match ctx.run.guard_external_operation(
            ctx.journal,
            node,
            "fs.patch",
            path,
            &details,
            call_id,
        )? {
            engine::GuardDecision::Resend { result, .. } => {
                record_replayed_write(ctx, node, path, writes)?;
                return Ok(AgentToolOutcome::Result(result));
            }
            engine::GuardDecision::Proceed { operation_id } => {
                if !had_record {
                    ctx.run.finish_external_operation_with_warn(
                            ctx.journal,
                            node,
                            &operation_id,
                            engine::OperationOutcome::Indeterminate {
                                reason: format!(
                                    "operation `{operation_id}` holds redacted patch content; refusing to re-execute without the original bytes"
                                ),
                            },
                        );
                    return Err(StepError::Refused {
                        node: node.id.clone(),
                        message: format!(
                            "operation `{operation_id}` holds redacted patch content; refusing to re-execute without the original bytes"
                        ),
                    });
                }
            }
        }
        let operation_id = engine::operation_id_for(&ctx.run.run_id, &node.id, call_id);
        ctx.run.finish_external_operation_with_warn(
                ctx.journal,
                node,
                &operation_id,
                engine::OperationOutcome::Indeterminate {
                    reason: format!(
                        "operation `{operation_id}` holds redacted patch content; refusing to re-execute without the original bytes"
                    ),
                },
            );
        return Err(StepError::Refused {
            node: node.id.clone(),
            message: format!(
                "operation `{operation_id}` holds redacted patch content; refusing to re-execute without the original bytes"
            ),
        });
    }
    if let Some(confirm) = ctx.run.require_side_effect(
        ctx.journal,
        node,
        "fs.patch",
        path,
        details.clone(),
        call_id,
    )? {
        return Ok(AgentToolOutcome::NeedsConfirm(confirm));
    }
    let operation_id = match ctx.run.guard_external_operation(
        ctx.journal,
        node,
        "fs.patch",
        path,
        &details,
        call_id,
    )? {
        engine::GuardDecision::Proceed { operation_id } => operation_id,
        engine::GuardDecision::Resend { result, .. } => {
            record_replayed_write(ctx, node, path, writes)?;
            return Ok(AgentToolOutcome::Result(result));
        }
    };
    return execute_agent_fs_patch(
        ctx,
        node,
        path,
        expected_base,
        PatchInputs { edits, limits },
        &operation_id,
        writes,
    )
    .await;
}
