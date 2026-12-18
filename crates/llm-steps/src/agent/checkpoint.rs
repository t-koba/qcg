use super::*;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentCheckpoint {
    pub(crate) messages: Vec<ChatMessage>,
    pub(crate) next_turn: usize,
    pub(crate) tokens_total: u64,
    pub(crate) tool_calls_total: usize,
    pub(crate) tool_call_counts: BTreeMap<String, usize>,
    pub(crate) pending_side_effect: Option<ChatToolCall>,
    /// Exact catalog offer for an MCP side effect that may not have been sent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pending_mcp_offer: Option<McpToolOffer>,
    /// Confirmation awaiting user decision for the pending call. Stored so
    /// resume re-emits the same operation instead of regenerating a
    /// different target with the same approval (A06).
    pub(crate) pending_confirm: Option<api::ConfirmSpec>,
    /// Suspended tool call awaiting user input, for MCP input-required
    /// calls and builtin AskUser calls alike. Stored so resume re-issues
    /// the exact call (same call id) instead of regenerating one that
    /// would miss the journaled continuation or change the question
    /// identity (A07, E08).
    pub(crate) pending_mcp_call: Option<McpSuspendedCall>,
    /// Registry of executed model call ids to their canonical identity
    /// hashes (AskUser: minimized args including notes; others: canonical
    /// redacted args). The same call id with the same hash resumes
    /// idempotently; the same call id with a different hash fails closed so
    /// a model replay cannot complete a new question with an old answer
    /// (E08-1, E07a). Only hashes are stored, never args.
    pub(crate) used_calls: BTreeMap<String, String>,
    /// The paths the agent's own tools removed. A file the agent removed
    /// is not an output of the step, and the removal outlives the attempt
    /// that made it, so the set is recorded here rather than only in
    /// memory.
    #[serde(default)]
    pub(crate) removed_files: BTreeSet<String>,
}

// Redacting Debug (E09h): messages and pending calls may carry URLs,
// headers, bodies, and args with secrets. Logs show shapes only: names,
// ids, counts, and truncated (12-char) hash prefixes, never plaintext
// values and never full digests (E09). Serialization is infallible in
// practice; a theoretical failure shows a fixed marker instead of hashing
// empty bytes that would alias distinct failures.
impl std::fmt::Debug for AgentCheckpoint {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use sha2::Digest as _;
        formatter
            .debug_struct("AgentCheckpoint")
            .field("next_turn", &self.next_turn)
            .field("tokens_total", &self.tokens_total)
            .field("tool_calls_total", &self.tool_calls_total)
            .field("tool_call_counts", &self.tool_call_counts)
            .field(
                "pending_side_effect",
                &self.pending_side_effect.as_ref().map(|call| {
                    let digest = serde_json::to_vec(&call.args)
                        .map(|bytes| hex::encode(sha2::Sha256::digest(bytes)))
                        .unwrap_or_else(|_| "SERIALIZE_ERR".to_string());
                    format!(
                        "{}:{}:[args_sha256:{}]",
                        call.name,
                        call.id,
                        &digest[..12.min(digest.len())]
                    )
                }),
            )
            .field(
                "pending_confirm",
                &self.pending_confirm.as_ref().map(|c| &c.id),
            )
            .field("pending_mcp_call", &self.pending_mcp_call)
            .field("used_calls", &format!("[{} calls]", self.used_calls.len()))
            .field("messages", &format!("[{} messages]", self.messages.len()))
            .finish()
    }
}
/// A tool call suspended for user input, identified exactly as the
/// journaled continuation key identifies it. `builtin` marks an AskUser
/// call whose identity must be re-issued verbatim on resume, even before an
/// answer exists, so the question id never depends on LLM regeneration
/// determinism (E08). For builtin calls `content_hash` binds the FULL
/// unredacted minimized bytes (E08 two-field): the journaled `args` carry
/// only the REDACTED display form, while `question_id` derives from
/// `content_hash` so distinct secrets yield distinct ids without journaling
/// secrets. MCP calls leave `content_hash` empty and bind via the
/// continuation store instead.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct McpSuspendedCall {
    pub(crate) name: String,
    pub(crate) id: String,
    pub(crate) args: Value,
    pub(crate) question_id: String,
    // Required, never defaulted: a checkpoint without an explicit builtin
    // flag is corrupt, not silently an MCP call.
    pub(crate) builtin: bool,
    /// FULL content hash for builtin AskUser suspensions (hex of the
    /// unredacted minimized bytes). Empty for MCP suspensions. Required for
    /// builtin resume verification; a builtin suspension without it is
    /// corrupt (E08 two-field).
    #[serde(default)]
    pub(crate) content_hash: String,
}

// Redacting Debug (E09h): suspended args may carry secrets. Shapes only:
// names, ids, presence flags, and a truncated (12-char) args-hash prefix —
// never values, never full digests, never the question id or content hash
// themselves (E09). Serialization is infallible in practice; a theoretical
// failure shows a fixed marker instead of hashing empty bytes.
impl std::fmt::Debug for McpSuspendedCall {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use sha2::Digest as _;
        let digest = serde_json::to_vec(&self.args)
            .map(|bytes| hex::encode(sha2::Sha256::digest(bytes)))
            .unwrap_or_else(|_| "SERIALIZE_ERR".to_string());
        let args_prefix = digest[..12.min(digest.len())].to_string();
        formatter
            .debug_struct("McpSuspendedCall")
            .field("name", &self.name)
            .field("id", &self.id)
            .field("args_sha256", &args_prefix)
            .field("question_id", &"[question]".to_string())
            .field("builtin", &self.builtin)
            .field(
                "content_hash",
                &if self.content_hash.is_empty() {
                    "[none]".to_string()
                } else {
                    "[HASH]".to_string()
                },
            )
            .finish()
    }
}

/// Selects the suspended MCP call to re-issue without an LLM round-trip.
/// Only an answered suspension qualifies: anything else (no checkpoint, no
/// suspension, no answer yet) stays on the model flow so regeneration can
/// never steal another call's continuation.
/// Rejects a checkpoint whose stored approval has no matching operation: a
/// silent fallback to the model flow would let a different call inherit the
/// stored approval (E07).
pub(super) fn validate_agent_checkpoint(
    node_id: &str,
    checkpoint: Option<&AgentCheckpoint>,
) -> Result<(), StepError> {
    if let Some(stored) = checkpoint
        && stored.pending_confirm.is_some()
        && stored.pending_side_effect.is_none()
    {
        return Err(StepError::failed(
            node_id,
            "invalid agent checkpoint: pending confirmation without a pending side effect",
        ));
    }
    // A suspension without a question identity cannot be re-issued
    // verbatim, so the checkpoint is unusable rather than resumable (E07).
    if let Some(stored) = checkpoint
        && let Some(suspended) = stored.pending_mcp_call.as_ref()
        && suspended.question_id.is_empty()
    {
        return Err(StepError::failed(
            node_id,
            "invalid agent checkpoint: suspended call has no question id",
        ));
    }
    // Two pending holds are ambiguous: a side effect plus an MCP
    // suspension cannot both resume first, so refuse instead of picking
    // one silently (E07).
    if let Some(stored) = checkpoint
        && stored.pending_side_effect.is_some()
        && stored.pending_mcp_call.is_some()
    {
        return Err(StepError::failed(
            node_id,
            "invalid agent checkpoint: pending side effect and pending MCP call cannot coexist",
        ));
    }
    Ok(())
}

pub(super) fn checkpoint_has_pending_mcp_call(
    checkpoint: Option<&AgentCheckpoint>,
    declarations: &[ToolDecl],
    required: &[String],
) -> bool {
    checkpoint.is_some_and(|stored| {
        declarations.iter().any(|tool| matches!(tool, ToolDecl::Mcp { name, server, .. } if required.contains(server) && (stored.pending_side_effect.as_ref().is_some_and(|call| call.name == *name) || stored.pending_mcp_call.as_ref().is_some_and(|call| call.name == *name))))
    })
}

pub(super) fn resumed_mcp_call(
    checkpoint: Option<&AgentCheckpoint>,
    answers: &std::collections::BTreeMap<String, Value>,
) -> Option<McpSuspendedCall> {
    let suspended = checkpoint?.pending_mcp_call.clone()?;
    if suspended.builtin {
        return None;
    }
    // Fail closed: only the full question id satisfies a suspension.
    // Legacy bare `node:tool` answers never resume a new question (E08/Q1).
    // NOTE (E08): this is selection only. Entry verification
    // (`verify_resumed_mcp_call`) recomputes the pending continuation key
    // from the stored args and compares the stored `question_id` against
    // the journaled descriptor before resuming, mirroring the builtin
    // content-hash check. A tampered `question_id` with a matching answer
    // key fails closed there, never here.
    let answered = answers.contains_key(&suspended.question_id);
    answered.then_some(suspended)
}

/// Verifies a selected MCP suspension against the journaled continuation
/// store (E08 recompute-and-compare, unlike the bare `contains_key` above).
/// Recomputes the pending key from node, resolved server, alias, call id,
/// and canonical (redacted) args, then requires the journaled descriptor to
/// exist, its `arguments` to equal the canonical recomputation, and its
/// `question_id` to equal the stored suspension's `question_id`. Any
/// mismatch fails closed instead of resuming a foreign continuation.
pub(super) fn verify_resumed_mcp_call(
    node: &NodeDef,
    mcp: &crate::mcp_tools::McpAgentTools,
    journal_state: &engine::RunState,
    answers: &std::collections::BTreeMap<String, Value>,
    suspended: &McpSuspendedCall,
) -> Result<(), StepError> {
    let server = mcp.server_for(&suspended.name).ok_or_else(|| {
        StepError::failed(
            &node.id,
            format!("unknown MCP tool alias `{}`", suspended.name),
        )
    })?;
    let pending_key = crate::tool_events::pending_key_for_agent_mcp(
        &node.id,
        server,
        &suspended.name,
        &suspended.id,
        &suspended.args,
    )?;
    let pending = journal_state.mcp_pending.get(&pending_key).ok_or_else(|| {
        StepError::failed(
            &node.id,
            format!(
                "MCP continuation `{pending_key}` has no journaled descriptor; refusing resume"
            ),
        )
    })?;
    // Recompute-and-compare: stored args must canonicalize to the stored
    // descriptor (single redacted form), and the stored question id must
    // equal the descriptor's question id. A tampered triple fails closed.
    if pending.get("arguments")
        != Some(&crate::tool_events::canonical_mcp_key_args(&suspended.args))
    {
        return Err(StepError::failed(
            &node.id,
            format!("MCP continuation `{pending_key}` holds different arguments; refusing resume"),
        ));
    }
    crate::tool_events::check_resumed_mcp_destinations(&pending_key, pending, &suspended.args)
        .map_err(|message| StepError::failed(&node.id, message))?;
    let descriptor_question = pending
        .get("question_id")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            StepError::failed(
                &node.id,
                format!("MCP continuation `{pending_key}` has no question; refusing resume"),
            )
        })?;
    if descriptor_question != suspended.question_id {
        return Err(StepError::failed(
            &node.id,
            "suspended MCP call question does not match journaled continuation; refusing resume",
        ));
    }
    if !answers.contains_key(&suspended.question_id) {
        return Err(StepError::failed(
            &node.id,
            "suspended MCP call has no answer; refusing resume",
        ));
    }
    Ok(())
}

/// Selects a suspended builtin AskUser call to re-issue verbatim. It is
/// re-issued with or without an answer: without one it simply re-suspends
/// with the identical question identity, and with one the AskUser tool
/// consumes that answer (E08).
///
/// Distinction vs MCP (E08, documented precisely): builtin resumption
/// reissues the SAME call id regardless of answers (the entry always
/// re-issues; the tool then decides suspend-vs-consume based on whether an
/// answer for the FULL question id exists). MCP resumption REQUIRES an
/// answer upfront (`resumed_mcp_call` returns `None` without one) because
/// resuming would re-enter a remote call with side effects. In both cases
/// resend NEVER bypasses answer acceptance (resend != answered): re-issuing
/// without an answer suspends again with the same identity; only an answer
/// for the FULL id completes the question. No retire pass is needed for
/// superseded builtin suspensions, unlike MCP continuations: each turn
/// overwrites the node checkpoint, so a regenerated model call replaces the
/// stored suspension instead of leaking it, and the question id binds the
/// call id so the old answer can never satisfy the new question.
pub(super) fn resumed_builtin_call(
    checkpoint: Option<&AgentCheckpoint>,
) -> Option<McpSuspendedCall> {
    let suspended = checkpoint?.pending_mcp_call.clone()?;
    suspended.builtin.then_some(suspended)
}

pub(super) const ANTHROPIC_CHECKPOINT_STATE: &str = "anthropic_state_ref";

pub(super) fn restore_anthropic_transcript(
    ctx: &StepContext<'_>,
    messages: &mut [ChatMessage],
) -> Result<(), StepError> {
    for message in messages {
        if let Some(digest) = message
            .provider_state
            .as_ref()
            .and_then(|items| items.first())
            .and_then(|item| item[ANTHROPIC_CHECKPOINT_STATE].as_str())
        {
            message.provider_state = Some(serde_json::from_value(engine::read_model_state(
                &ctx.run.metadata,
                digest,
            )?)?);
        }
    }
    Ok(())
}

pub(crate) fn record_agent_checkpoint(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    turn: usize,
    phase: &str,
    checkpoint: &AgentCheckpoint,
    tools: &[ToolDecl],
) -> Result<(), StepError> {
    // Journaled copies never carry plaintext secrets: pending calls and
    // transcript tool calls are redacted, while live execution keeps raw
    // args in memory. The exact execution payload rides in a run-private
    // sidecar (F02) so an approved operation resumes with its original
    // bytes; a redacted journal copy alone still fails closed.
    use crate::agent_runtime::{redact_messages_for_journal, redact_tool_call_for_journal};
    let mut journaled = checkpoint.clone();
    journaled.removed_files = ctx.journal.state().removed_files;
    if let Some(call) = checkpoint.pending_side_effect.as_ref() {
        journaled.pending_side_effect = Some(redact_tool_call_for_journal(tools, call));
        // Non-public continuation (F02): store the full call bound to this
        // invocation. Failures to store fail the checkpoint so a redacted
        // journal without a restorable payload is never written as if it
        // were resumable.
        let operation_id = engine::operation_id_for(&ctx.run.run_id, &node.id, &call.id);
        let payload = serde_json::json!({
            "id": call.id,
            "name": call.name,
            "args": call.args,
        });
        // The sidecar write is load-bearing, not best-effort: a journaled
        // redacted checkpoint without its restorable payload would only
        // fail later at resume time with a confusing refusal. Failing the
        // checkpoint here keeps the cause (sync/permission) diagnosable
        // and the run fail-closed at suspension instead (F02).
        // Recovery can re-checkpoint a redacted MCP journal copy when its
        // sidecar is missing or invalid. Never promote those placeholders
        // into an original-payload sidecar. Execution refuses them before
        // starting an operation, but may still resend a verified success.
        let unresolved_mcp = tools
            .iter()
            .any(|tool| matches!(tool, ToolDecl::Mcp { name, .. } if name == &call.name))
            && engine::contains_redaction_marker(&call.args.to_string());
        if !unresolved_mcp {
            ctx.run
                .store_pending_tool_payload(node, &operation_id, &payload)?;
        }
    }
    if let Some(suspended) = checkpoint.pending_mcp_call.as_ref() {
        // E08-4 exact journaling rule. Builtin AskUser suspensions keep
        // verbatim ONLY the minimized form (`question`, `options`,
        // `fields`, credential-redacted): those three fields are what
        // resume functionally requires (re-display the question, rebuild
        // the validation form, recompute the identical question identity).
        // Every other free-text/PII field is dropped at suspension time in
        // the `waiting_for_user` branch above, so it never reaches this
        // journal copy. MCP suspensions keep the canonical redacted args
        // (byte-identical to `canonical_mcp_key_args`, which the
        // continuation lookup recomputes), never plaintext secrets.
        if suspended.builtin {
            let mut minimized = suspended.clone();
            minimized.args = crate::agent_runtime::minimized_builtin_args(&suspended.args);
            journaled.pending_mcp_call = Some(minimized);
        } else {
            let mut redacted = suspended.clone();
            redacted.args = crate::tool_events::canonical_mcp_key_args(&suspended.args);
            journaled.pending_mcp_call = Some(redacted);
        }
    }
    journaled.messages = redact_messages_for_journal(tools, &checkpoint.messages);
    for message in journaled
        .messages
        .iter_mut()
        .filter(|message| message.has_anthropic_state())
    {
        let state = json!(message.provider_state.take());
        let digest = engine::write_model_state(&ctx.run.metadata, &state)?;
        message.provider_state = Some(vec![json!({ANTHROPIC_CHECKPOINT_STATE: digest})]);
    }
    ctx.journal
        .event(
            "agent_checkpoint",
            json!({
                "node": node.id,
                "turn": turn,
                "phase": phase,
                "checkpoint": journaled,
            }),
        )
        .step_err(&node.id)
}
