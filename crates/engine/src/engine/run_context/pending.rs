use super::*;
use crate::{OperationRecord, OperationStatus, RunState};
use sha2::{Digest, Sha256};

impl RunContext {
    /// Stores the exact pending tool payload in a run-private sidecar
    /// (F02). The public journal keeps only the redacted copy; this file
    /// holds the full bytes so an approved operation resumes with the
    /// original content after a restart or in-process HITL. Owner-only
    /// (0600), fsynced, never exposed via journal/SSE APIs.
    pub fn store_pending_tool_payload(
        &self,
        node: &NodeDef,
        operation_id: &str,
        payload: &Value,
    ) -> Result<(), StepError> {
        if let Some(mut value) = self.pending_payload(node, operation_id)?
            && let Some(task) = decode_task_entry(&value).map_err(|_| invalid_task(node))?
        {
            if !task.matches_payload(payload) {
                return Err(invalid_task(node));
            }
            value["payload"] = payload.clone();
            return self.write_pending_payload(node, operation_id, &value);
        }
        self.write_pending_payload(node, operation_id, payload)
    }

    fn write_pending_payload(
        &self,
        node: &NodeDef,
        operation_id: &str,
        payload: &Value,
    ) -> Result<(), StepError> {
        let dir = self.metadata.join("pending-payloads");
        std::fs::create_dir_all(dir.as_std_path()).map_err(|error| {
            StepError::failed(
                &node.id,
                format!(
                    "operation `{operation_id}` pending payload dir cannot be created: {error}"
                ),
            )
        })?;
        let name = pending_payload_name(operation_id);
        let path = dir.join(&name);
        let bytes = serde_json::to_vec(payload).map_err(|error| {
            StepError::failed(
                &node.id,
                format!("operation `{operation_id}` pending payload is not serializable: {error}"),
            )
        })?;
        if bytes.len() > PENDING_PAYLOAD_MAX_BYTES {
            return Err(StepError::Refused {
                node: node.id.clone(),
                message: format!(
                    "operation `{operation_id}` pending payload is {} bytes, exceeding the {PENDING_PAYLOAD_MAX_BYTES}-byte sidecar bound",
                    bytes.len()
                ),
            });
        }
        // Same shared sidecar policy as every other run metadata file.
        files::write_sidecar_atomic(&path, &bytes).map_err(|error| {
            StepError::failed(
                &node.id,
                format!("operation `{operation_id}` pending payload cannot be published: {error}"),
            )
        })?;
        Ok(())
    }

    /// Loads a stored pending payload. Returns `None` when absent (no
    /// payload was stored); corrupt files fail closed as refusals so a
    /// damaged continuation never executes unknown bytes.
    pub fn load_pending_tool_payload(
        &self,
        node: &NodeDef,
        operation_id: &str,
    ) -> Result<Option<Value>, StepError> {
        let Some(mut value) = self.pending_payload(node, operation_id)? else {
            return Ok(None);
        };
        if decode_task_entry(&value)
            .map_err(|_| invalid_task(node))?
            .is_some()
        {
            return Ok(value
                .as_object_mut()
                .and_then(|object| object.remove("payload"))
                .filter(|value| !value.is_null()));
        }
        Ok(Some(value))
    }

    fn pending_payload(
        &self,
        node: &NodeDef,
        operation_id: &str,
    ) -> Result<Option<Value>, StepError> {
        read_pending_payload(&self.metadata, operation_id).map_err(|_| StepError::Refused {
            node: node.id.clone(),
            message: format!("operation `{operation_id}` pending payload is corrupt or unreadable; manual recovery required"),
        })
    }

    /// Removes a pending payload after the operation settles (success,
    /// clean error, or explicit refusal). Cleanup never fails the run, so a
    /// failure is reported through the log instead of being swallowed
    /// silently; a planted symlink is refused rather than followed.
    pub fn clear_pending_tool_payload(&self, operation_id: &str) {
        let path = self
            .metadata
            .join("pending-payloads")
            .join(pending_payload_name(operation_id));
        if let Err(error) = files::remove_reporting(&path) {
            tracing::warn!(
                diagnostic_code = "pending_payload_cleanup_failed",
                operation = "remove_pending_payload",
                path = %policy::sanitize_diagnostic_value(path.as_str()),
                failure_kind = crate::engine::io_failure_kind(error.kind()),
                os_code = ?error.raw_os_error(),
                cause = %error,
                "pending payload cleanup failed"
            );
        }
    }
}

pub(crate) fn prune_pending_payloads(metadata: &camino::Utf8Path) {
    let dir = metadata.join("pending-payloads");
    match std::fs::remove_dir_all(&dir) {
        Ok(()) => {
            if let Err(error) = crate::journal::sync_parent_dir(&dir) {
                tracing::warn!(
                    diagnostic_code = "pending_payload_directory_sync_failed",
                    operation = "sync_pending_payload_parent",
                    path = %policy::sanitize_diagnostic_value(dir.as_str()),
                    failure_kind = error.failure_kind(),
                    os_code = ?error.os_code(),
                    "pending payload directory sync failed"
                );
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => tracing::warn!(
            diagnostic_code = "pending_payload_cleanup_failed",
            operation = "prune_pending_payloads",
            path = %policy::sanitize_diagnostic_value(dir.as_str()),
            failure_kind = crate::engine::io_failure_kind(error.kind()),
            os_code = ?error.raw_os_error(),
            cause = %error,
            "pending payload cleanup failed"
        ),
    }
}

fn pending_payload_name(operation_id: &str) -> String {
    format!(
        "{}.json",
        hex::encode(Sha256::digest(operation_id.as_bytes()))
    )
}

/// Resolved tool identity; a direct call has no model alias.
#[derive(serde::Serialize)]
pub struct McpTaskBinding<'a> {
    pub node: &'a str,
    pub server: &'a str,
    pub tool: &'a str,
    pub alias: Option<&'a str>,
    pub invocation: &'a str,
}

pub struct PendingMcpTask {
    pub handle: mcp::McpTaskHandle,
    pub arguments: Value,
    pub output_schema: Option<Value>,
    /// Latest private request snapshot shown to the user for this task.
    pub input_requests: Option<std::collections::BTreeMap<String, Value>>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskEntry {
    operation_id: String,
    operation_digest: String,
    binding: Value,
    arguments: Value,
    handle: mcp::McpTaskHandle,
    output_schema: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_requests: Option<std::collections::BTreeMap<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_question_id: Option<String>,
}

const TASK_ENTRY: &str = "_qcg_pending_mcp_task";
const INVALID_TASK: &str = "MCP task sidecar is missing, corrupt, or bound to a different operation; refusing to repeat the tool call";
const TASK_PERSISTENCE_FAILED: &str =
    "MCP task continuation could not be durably stored; refusing to repeat the tool call";

fn invalid_task(node: &NodeDef) -> StepError {
    StepError::Refused {
        node: node.id.clone(),
        message: INVALID_TASK.into(),
    }
}

fn task_persistence_failed(node: &NodeDef) -> StepError {
    StepError::Refused {
        node: node.id.clone(),
        message: TASK_PERSISTENCE_FAILED.into(),
    }
}

fn decode_task_entry(value: &Value) -> Result<Option<TaskEntry>, ()> {
    let Some(entry) = value.get(TASK_ENTRY) else {
        return Ok(None);
    };
    let bytes = serde_json::to_vec(entry).map_err(|_| ())?;
    if value.get("sha256").and_then(Value::as_str) != Some(&hex::encode(Sha256::digest(bytes))) {
        return Err(());
    }
    let task: TaskEntry = serde_json::from_value(entry.clone()).map_err(|_| ())?;
    if task.handle.task_id().is_empty()
        || serde_json::to_value(&task).map_err(|_| ())? != *entry
        || value
            .get("payload")
            .is_none_or(|payload| !task.matches_payload(payload))
    {
        return Err(());
    }
    Ok(Some(task))
}

fn read_pending_payload(
    metadata: &camino::Utf8Path,
    operation_id: &str,
) -> std::io::Result<Option<Value>> {
    let path = metadata
        .join("pending-payloads")
        .join(pending_payload_name(operation_id));
    match files::read_nofollow_bounded(&path, Some(PENDING_PAYLOAD_MAX_BYTES)) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(std::io::Error::from),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

impl TaskEntry {
    fn matches_payload(&self, payload: &Value) -> bool {
        payload.is_null()
            || (self.binding.get("alias").and_then(Value::as_str).is_some()
                && payload.get("name") == self.binding.get("alias")
                && payload.get("id") == self.binding.get("invocation")
                && payload.get("args") == Some(&self.arguments))
    }

    fn matches_record(&self, id: &str, record: &OperationRecord) -> bool {
        self.operation_id == id
            && self.operation_digest == record.digest
            && self.binding.get("invocation").and_then(Value::as_str) == Some(&record.invocation)
    }
}

fn task_input_question_matches(task: &TaskEntry, state: &RunState, operation_id: &str) -> bool {
    let mut pending_entries = state.mcp_pending.values().filter(|pending| {
        pending.get("operation_id").and_then(Value::as_str) == Some(operation_id)
            && pending.get("task").and_then(Value::as_bool) == Some(true)
    });
    let Some(descriptor) = pending_entries.next() else {
        return task.input_question_id.is_none()
            && task
                .input_requests
                .as_ref()
                .is_none_or(|requests| requests.is_empty());
    };
    if pending_entries.next().is_some() {
        return false;
    }
    let Some(question_id) = task.input_question_id.as_deref() else {
        return task
            .input_requests
            .as_ref()
            .is_some_and(|requests| requests.is_empty());
    };
    crate::is_private_mcp_question_id(question_id)
        && descriptor.get("question_id").and_then(Value::as_str) == Some(question_id)
        && task.input_requests.is_some()
}

pub(crate) fn resumable_mcp_task(
    metadata: &camino::Utf8Path,
    state: &RunState,
    id: &str,
    record: &OperationRecord,
) -> bool {
    recover_mcp_task(metadata, state, id, record).is_some()
}

fn recover_mcp_task(
    metadata: &camino::Utf8Path,
    state: &RunState,
    id: &str,
    record: &OperationRecord,
) -> Option<TaskEntry> {
    let value = read_pending_payload(metadata, id).ok()??;
    let task = decode_task_entry(&value).ok()??;
    if !record.mcp_task
        || !task.matches_record(id, record)
        || record.status != OperationStatus::Started
        || record.on_indeterminate != contract::RetryOnIndeterminate::Fail
    {
        return None;
    }
    let node = task.binding.get("node").and_then(Value::as_str)?;
    if !task_input_question_matches(&task, state, id) {
        return None;
    }
    let pending = state
        .mcp_pending
        .iter()
        .find(|(_, pending)| pending.get("operation_id").and_then(Value::as_str) == Some(id));
    if let Some((key, pending)) = pending {
        let question_id = pending.get("question_id").and_then(Value::as_str)?;
        let waiting = state
            .pending_interactions
            .values()
            .chain(state.pending.iter())
            .any(|interaction| {
                matches!(interaction, crate::Interaction::Question { question } if question.id == question_id)
            });
        let url_consent = pending.get("url_consent").and_then(Value::as_bool) == Some(true);
        let pinned_url = pending.get(crate::mcp_url_pending::PIN).is_some();
        let private_url_valid = if pinned_url {
            crate::mcp_url_pending::validate_task_private_pending(
                metadata,
                state,
                key,
                pending,
                question_id,
            )
        } else {
            !url_consent
        };
        let answered = if url_consent {
            state.mcp_url_answers.contains_key(question_id)
        } else {
            state.answers.contains_key(question_id)
        };
        if pending.get("task").and_then(Value::as_bool) != Some(true)
            || pending.get("node").and_then(Value::as_str) != Some(node)
            || pending.get("call_id").and_then(Value::as_str) != Some(&record.invocation)
            || pending.get("arguments")
                != Some(&crate::redact_mcp_args_for_journal(&task.arguments))
            || !(waiting || answered)
            || !private_url_valid
            || state.mcp_resumed.get(key).map(String::as_str) == Some(question_id)
        {
            return None;
        }
    }
    let Some(alias) = task.binding.get("alias").and_then(Value::as_str) else {
        // Direct calls reconstruct their invocation from the durable node
        // execution identity and do not need an agent checkpoint.
        return Some(task);
    };
    let checkpoint = state
        .checkpoints
        .get(&model::NodePath::root(node))
        .and_then(Value::as_object);
    let matches_call = |call: Option<&Value>| {
        call.is_some_and(|call| {
            call.get("id").and_then(Value::as_str) == Some(&record.invocation)
                && call.get("name").and_then(Value::as_str) == Some(alias)
        })
    };
    // Before the task asks for input, the checkpoint still carries the
    // in-flight side effect. During HITL suspension it carries the dedicated
    // MCP call. Either binds this task to the same agent invocation.
    checkpoint
        .is_some_and(|checkpoint| {
            matches_call(checkpoint.get("pending_side_effect"))
                || matches_call(checkpoint.get("pending_mcp_call"))
        })
        .then_some(task)
}

/// Private, one-shot cleanup capability for the current MCP question. It
/// contains no tool arguments or answer and cannot resume the invocation.
pub struct PausedMcpTask {
    server: String,
    handle: mcp::McpTaskHandle,
}

impl PausedMcpTask {
    pub async fn cancel(self, runtime: &mcp::McpRuntime, permissions: &contract::Permissions) {
        let access = mcp::McpAccess {
            network_hosts: permissions.network.iter().cloned().collect(),
            commands: Vec::new(),
            workspace: std::path::PathBuf::new(),
            host_cgroup: None,
            effects: None,
        };
        runtime
            .cancel_paused_task(&self.server, &access, &self.handle)
            .await;
    }
}

impl RunState {
    /// Read under the execution lease before writing the terminal event.
    /// Only the writer that commits Canceled may use the returned capability.
    pub fn paused_mcp_task(&self, metadata: &camino::Utf8Path) -> Option<PausedMcpTask> {
        if self.terminal.is_some() {
            return None;
        }
        let Some(crate::Interaction::Question { question }) = &self.pending else {
            return None;
        };
        let mut pending = self.mcp_pending.values().filter(|pending| {
            pending.get("question_id").and_then(Value::as_str) == Some(&question.id)
        });
        let descriptor = pending.next()?;
        if pending.next().is_some() || descriptor.get("task").and_then(Value::as_bool) != Some(true)
        {
            return None;
        }
        let id = descriptor.get("operation_id")?.as_str()?;
        let record = self.operation_records.get(id)?;
        let task = recover_mcp_task(metadata, self, id, record)?;
        let node = task.binding.get("node")?.as_str()?;
        let server = descriptor.get("server")?.as_str()?;
        let alias = task.binding.get("alias").and_then(Value::as_str);
        if id != crate::operation_id_for(self.run_id.as_deref()?, node, &record.invocation)
            || task.input_question_id.as_deref() != Some(&question.id)
            || task.binding.get("server").and_then(Value::as_str) != Some(server)
            || descriptor.get("alias").and_then(Value::as_str) != alias
            || (alias.is_none() && task.binding.get("tool") != descriptor.get("tool"))
        {
            return None;
        }
        Some(PausedMcpTask {
            server: server.to_owned(),
            handle: task.handle,
        })
    }
}

impl RunContext {
    pub fn load_pending_mcp_task(
        &self,
        journal: &JournalWriter,
        node: &NodeDef,
        binding: &McpTaskBinding<'_>,
        arguments: &Value,
    ) -> Result<Option<PendingMcpTask>, StepError> {
        let operation_id = crate::operation_id_for(&self.run_id, &node.id, binding.invocation);
        let Some(value) = self.pending_payload(node, &operation_id)? else {
            return Ok(None);
        };
        let Some(task) = decode_task_entry(&value).map_err(|_| invalid_task(node))? else {
            return Ok(None);
        };
        let state = journal.state();
        let record = state
            .operation_records
            .get(&operation_id)
            .ok_or_else(|| invalid_task(node))?;
        if !task.matches_record(&operation_id, record)
            || task.binding != json!(binding)
            || (task.arguments != *arguments
                && !(binding.alias.is_some()
                    && crate::contains_redaction_marker(&arguments.to_string())
                    && crate::redact_mcp_args_for_journal(&task.arguments) == *arguments))
        {
            return Err(invalid_task(node));
        }
        if record.status != OperationStatus::Started {
            // The operation settled before an interruption in cleanup.
            self.clear_pending_tool_payload(&operation_id);
            return Ok(None);
        }
        if !task_input_question_matches(&task, &state, &operation_id) {
            return Err(invalid_task(node));
        }
        Ok(Some(PendingMcpTask {
            handle: task.handle,
            arguments: task.arguments,
            output_schema: task.output_schema,
            input_requests: task.input_requests,
        }))
    }

    pub fn store_pending_mcp_task(
        &self,
        journal: &JournalWriter,
        node: &NodeDef,
        binding: &McpTaskBinding<'_>,
        task: PendingMcpTask,
    ) -> Result<mcp::McpTaskHandle, StepError> {
        let operation_id = crate::operation_id_for(&self.run_id, &node.id, binding.invocation);
        let state = journal.state();
        let record = state
            .operation_records
            .get(&operation_id)
            .filter(|record| {
                record.status == OperationStatus::Started && record.invocation == binding.invocation
            })
            .ok_or_else(|| invalid_task(node))?;
        let payload = self.pending_payload(node, &operation_id)?;
        if payload
            .as_ref()
            .is_some_and(|value| value.get(TASK_ENTRY).is_some())
            || task.handle.task_id().is_empty()
        {
            return Err(invalid_task(node));
        }
        let handle = task.handle.clone();
        let entry = TaskEntry {
            operation_id: operation_id.clone(),
            operation_digest: record.digest.clone(),
            binding: json!(binding),
            arguments: task.arguments,
            handle: task.handle,
            output_schema: task.output_schema,
            input_requests: None,
            input_question_id: None,
        };
        if payload
            .as_ref()
            .is_some_and(|payload| !entry.matches_payload(payload))
        {
            return Err(invalid_task(node));
        }
        let entry = serde_json::to_value(entry).map_err(|_| task_persistence_failed(node))?;
        let encoded = serde_json::to_vec(&entry).map_err(|_| task_persistence_failed(node))?;
        let sha256 = hex::encode(Sha256::digest(encoded));
        self.write_pending_payload(
            node,
            &operation_id,
            &json!({TASK_ENTRY: entry, "sha256": sha256, "payload": payload}),
        )
        .map_err(|_| task_persistence_failed(node))?;
        Ok(handle)
    }

    /// Binds a task's private request snapshot to the question ID that will
    /// be committed next. Recovery refuses a sidecar whose question is absent
    /// from the journal, closing the crash window before `mcp_input_pending`.
    pub fn store_pending_mcp_task_input(
        &self,
        journal: &JournalWriter,
        node: &NodeDef,
        binding: &McpTaskBinding<'_>,
        arguments: &Value,
        input_requests: std::collections::BTreeMap<String, Value>,
        input_question_id: Option<&str>,
    ) -> Result<(), StepError> {
        let operation_id = crate::operation_id_for(&self.run_id, &node.id, binding.invocation);
        let state = journal.state();
        let record = state
            .operation_records
            .get(&operation_id)
            .filter(|record| {
                record.status == OperationStatus::Started && record.invocation == binding.invocation
            })
            .ok_or_else(|| invalid_task(node))?;
        let mut payload = self
            .pending_payload(node, &operation_id)?
            .ok_or_else(|| invalid_task(node))?;
        let Some(mut task) = decode_task_entry(&payload).map_err(|_| invalid_task(node))? else {
            return Err(invalid_task(node));
        };
        if !task.matches_record(&operation_id, record)
            || task.binding != json!(binding)
            || task.arguments != *arguments
        {
            return Err(invalid_task(node));
        }
        if (!input_requests.is_empty() && input_question_id.is_none())
            || input_question_id.is_some_and(|id| !crate::is_private_mcp_question_id(id))
        {
            return Err(invalid_task(node));
        }
        task.input_requests = Some(input_requests);
        task.input_question_id = input_question_id.map(str::to_owned);
        let sidecar_payload = payload
            .as_object_mut()
            .and_then(|object| object.remove("payload"))
            .unwrap_or(Value::Null);
        let entry = serde_json::to_value(task).map_err(|_| task_persistence_failed(node))?;
        let encoded = serde_json::to_vec(&entry).map_err(|_| task_persistence_failed(node))?;
        let sha256 = hex::encode(Sha256::digest(encoded));
        self.write_pending_payload(
            node,
            &operation_id,
            &json!({TASK_ENTRY: entry, "sha256": sha256, "payload": sidecar_payload}),
        )
        .map_err(|_| task_persistence_failed(node))
    }

    /// Even a node configured to repeat indeterminate non-task operations
    /// cannot restart a failed Tasks invocation.
    pub fn settle_failed_mcp_task(
        &self,
        journal: &JournalWriter,
        node: &NodeDef,
        operation_id: &str,
    ) -> Result<(), StepError> {
        self.finish_external_operation_with(
            journal,
            node,
            operation_id,
            OperationOutcome::FailedNoReplay {
                reason: crate::MCP_TASK_CONTINUATION_FAILED.into(),
            },
        )?;
        self.clear_pending_tool_payload(operation_id);
        Ok(())
    }
}
