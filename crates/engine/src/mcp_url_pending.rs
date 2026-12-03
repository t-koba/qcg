//! Private MCP input and URL interaction payloads. Only the journal writer
//! mutates this sidecar under the lock that publishes and retires references.
use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;

use api::FormSpec;
use camino::Utf8Path;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{JournalError, McpInputMode, RunState, is_mcp_url_question_id};

const PRIVATE_DIR: &str = "mcp-url";
const SIDECAR: &str = "pending.json";
// Use the same bounded metadata read ceiling as the service's journal state.
const MAX_BYTES: usize = policy::DEFAULT_MAX_STATE_BYTES;
pub(crate) const PIN: &str = "private_mcp_interaction_sha256";
pub(crate) const ANSWER_COMMITMENT: &str = "private_mcp_answer_commitment";
const ANSWER: &str = "answer";
const UNAVAILABLE: &str = "private MCP interaction is missing or invalid";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PrivateMcpInteraction {
    // The journal pin must not be an unsalted fingerprint of private data.
    salt: [uuid::Uuid; 2],
    pending_key: String,
    operation_id: Option<String>,
    pub(crate) question: FormSpec,
    pub(crate) requests: Vec<(String, McpInputMode)>,
    pub(crate) request_state: Option<String>,
    pub(crate) urls: BTreeSet<String>,
    // Mutable data lives beside the pinned question, not inside its pin.
    #[serde(skip)]
    answer: Option<Value>,
}

fn new_salt() -> [uuid::Uuid; 2] {
    // Independent randomness, not the shared monotonic counter used by the
    // adjacent public question ID.
    [(); 2].map(|()| uuid::Uuid::new_v7(uuid::Timestamp::now(uuid::NoContext)))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AnswerCommitment {
    // Public so exact retry matching still works after private data is retired.
    salt: [uuid::Uuid; 2],
    sha256: String,
}

impl AnswerCommitment {
    fn new(id: &str, values: &Value) -> Self {
        let mut commitment = Self {
            salt: new_salt(),
            sha256: String::new(),
        };
        commitment.sha256 = commitment.digest(id, values);
        commitment
    }

    fn digest(&self, id: &str, values: &Value) -> String {
        pin(&json!(["qcg/private-mcp-answer", self.salt, id, values]))
    }

    pub(crate) fn matches(&self, id: &str, values: &Value) -> bool {
        self.sha256 == self.digest(id, values)
    }
}

impl PrivateMcpInteraction {
    pub(crate) fn new(
        pending_key: &str,
        operation_id: Option<&str>,
        elicitation: &crate::McpElicitation,
        request_state: Option<String>,
    ) -> Self {
        Self {
            salt: new_salt(),
            pending_key: pending_key.into(),
            operation_id: operation_id.map(str::to_owned),
            question: elicitation.question.clone(),
            requests: elicitation.requests.clone(),
            request_state,
            urls: elicitation.private_urls.clone(),
            answer: None,
        }
    }

    pub(crate) fn accepted_values(&self, state: &RunState) -> Result<Option<&Value>, &'static str> {
        let id = &self.question.id;
        let Some(commitment) = state.private_mcp_answer_commitments.get(id) else {
            return Ok(None);
        };
        self.answer
            .as_ref()
            .filter(|values| commitment.matches(id, values))
            .map(Some)
            .ok_or(UNAVAILABLE)
    }
}

type Entries = BTreeMap<String, Value>;

pub(crate) fn exists(metadata: &Utf8Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(metadata.join(PRIVATE_DIR)) {
        Ok(info) if info.is_dir() => Ok(true),
        Ok(_) => Err(std::io::Error::other(UNAVAILABLE)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn read(metadata: &Utf8Path) -> Result<Entries, &'static str> {
    if !exists(metadata).map_err(|_| UNAVAILABLE)? {
        return Ok(Entries::new());
    }
    match files::read_nofollow_bounded(&metadata.join(PRIVATE_DIR).join(SIDECAR), Some(MAX_BYTES)) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|_| UNAVAILABLE),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(Entries::new()),
        Err(_) => Err(UNAVAILABLE),
    }
}

pub(crate) fn write(metadata: &Utf8Path, entries: &Entries) -> Result<(), JournalError> {
    if entries.is_empty() {
        return remove(metadata);
    }
    let bytes = crate::journal::serialize_bounded(
        entries,
        Some(MAX_BYTES),
        "private MCP interaction metadata",
    )?;
    let dir = metadata.join(PRIVATE_DIR);
    if !exists(metadata)? {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            std::fs::DirBuilder::new().mode(0o700).create(&dir)?;
        }
        #[cfg(not(unix))]
        std::fs::create_dir(&dir)?;
        crate::journal::sync_parent_dir(&dir)?;
    }
    files::write_sidecar_atomic(&dir.join(SIDECAR), &bytes)?;
    Ok(())
}

fn remove(metadata: &Utf8Path) -> Result<(), JournalError> {
    let dir = metadata.join(PRIVATE_DIR);
    match std::fs::remove_dir_all(&dir) {
        Ok(()) => crate::journal::sync_parent_dir(&dir),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Under the journal lock, everything except the published entry is a
/// staging file left by an interrupted write.
pub(crate) fn recover(metadata: &Utf8Path, state: &RunState) -> Result<(), JournalError> {
    if !exists(metadata)? {
        return Ok(());
    }
    let dir = metadata.join(PRIVATE_DIR);
    for item in std::fs::read_dir(&dir)? {
        let item = item?;
        if item.file_name() != SIDECAR {
            std::fs::remove_file(item.path())?;
        }
    }
    prune(metadata, state)
}

fn pin(value: &Value) -> String {
    // `Value` normalizes object key order on both write and read.
    hex::encode(Sha256::digest(value.to_string().as_bytes()))
}

pub(crate) fn descriptor_pin(payload: &Value) -> Option<&str> {
    payload.get(PIN).and_then(Value::as_str)
}

pub(crate) fn put(
    metadata: &Utf8Path,
    id: String,
    entry: Value,
    state: &RunState,
) -> Result<(), JournalError> {
    let mut entries = read(metadata).map_err(|error| JournalError::InvalidEvent(error.into()))?;
    retain_pending(&mut entries, state);
    if entries.insert(id, entry).is_some() {
        return Err(JournalError::InvalidEvent(
            "duplicate private MCP URL question".into(),
        ));
    }
    write(metadata, &entries)
}

/// Prune only on private MCP interaction lifecycle transitions or recovery.
/// A persisted resume marker forbids redispatch, even if cleanup was interrupted.
pub(crate) fn prune(metadata: &Utf8Path, state: &RunState) -> Result<(), JournalError> {
    if !exists(metadata)? {
        return Ok(());
    }
    if matches!(
        state.terminal,
        Some(
            crate::TerminalState::Succeeded
                | crate::TerminalState::Failed
                | crate::TerminalState::Canceled
        )
    ) {
        return remove(metadata);
    }
    let mut entries = read(metadata).map_err(|error| JournalError::InvalidEvent(error.into()))?;
    let before = entries.len();
    retain_pending(&mut entries, state);
    let mut changed = entries.len() != before;
    for (id, entry) in &mut entries {
        if !state.private_mcp_answer_commitments.contains_key(id)
            && let Some(entry) = entry.as_object_mut()
        {
            // An interrupted append can leave an answer beside a live
            // question, but only the journal can make that answer accepted.
            changed |= entry.remove(ANSWER).is_some();
        }
    }
    if entries.is_empty() || changed {
        write(metadata, &entries)?;
    }
    Ok(())
}

fn retain_pending(entries: &mut Entries, state: &RunState) {
    let active: std::collections::BTreeSet<_> = state
        .mcp_pending
        .iter()
        .filter_map(|(key, pending)| {
            descriptor_pin(pending)?;
            let id = pending.get("question_id")?.as_str()?;
            (state.mcp_resumed.get(key).map(String::as_str) != Some(id)).then_some(id)
        })
        .collect();
    entries.retain(|id, _| active.contains(id.as_str()));
}

pub(crate) fn active_descriptor<'a>(state: &'a RunState, id: &str) -> Option<(&'a str, &'a Value)> {
    state.mcp_pending.iter().find_map(|(key, descriptor)| {
        (descriptor.get("question_id").and_then(Value::as_str) == Some(id)
            && descriptor_pin(descriptor).is_some()
            && state.mcp_resumed.get(key).map(String::as_str) != Some(id))
        .then_some((key.as_str(), descriptor))
    })
}

/// Prepare the public event and any sidecar replacement under the journal
/// lock. Write the replacement before appending the event that authorizes it.
pub(crate) fn prepare_answer(
    metadata: &Utf8Path,
    state: &RunState,
    event: &mut Value,
) -> Result<Option<Entries>, JournalError> {
    let invalid = || JournalError::InvalidEvent(UNAVAILABLE.into());
    if event.get(ANSWER_COMMITMENT).is_some() {
        return Err(invalid());
    }
    let Some(id) = event.get("question_id").and_then(Value::as_str) else {
        return Ok(None);
    };
    if state.private_mcp_answer_commitments.contains_key(id) {
        return Err(JournalError::PreconditionFailed(
            "question was already answered".into(),
        ));
    }
    let Some((key, descriptor)) = active_descriptor(state, id) else {
        return Ok(None);
    };
    if state.answers.contains_key(id) {
        return Err(JournalError::PreconditionFailed(
            "question was already answered".into(),
        ));
    }
    let mut entries = read(metadata).map_err(|_| invalid())?;
    let entry = entries.get_mut(id).ok_or_else(invalid)?;
    let private = decode(entry.clone(), key, descriptor, id).map_err(|_| invalid())?;
    let entry = entry.as_object_mut().ok_or_else(invalid)?;
    let values = event.get("values").ok_or_else(invalid)?;
    // Key collisions cannot be represented faithfully in public JSON; in
    // that case project no values rather than declining a valid interaction.
    let redacted = crate::redact_mcp_urls(values.clone(), &private.urls);
    if redacted.as_ref() == Ok(values) {
        return Ok(entry.remove(ANSWER).is_some().then_some(entries));
    }
    let commitment = AnswerCommitment::new(id, values);
    entry.insert(ANSWER.into(), values.clone());
    event["values"] = redacted.unwrap_or_else(|_| json!({}));
    event[ANSWER_COMMITMENT] = serde_json::to_value(commitment)?;
    Ok(Some(entries))
}

pub(crate) fn encode(entry: &PrivateMcpInteraction) -> Result<(String, Value), JournalError> {
    let bytes =
        crate::journal::serialize_bounded(entry, Some(MAX_BYTES), "private MCP interaction")
            .map_err(|_| JournalError::InvalidEvent(UNAVAILABLE.into()))?;
    let value = serde_json::from_slice(&bytes)
        .map_err(|_| JournalError::InvalidEvent(UNAVAILABLE.into()))?;
    Ok((pin(&value), value))
}

pub(crate) fn load(
    metadata: &Utf8Path,
    pending_key: &str,
    descriptor: &Value,
    id: &str,
) -> Result<PrivateMcpInteraction, &'static str> {
    let mut entries = read(metadata)?;
    decode(
        entries.remove(id).ok_or(UNAVAILABLE)?,
        pending_key,
        descriptor,
        id,
    )
}

fn decode(
    mut value: Value,
    pending_key: &str,
    descriptor: &Value,
    id: &str,
) -> Result<PrivateMcpInteraction, &'static str> {
    let expected = descriptor_pin(descriptor).ok_or(UNAVAILABLE)?;
    let answer = value.as_object_mut().ok_or(UNAVAILABLE)?.remove(ANSWER);
    if pin(&value) != expected {
        return Err(UNAVAILABLE);
    }
    let mut entry: PrivateMcpInteraction =
        serde_json::from_value(value).map_err(|_| UNAVAILABLE)?;
    entry.answer = answer;
    let url_consent = descriptor.get("url_consent").and_then(Value::as_bool);
    if entry.pending_key != pending_key
        || entry.question.id != id
        || url_consent != Some(entry.question.mcp_urls.is_some())
        || !crate::is_private_mcp_question_id(id)
        || (entry.question.mcp_urls.is_some() && !is_mcp_url_question_id(id))
        || (entry.urls.is_empty()
            && entry.request_state.is_none()
            && entry.question.fields.is_empty()
            && entry.question.mcp_urls.is_none())
        || entry.urls.contains("")
        || entry.operation_id.as_deref() != descriptor.get("operation_id").and_then(Value::as_str)
    {
        return Err(UNAVAILABLE);
    }
    Ok(entry)
}

fn form_only_pending(descriptor: &Value, operation_id: &str, state: &RunState) -> bool {
    if descriptor.get("url_consent").and_then(Value::as_bool) == Some(true) {
        return false;
    }
    let Some(record) = state.operation_records.get(operation_id) else {
        return false;
    };
    if descriptor.get("call_id").and_then(Value::as_str) != Some(&record.invocation) {
        return false;
    }
    let Some(stored) = descriptor.get("input_requests") else {
        return false;
    };
    if stored.is_array() {
        let Ok(requests) =
            serde_json::from_value::<Vec<(String, crate::mcp_form::McpInputMode)>>(stored.clone())
        else {
            return false;
        };
        return !requests.is_empty()
            && requests
                .iter()
                .all(|(_, mode)| matches!(mode, crate::mcp_form::McpInputMode::Form));
    }
    let Some(requests) = stored.as_object() else {
        return false;
    };
    !requests.is_empty()
        && requests.iter().all(|(id, request)| {
            crate::mcp_form::mcp_input_mode("mcp", id, request)
                .is_ok_and(|mode| matches!(mode, crate::mcp_form::McpInputMode::Form))
        })
}

pub(crate) fn validate_task_private_pending(
    metadata: &Utf8Path,
    state: &RunState,
    key: &str,
    descriptor: &Value,
    question_id: &str,
) -> bool {
    let Ok(mut entries) = read(metadata) else {
        return false;
    };
    let Some(value) = entries.remove(question_id) else {
        return false;
    };
    let Ok(entry) = decode(value, key, descriptor, question_id) else {
        return false;
    };
    entry.accepted_values(state).is_ok()
}

/// A remote request that explicitly stopped for input has a safe re-entry
/// route: the identical invocation can continue after consent. Once resume
/// was recorded, a lost outcome remains indeterminate like any other call.
pub(crate) fn resumable_operations<'a>(
    metadata: &Utf8Path,
    state: &'a RunState,
) -> Result<BTreeSet<&'a str>, &'static str> {
    let waiting: BTreeSet<_> = state
        .pending_interactions
        .values()
        .chain(state.pending.iter())
        .filter_map(|interaction| match interaction {
            crate::Interaction::Question { question } => Some(question.id.as_str()),
            _ => None,
        })
        .collect();
    let mut entries = None;
    let mut resumable = BTreeSet::new();
    for (key, descriptor) in &state.mcp_pending {
        let Some(id) = descriptor.get("question_id").and_then(Value::as_str) else {
            continue;
        };
        let Some(operation_id) = descriptor.get("operation_id").and_then(Value::as_str) else {
            continue;
        };
        let answered = if descriptor.get("url_consent").and_then(Value::as_bool) == Some(true) {
            state.mcp_url_answers.contains_key(id)
        } else {
            state.answers.contains_key(id)
        };
        if descriptor.get("task").and_then(Value::as_bool) == Some(true)
            || state.mcp_resumed.get(key).map(String::as_str) == Some(id)
            || !(answered || waiting.contains(id))
            || !state
                .operation_records
                .get(operation_id)
                .is_some_and(|record| {
                    record.status == crate::OperationStatus::Started
                        && record.on_indeterminate == contract::RetryOnIndeterminate::Fail
                })
        {
            continue;
        }
        if descriptor_pin(descriptor).is_some() {
            let entries = match &mut entries {
                Some(entries) => entries,
                slot @ None => slot.insert(read(metadata)?),
            };
            decode(entries.remove(id).ok_or(UNAVAILABLE)?, key, descriptor, id)?
                .accepted_values(state)?;
        } else if !form_only_pending(descriptor, operation_id, state) {
            continue;
        }
        resumable.insert(operation_id);
    }
    Ok(resumable)
}

/// A journal/bundle placeholder keeps the generated question identity, but
/// contains none of the server-supplied question (including mixed-mode forms).
pub fn journal_question(question: &FormSpec) -> std::borrow::Cow<'_, FormSpec> {
    if question.mcp_urls.is_some() || crate::is_private_mcp_question_id(&question.id) {
        std::borrow::Cow::Owned(FormSpec {
            id: question.id.clone(),
            title: if question.mcp_urls.is_some() {
                "Private MCP URL interaction".into()
            } else {
                "Private MCP input interaction".into()
            },
            // Preserve only the URL-consent mode, never request content.
            mcp_urls: question.mcp_urls.as_ref().map(|_| Vec::new()),
            ..Default::default()
        })
    } else {
        std::borrow::Cow::Borrowed(question)
    }
}

/// Hydrate only for authorized query/answer paths or engine re-entry, never
/// when folding state, subscribing, or building an export.
pub fn is_private_mcp_question(state: &RunState, question_id: &str) -> bool {
    active_descriptor(state, question_id).is_some()
        || crate::is_private_mcp_question_id(question_id)
}

pub fn hydrate_private_mcp_question(
    metadata: &Utf8Path,
    state: &RunState,
    question: &FormSpec,
) -> Result<FormSpec, &'static str> {
    match active_descriptor(state, &question.id) {
        Some((key, pending)) => Ok(load(metadata, key, pending, &question.id)?.question),
        None if !crate::is_private_mcp_question_id(&question.id) && question.mcp_urls.is_none() => {
            Ok(question.clone())
        }
        None => Err(UNAVAILABLE),
    }
}

/// Validate the original schema at acceptance without exposing private
/// schema or instance values in diagnostics.
pub fn validate_pending_question_answer(
    metadata: &Utf8Path,
    state: &RunState,
    question: &FormSpec,
    values: &Value,
    runtime: &contract::RuntimeLimits,
) -> Result<(), JournalError> {
    let private = question.mcp_urls.is_some()
        || crate::is_private_mcp_question_id(&question.id)
        || active_descriptor(state, &question.id).is_some();
    let question = if private {
        std::borrow::Cow::Owned(
            hydrate_private_mcp_question(metadata, state, question)
                .map_err(|error| JournalError::InvalidEvent(error.into()))?,
        )
    } else {
        std::borrow::Cow::Borrowed(question)
    };
    crate::validate_question_answer(&question, values, runtime).map_err(|error| {
        JournalError::InvalidAnswer(if private {
            "invalid private MCP interaction answer".into()
        } else {
            error
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OperationRecord, OperationStatus};

    fn form_pending_state() -> RunState {
        let mut state = RunState::default();
        state.operation_records.insert(
            "operation".into(),
            OperationRecord {
                digest: "digest".into(),
                status: OperationStatus::Started,
                result: None,
                result_ref: None,
                invocation: "invocation".into(),
                on_indeterminate: contract::RetryOnIndeterminate::Fail,
                mcp_task: true,
            },
        );
        state
            .answers
            .insert("question".into(), json!({"response_0": {"name":"Ada"}}));
        state.mcp_pending.insert(
            "pending-key".into(),
            json!({
                "question_id":"question",
                "operation_id":"operation",
                "call_id":"invocation",
                "task":false,
                "request_state":"opaque-state",
                "input_requests":[["profile","form"]]
            }),
        );
        state
    }

    #[test]
    fn task_capable_mcp_reentry_accepts_only_bound_form_continuations() {
        let metadata = Utf8Path::new("/no-private-url-data-required");
        let state = form_pending_state();
        assert!(state.ensure_resumable_operations(metadata).is_ok());

        let mut ambiguous = state.clone();
        ambiguous.mcp_pending.insert(
            "duplicate-pending-key".into(),
            ambiguous.mcp_pending["pending-key"].clone(),
        );
        assert!(ambiguous.ensure_resumable_operations(metadata).is_err());

        let mut task = state.clone();
        task.mcp_pending.get_mut("pending-key").unwrap()["task"] = json!(true);
        assert!(task.ensure_resumable_operations(metadata).is_err());

        let mut url_without_pin = state.clone();
        url_without_pin.mcp_pending.get_mut("pending-key").unwrap()["input_requests"] =
            json!([["external", "url"]]);
        assert!(
            url_without_pin
                .ensure_resumable_operations(metadata)
                .is_err()
        );

        let mut already_resumed = state;
        already_resumed
            .mcp_resumed
            .insert("pending-key".into(), "question".into());
        assert!(
            already_resumed
                .ensure_resumable_operations(metadata)
                .is_err()
        );
    }
}
