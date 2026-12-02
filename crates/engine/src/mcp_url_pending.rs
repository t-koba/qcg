//! Private URL elicitation payloads. Only the journal writer mutates this
//! sidecar, under the same lock that publishes and retires its references.
use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;

use api::FormSpec;
use camino::Utf8Path;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{JournalError, McpInputMode, RunState, is_mcp_url_question_id};

const PRIVATE_DIR: &str = "mcp-url";
const SIDECAR: &str = "pending.json";
// Use the same bounded metadata read ceiling as the service's journal state.
const MAX_BYTES: usize = policy::DEFAULT_MAX_STATE_BYTES;
pub(crate) const PIN: &str = "private_url_sha256";
const UNAVAILABLE: &str = "private MCP URL interaction is missing or invalid";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PrivateMcpUrl {
    // The journal pin must not be an unsalted fingerprint of private data.
    salt: [uuid::Uuid; 2],
    pending_key: String,
    operation_id: Option<String>,
    pub(crate) question: FormSpec,
    pub(crate) requests: Vec<(String, McpInputMode)>,
    pub(crate) request_state: Option<String>,
    pub(crate) urls: BTreeSet<String>,
}

impl PrivateMcpUrl {
    pub(crate) fn new(
        pending_key: &str,
        operation_id: Option<&str>,
        elicitation: &crate::McpElicitation,
        request_state: Option<String>,
    ) -> Self {
        Self {
            // Independent randomness, not the shared monotonic counter
            // used by the adjacent public question ID.
            salt: [(); 2].map(|()| uuid::Uuid::new_v7(uuid::Timestamp::now(uuid::NoContext))),
            pending_key: pending_key.into(),
            operation_id: operation_id.map(str::to_owned),
            question: elicitation.question.clone(),
            requests: elicitation.requests.clone(),
            request_state,
            urls: elicitation.private_urls.clone(),
        }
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

fn write(metadata: &Utf8Path, entries: &Entries) -> Result<(), JournalError> {
    if entries.is_empty() {
        return remove(metadata);
    }
    let bytes =
        crate::journal::serialize_bounded(entries, Some(MAX_BYTES), "private MCP URL metadata")?;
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

/// Only this writer uses the directory. Under the journal lock, everything
/// except the published entry is a staging file left by an interrupted write.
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

/// Prune only on URL continuation lifecycle transitions or writer recovery.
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
    if entries.is_empty() || entries.len() != before {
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

pub(crate) fn encode(entry: &PrivateMcpUrl) -> Result<(String, Value), JournalError> {
    let bytes =
        crate::journal::serialize_bounded(entry, Some(MAX_BYTES), "private MCP URL interaction")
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
) -> Result<PrivateMcpUrl, &'static str> {
    let mut entries = read(metadata)?;
    decode(
        entries.remove(id).ok_or(UNAVAILABLE)?,
        pending_key,
        descriptor,
        id,
    )
}

fn decode(
    value: Value,
    pending_key: &str,
    descriptor: &Value,
    id: &str,
) -> Result<PrivateMcpUrl, &'static str> {
    let expected = descriptor_pin(descriptor).ok_or(UNAVAILABLE)?;
    if pin(&value) != expected {
        return Err(UNAVAILABLE);
    }
    let entry: PrivateMcpUrl = serde_json::from_value(value).map_err(|_| UNAVAILABLE)?;
    let url_consent = descriptor.get("url_consent").and_then(Value::as_bool);
    if entry.pending_key != pending_key
        || entry.question.id != id
        || url_consent != Some(entry.question.mcp_urls.is_some())
        || (entry.question.mcp_urls.is_some() && !is_mcp_url_question_id(id))
        || entry.urls.is_empty()
        || entry.urls.contains("")
        || entry.operation_id.as_deref() != descriptor.get("operation_id").and_then(Value::as_str)
    {
        return Err(UNAVAILABLE);
    }
    Ok(entry)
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
        if descriptor_pin(descriptor).is_none()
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
        let entries = match &mut entries {
            Some(entries) => entries,
            slot @ None => slot.insert(read(metadata)?),
        };
        decode(entries.remove(id).ok_or(UNAVAILABLE)?, key, descriptor, id)?;
        resumable.insert(operation_id);
    }
    Ok(resumable)
}

/// A journal/bundle placeholder keeps the generated question identity, but
/// contains none of the server-supplied question (including mixed-mode forms).
pub fn journal_question(question: &FormSpec) -> std::borrow::Cow<'_, FormSpec> {
    if question.mcp_urls.is_some() {
        std::borrow::Cow::Owned(FormSpec {
            id: question.id.clone(),
            title: "Private MCP URL interaction".into(),
            // Preserve the mode, not any request (even in mixed rounds).
            mcp_urls: Some(Vec::new()),
            ..Default::default()
        })
    } else {
        std::borrow::Cow::Borrowed(question)
    }
}

/// Hydrate only for authorized query/answer paths or engine re-entry, never
/// when folding state, subscribing, or building an export.
pub fn hydrate_mcp_url_question(
    metadata: &Utf8Path,
    state: &RunState,
    question: &FormSpec,
) -> Result<FormSpec, &'static str> {
    if question.mcp_urls.is_none() {
        return Ok(question.clone());
    }
    let (key, pending) = state
        .mcp_pending
        .iter()
        .find(|(_, pending)| {
            pending.get("question_id").and_then(Value::as_str) == Some(&question.id)
        })
        .ok_or(UNAVAILABLE)?;
    Ok(load(metadata, key, pending, &question.id)?.question)
}
