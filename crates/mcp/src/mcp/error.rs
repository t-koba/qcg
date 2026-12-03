use super::spec::{TASK_POLL_INTERVAL_MS_MAX, TASK_POLL_INTERVAL_MS_MIN};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Debug, thiserror::Error)]
pub enum McpError {
    #[error("{0}")]
    Configuration(String),
    #[error("MCP server `{server}` requires OAuth authorization; connect it from the web UI")]
    AuthorizationRequired { server: String },
    #[error("MCP authorization failed: {0}")]
    Authorization(String),
    #[error("MCP transport failed: {0}")]
    Transport(String),
    #[error("MCP peer rejected `{method}` (JSON-RPC error {code})")]
    RemoteError { method: &'static str, code: i32 },
    #[error("MCP peer is incompatible at `{stage}`")]
    ProtocolIncompatible { stage: &'static str },
    #[error("MCP tool `{tool}` returned an error")]
    ToolFailed { tool: String, result: Value },
    #[error("MCP task failed")]
    TaskFailed,
    #[error(
        "MCP task started but its handle could not be safely retained; refusing to repeat the tool call"
    )]
    TaskUnrecoverable,
    #[error("MCP operation timed out after {seconds} seconds")]
    TimedOut { seconds: u64 },
    #[error("MCP operation was canceled")]
    Canceled,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpInputRequired {
    pub input_requests: BTreeMap<String, Value>,
    pub request_state: Option<String>,
}

impl std::fmt::Debug for McpInputRequired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpInputRequired")
            .field("input_request_count", &self.input_requests.len())
            .field("has_request_state", &self.request_state.is_some())
            .finish()
    }
}

/// Identity of a single live MCP session, compared by allocation, not value.
#[derive(Clone, Default)]
pub(crate) struct TaskSessionOrigin(Arc<()>);

impl PartialEq for TaskSessionOrigin {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for TaskSessionOrigin {}

/// A receiver-issued task reference bound to a stable recipient or the issuing session.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct McpTaskHandle(Box<TaskHandleData>);

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskHandleData {
    task_id: String,
    #[serde(deserialize_with = "deserialize_task_poll_interval")]
    poll_interval_ms: u64,
    /// Private pin for use across sessions with a stable recipient.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recipient_scope: Option<[u8; 32]>,
    #[serde(skip)]
    session_origin: Option<TaskSessionOrigin>,
}

impl std::fmt::Debug for McpTaskHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpTaskHandle")
            .field("task_id", &"[redacted]")
            .field("poll_interval_ms", &self.poll_interval_ms())
            .finish()
    }
}

impl McpTaskHandle {
    pub(crate) fn new(task_id: String, poll_interval_ms: u64) -> Self {
        Self(Box::new(TaskHandleData {
            task_id,
            poll_interval_ms: bound_task_poll_interval(poll_interval_ms),
            recipient_scope: None,
            session_origin: None,
        }))
    }

    pub(crate) fn bind_recipient(
        mut self,
        scope: Option<[u8; 32]>,
        origin: &TaskSessionOrigin,
    ) -> Self {
        self.0.recipient_scope = scope;
        self.0.session_origin = scope.is_none().then(|| origin.clone());
        self
    }

    pub(crate) fn matches_recipient(
        &self,
        scope: Option<[u8; 32]>,
        origin: &TaskSessionOrigin,
    ) -> bool {
        match self.recipient_scope() {
            Some(bound) => scope == Some(bound),
            None => self.0.session_origin.as_ref() == Some(origin),
        }
    }

    pub(crate) fn recipient_scope(&self) -> Option<[u8; 32]> {
        self.0.recipient_scope
    }

    pub fn task_id(&self) -> &str {
        &self.0.task_id
    }

    pub fn poll_interval_ms(&self) -> u64 {
        self.0.poll_interval_ms
    }
}

pub(crate) fn bound_task_poll_interval(interval_ms: u64) -> u64 {
    interval_ms.clamp(TASK_POLL_INTERVAL_MS_MIN, TASK_POLL_INTERVAL_MS_MAX)
}

fn deserialize_task_poll_interval<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<u64, D::Error> {
    u64::deserialize(deserializer).map(bound_task_poll_interval)
}

#[derive(Debug, Clone)]
pub enum McpCallOutcome {
    Complete(Value),
    InputRequired(McpInputRequired),
    TaskStarted(McpTaskHandle),
}

#[cfg(test)]
mod task_handle_tests {
    use super::{McpInputRequired, McpTaskHandle};
    use std::collections::BTreeMap;

    #[test]
    fn input_required_debug_never_shows_private_request_data() {
        let input = McpInputRequired {
            input_requests: BTreeMap::from([(
                "external".into(),
                serde_json::json!({"url":"https://example.test/private?token=secret"}),
            )]),
            request_state: Some("opaque-private-state".into()),
        };
        let debug = format!("{input:?}");
        assert!(debug.contains("input_request_count: 1"));
        assert!(!debug.contains("example.test"));
        assert!(!debug.contains("secret"));
        assert!(!debug.contains("opaque-private-state"));
    }

    #[test]
    fn task_handle_debug_never_shows_the_receiver_issued_id() {
        let handle = McpTaskHandle::new("private-task-id".into(), 100);
        let debug = format!("{handle:?}");
        assert!(!debug.contains("private-task-id"));
        assert!(debug.contains("[redacted]"));
    }
}
