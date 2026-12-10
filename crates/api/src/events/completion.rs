use model::{FailureDetail, NodePath, RunMetrics};
use schemars::JsonSchema;
use serde::Serialize;

#[derive(Debug, Clone, Serialize, serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunErrorEventData {
    pub error: String,
    /// Structured failure detail carrying the dedicated code (for example
    /// an elapsed-deadline stop), when the writer attached one.
    #[serde(default)]
    pub reason: Option<FailureDetail>,
    /// Accumulated cost metrics, when the writer attached them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<RunMetrics>,
    /// Bounded source-selection context for a `run_ref` failure. Present
    /// only when a source selector (`run_id`, `latest_success`, or
    /// `latest_terminal`) failed to resolve and both the resource token and
    /// the selector value are conservative identifiers; otherwise absent.
    /// Never carries filesystem paths, parser text, artifact bytes, or raw
    /// manifest/source text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_reference: Option<RunReferenceContext>,
}

/// Bounded, validated `run_ref` source that failed to resolve. The context
/// carries only bounded tokens (1–128 ASCII letters/digits or `._-`) for
/// the resource and selector value plus the selector kind; artifact names,
/// digests, filesystem paths, and underlying error text never enter this
/// shape.
#[derive(Debug, Clone, Serialize, serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunReferenceContext {
    /// Validated resource token: 1–128 ASCII letters/digits or `._-`.
    #[schemars(length(min = 1, max = 128), regex(pattern = "^[A-Za-z0-9._-]+$"))]
    pub resource: String,
    pub selector_kind: RunReferenceSelectorKind,
    /// Validated selector value, restricted to the same bounded token syntax.
    #[schemars(length(min = 1, max = 128), regex(pattern = "^[A-Za-z0-9._-]+$"))]
    pub selector_value: String,
}

/// Selector kinds admitted in a `run_ref` source-selection context.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, serde::Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunReferenceSelectorKind {
    RunId,
    LatestSuccess,
    LatestTerminal,
}

impl RunReferenceContext {
    /// Conservative identifier token: ASCII letters/digits plus `._-`, max 128 bytes.
    /// Anything else is untrusted display text and must be omitted.
    pub fn is_valid_token(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    }

    /// Builds the context only when both tokens validate; otherwise `None`
    /// so callers omit the field instead of leaking untrusted text.
    pub fn new(
        resource: impl Into<String>,
        selector_kind: RunReferenceSelectorKind,
        selector_value: impl Into<String>,
    ) -> Option<Self> {
        let resource = resource.into();
        let selector_value = selector_value.into();
        if !Self::is_valid_token(&resource) || !Self::is_valid_token(&selector_value) {
            return None;
        }
        Some(Self {
            resource,
            selector_kind,
            selector_value,
        })
    }

    /// Parses the `run_ref` selector kind strings; unknown kinds yield `None`.
    pub fn selector_kind_from_str(kind: &str) -> Option<RunReferenceSelectorKind> {
        match kind {
            "run_id" => Some(RunReferenceSelectorKind::RunId),
            "latest_success" => Some(RunReferenceSelectorKind::LatestSuccess),
            "latest_terminal" => Some(RunReferenceSelectorKind::LatestTerminal),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, serde::Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunCompletionStatus {
    Success,
    Failed,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunFinishedEventData {
    pub status: RunCompletionStatus,
    #[serde(default)]
    pub reason: Option<FailureDetail>,
    #[serde(default)]
    pub failures: Vec<RunNodeFailureEventData>,
    /// Accumulated cost metrics, when the writer attached them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<RunMetrics>,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunNodeFailureEventData {
    pub path: NodePath,
    pub failure: FailureDetail,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LaggedEventData {
    pub action: LaggedAction,
}

#[derive(Debug, Clone, Copy, Serialize, serde::Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LaggedAction {
    ResyncSnapshot,
}
