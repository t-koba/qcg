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
