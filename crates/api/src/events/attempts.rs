use crate::{ConfirmSpec, FormSpec};
use model::FailureDetail;
use schemars::JsonSchema;
use serde::Serialize;
use serde_json::Value;

#[derive(Debug, Clone, Copy, Serialize, serde::Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AttemptStatus {
    Success,
    Repaired,
    RepairFailed,
    RecheckFailed,
    CheckFailed,
    NeedsUser,
    NeedsConfirm,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AttemptFinishedEventData {
    pub attempt: u32,
    pub status: AttemptStatus,
    #[serde(default)]
    pub reason: Option<FailureDetail>,
    #[serde(default)]
    pub findings: Vec<Value>,
    #[serde(default)]
    pub question: Option<FormSpec>,
    #[serde(default)]
    pub confirm: Option<ConfirmSpec>,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TokenUsageEventData {
    pub input: u64,
    pub output: u64,
    /// Reasoning tokens included in `output`.
    #[serde(default)]
    pub reasoning: u64,
    /// Input tokens served from provider cache, included in `input`.
    #[serde(default)]
    pub cached_input: u64,
    /// Input tokens used to create cache entries, included in total input.
    #[serde(default)]
    pub cache_creation_input: u64,
    /// True when the provider omitted the cache-read split: the zero
    /// `cached_input` is unattributed residual inside `input`, not a
    /// reported zero. Absent on historical records, which read as explicit.
    #[serde(default)]
    pub cached_input_omitted: bool,
    /// True when the provider omitted the cache-creation split: the zero
    /// `cache_creation_input` is unattributed residual inside `input`, not
    /// a reported zero. Absent on historical records, which read as explicit.
    #[serde(default)]
    pub cache_creation_input_omitted: bool,
}
