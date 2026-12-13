use schemars::JsonSchema;
use serde::Serialize;

#[derive(Debug, Clone, Serialize, serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceEventData {
    pub name: String,
    #[serde(rename = "type")]
    pub resource_type: String,
    pub source: ResourceSource,
    #[serde(default)]
    pub snapshot: Option<String>,
    pub sha256: String,
    pub bytes: usize,
    #[serde(default)]
    pub files: Vec<ResourceFileEventData>,
    pub cache: ResourceEventCacheStatus,
    #[serde(default)]
    pub pin_sha256: Option<String>,
    pub trust: String,
    pub llm_visible: bool,
    /// Lenient specification violations recorded while inspecting the
    /// resource (for example a skill name that differs from its directory).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<String>,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResourceSource {
    Path {
        path: String,
    },
    Url {
        url: String,
        final_url: String,
    },
    Command {
        command: Vec<String>,
    },
    /// Snapshot copied from another run's declared artifact.
    RunRef {
        run_id: String,
        artifact: String,
    },
}

#[derive(Debug, Clone, Serialize, serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceFileEventData {
    pub path: String,
    pub sha256: String,
    pub bytes: usize,
}

#[derive(Debug, Clone, Copy, Serialize, serde::Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ResourceEventCacheStatus {
    NotApplicable,
    Local,
    Hit,
    Miss,
}

/// Durable trace of one skill content read: which skill supplied prompt or
/// tool content. The record carries identity only, never instruction bytes.
///
/// `exposure` reports what the model freshly receives for this occurrence:
/// `complete` when the full read reaches the model, `partial` when only
/// part of the occurrence survives (capped tool listing or a prompt segment
/// partly cut by compaction), and `dropped` when the occurrence is fully
/// removed before dispatch (prompt compaction cut the whole range). Tool
/// reads fail closed past their byte bounds, so an instruction or file read
/// that returns is `complete`; a capped tree listing is `partial`.
/// Prompt-path events are journaled once a fresh provider segment response
/// is received, recorded at receipt before local settlement of that
/// response; settlement failure does not erase the exposure. Local refusal
/// — request build, validation, media preparation, request-level context
/// refusal, or gateway admission/scan refusal before any provider attempt
/// — leaves no new prompt-path trace, and a memo-reused completion replays
/// an already-recorded exposure and journals nothing new. A failure after
/// at least one fresh provider segment — a single-segment response that
/// is received and then rejected at settlement (response scan, post-usage
/// budget, pricing enforcement), or a hosted-search continuation that
/// fails after its first segment completed — still journals the confirmed
/// exposure; only undelivered attempts make no claim about remote receipt.
/// A journaled prompt-path `skill_read` therefore always describes
/// confirmed fresh provider exposure, never a refused or replayed request.
#[derive(Debug, Clone, Serialize, serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SkillReadEventData {
    pub resource: String,
    pub skill: String,
    pub selector: SkillReadSelector,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    pub already_active: bool,
    pub exposure: SkillReadExposure,
}

/// How much of one `skill_read` occurrence the model receives.
#[derive(Debug, Clone, Copy, Serialize, serde::Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SkillReadExposure {
    Complete,
    Partial,
    Dropped,
}

#[derive(Debug, Clone, Copy, Serialize, serde::Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SkillReadSelector {
    Instructions,
    Meta,
    Tree,
    File,
}
