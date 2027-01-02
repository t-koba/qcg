use contract::{AssetSpec, GeneratorMeta, InputField, InputSpec, Permissions};
use model::{FailureDetail, OutputManifest, RunMetrics};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct GeneratorSummary {
    pub id: String,
    pub name: String,
    pub version: String,
    pub description: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct GeneratorDetail {
    pub generator: GeneratorMeta,
    /// SHA-256 identity of the complete generator package tree.
    pub package_sha256: String,
    pub inputs: InputSpec,
    pub assets: AssetSpec,
    pub permissions: Permissions,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StartRun {
    pub generator_id: String,
    #[serde(deserialize_with = "contract::deserialize_verified_inputs")]
    pub inputs: BTreeMap<String, Value>,
    /// Pre-provisioned answers keyed by question id, consumed without interaction.
    /// Same semantics as eval suite answers.
    #[serde(default, deserialize_with = "contract::deserialize_verified_answers")]
    pub answers: BTreeMap<String, Value>,
    /// Pre-provisioned confirmation decisions keyed by confirmation id.
    #[serde(default)]
    pub confirmations: BTreeMap<String, bool>,
    /// Scheduling priority, higher runs first. Defaults to 0.
    #[serde(default)]
    pub priority: Option<i32>,
    /// Free-form run metadata (for example `owner`). Metadata only: it is
    /// stored and returned with the run, and never confers authorization.
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// Requests a higher observation-audit level for this run. The
    /// deployment floor and the generator policy can only be raised.
    #[serde(default)]
    pub audit_level: Option<policy::AuditLevel>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ForkStatePatch {
    #[serde(default, deserialize_with = "contract::deserialize_verified_inputs")]
    pub inputs: BTreeMap<String, Value>,
    #[serde(
        default,
        deserialize_with = "contract::deserialize_verified_step_outputs"
    )]
    pub step_outputs: BTreeMap<String, Value>,
    #[serde(default)]
    pub step_statuses: BTreeMap<String, String>,
}

/// How a fork reuses the source run's recorded work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ForkReuse {
    /// Identical model requests are answered from the source's responses.
    Matching,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ForkRun {
    /// Checkpoint sequence to restore. Zero or omitted with `reuse` restarts
    /// from the source's initial state.
    #[serde(default)]
    pub at_seq: u64,
    /// Continue the source by serving its recorded model responses to
    /// identical requests instead of calling the provider again.
    #[serde(default)]
    pub reuse: Option<ForkReuse>,
    #[serde(default)]
    pub state_patch: ForkStatePatch,
    /// Pre-provisioned answers keyed by question id, consumed without interaction.
    #[serde(default, deserialize_with = "contract::deserialize_verified_answers")]
    pub answers: BTreeMap<String, Value>,
    /// Pre-provisioned confirmation decisions keyed by confirmation id.
    #[serde(default)]
    pub confirmations: BTreeMap<String, bool>,
    /// Scheduling priority, higher runs first. Defaults to 0.
    #[serde(default)]
    pub priority: Option<i32>,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Queued,
    Running,
    Waiting,
    Confirming,
    /// A cancel request was accepted into the mailbox but no terminal
    /// outcome is journaled yet. This is acceptance, not settlement: only
    /// a journaled terminal state may report `Canceled` (A02).
    CancelRequested,
    Succeeded,
    Failed,
    Canceled,
    Interrupted,
}

impl RunStatus {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Canceled | Self::Interrupted
        )
    }
}

impl std::fmt::Display for RunStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Waiting => "waiting",
            Self::Confirming => "confirming",
            Self::CancelRequested => "cancel_requested",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Canceled => "canceled",
            Self::Interrupted => "interrupted",
        })
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct FormSpec {
    pub id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub title_i18n: BTreeMap<String, String>,
    pub fields: Vec<InputField>,
    /// An empty list asks the user to retry a still-pending external interaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_urls: Option<Vec<McpUrlRequest>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct McpUrlRequest {
    pub id: String,
    pub requester: String,
    pub message: String,
    pub url: String,
    pub host: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum McpUrlAction {
    Accept,
    Decline,
    Cancel,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ConfirmSpec {
    pub id: String,
    pub title: String,
    pub kind: String,
    pub target: String,
    pub dry_run: bool,
    #[serde(default)]
    pub details: Option<Value>,
    /// Canonical digest of target + details binding this approval to the
    /// exact operation content (A06). Approvals never transfer across
    /// different digests even for the same node and kind. Required:
    /// a confirmation without a digest is corrupt, never an
    /// invocation-scoped default (Q1-5 fail-closed).
    pub operation_digest: String,
    /// How far this approval reaches, recorded from the manifest
    /// permission: `invocation` approves one call, `content` reuses the
    /// approval for identical content until the run ends (Q1). Required:
    /// the scope must be stated explicitly, never defaulted silently.
    /// Wire form: `invocation` confirmations carry 4-part ids
    /// (`node:kind:digest:invocation-hash`), `content` ones 3-part ids
    /// (`node:kind:digest`).
    pub scope: contract::SideEffectScope,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum QueuePositionQuality {
    Exact,
    Estimated,
    #[default]
    Unavailable,
}

/// Terminal outcome of one step execution, projected from the run journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StepSummaryStatus {
    Success,
    Failed,
    Skipped,
}

/// Journal-folded terminal summary for one canonical node path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct StepSummary {
    pub status: StepSummaryStatus,
    /// Present for failed and skipped steps; success has no reason.
    pub reason: Option<FailureDetail>,
}

/// Static operator-diagnostic cause for one run.
///
/// Every variant is a fixed category derived from the originating error
/// variant or typed `io::ErrorKind`, never from its display text: engine
/// variants name the `EngineError` variant that completed the run,
/// `EngineOperationCompletionRecordFailed` records that an external-operation
/// completion append failed while the original step error and settlement were
/// left unchanged, and admission variants name the service run-directory
/// cleanup the admission snapshot observed. `AdmissionStaleIncompleteWiped`
/// records that admission cleared a stale incomplete run's contents while
/// preserving the cancel mailbox (empty directories are removed only when the
/// mailbox is already gone); the `Admission{Meta,Run}Cleanup{NotEmpty,Denied,Failed}`
/// variants record typed empty-directory removal failures at that same wipe
/// site, classified by `io::ErrorKind` without carrying kind displays. No
/// variant carries paths, operation or node ids, URLs, secrets, error
/// displays, outcome content, or user text, so a cause is safe to retain in
/// memory and to serve to an authenticated operator.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum RunDiagnosticCause {
    EngineContract,
    EngineStep,
    EngineGateway,
    EngineIo,
    EngineJournal,
    EngineExpression,
    EngineFailed,
    EngineSettled,
    EngineRewound,
    EngineCanceled,
    EngineOperationCompletionRecordFailed,
    AdmissionStaleIncompleteWiped,
    AdmissionMetaCleanupNotEmpty,
    AdmissionMetaCleanupDenied,
    AdmissionMetaCleanupFailed,
    AdmissionRunCleanupNotEmpty,
    AdmissionRunCleanupDenied,
    AdmissionRunCleanupFailed,
}

/// Per-run operator diagnostics: the run id plus the static cause categories
/// retained in service memory for that run. Served only by the
/// bearer-protected diagnostics route, which is disabled without an API
/// token; never journaled, emitted as a run event, logged, or included in
/// any other API response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RunDiagnostics {
    pub run_id: String,
    #[serde(default)]
    pub causes: Vec<RunDiagnosticCause>,
}

/// Caller-provided audit metadata for an irreversible successful-run invalidation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InvalidateRun {
    /// Nonblank, no control characters; at most 4096 UTF-8 bytes.
    pub reason: String,
    /// Descriptive label, NOT authenticated identity. Nonblank, no controls;
    /// at most 128 UTF-8 bytes.
    pub actor_label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunInvalidation {
    pub run_id: String,
    pub reason: String,
    pub actor_label: String,
    pub invalidated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RunSnapshot {
    #[serde(default)]
    pub invalidation: Option<RunInvalidation>,
    pub run_id: String,
    pub state: RunStatus,
    #[serde(default)]
    pub seq: u64,
    #[serde(default)]
    pub contract_sha256: Option<String>,
    /// Owning generator id so clients never parse it from run_id (C03).
    /// Required: a snapshot without an owner is corrupt, never something
    /// to guess from the run id.
    pub generator_id: String,
    pub artifacts: Option<OutputManifest>,
    pub question: Option<FormSpec>,
    pub confirm: Option<ConfirmSpec>,
    /// RFC 3339 durable FIFO key while queued. Scheduler preemption may
    /// preserve the prior key rather than stamp the latest transition time.
    #[serde(default)]
    pub queued_at: Option<String>,
    /// 1-based position among queued runs, present only while `Queued`.
    #[schemars(range(min = 1))]
    #[serde(default)]
    pub queue_position: Option<usize>,
    #[serde(default)]
    pub queue_position_quality: QueuePositionQuality,
    /// Scheduling priority, higher runs first.
    #[serde(default)]
    pub priority: i32,
    /// Parent run id for runs created by fork.
    #[serde(default)]
    pub parent_run_id: Option<String>,
    /// Cost totals: exact terminal metrics when finished, otherwise a live
    /// synthesis from the folded budget. Absent only before any activity.
    #[serde(default)]
    pub metrics: Option<RunMetrics>,
    /// Run metadata admitted with the run; never authorization.
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// Terminal outcomes folded from journal records, keyed by canonical
    /// `NodePath` strings. Live values and outputs are not summarized here.
    pub step_summaries: BTreeMap<String, StepSummary>,
    /// State-free diagnostic folded from the journal at read time: an open
    /// container effect alongside an `effect_unresolved` event. Not a stored
    /// run-level reason; it never replaces the terminal outcome.
    #[serde(default)]
    pub unresolved_effect: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RunListItem {
    #[serde(default)]
    pub invalidation: Option<RunInvalidation>,
    pub run_id: String,
    pub state: RunStatus,
    pub generator_id: String,
    pub started_at: String,
    #[serde(default)]
    pub seq: u64,
}

/// Per-run cost report with complete totals when available and known journaled charges.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RunCostMetrics {
    pub run_id: String,
    pub state: RunStatus,
    #[serde(default)]
    pub metrics: Option<RunMetrics>,
    /// Known journaled charge subtotal in microUSD. It may understate actual
    /// spend; `priced` reports whether the run's cost coverage is complete.
    pub known_cost_microusd: u64,
    /// `cost_microusd / 1_000_000`, for display only; absent when metrics
    /// are unavailable.
    #[serde(default)]
    pub cost_usd: Option<f64>,
    /// False when terminal totals, usage, or pricing are incomplete, a charge
    /// is estimated, search is unmetered, or the pricing contract cannot be
    /// resolved; the total is not exact.
    pub priced: bool,
}

/// Lightweight queue freshness read for one run: its current state plus the
/// display-only `queue_position`/`queue_position_quality` while `Queued`.
/// Position merges live and on-disk queued runs under the same FIFO the
/// scheduler uses, but never materializes artifacts or metrics; a `Queued`
/// snapshot remains the full read. `queue_position` is 1-based and present
/// only while `Queued`, with the same exact/estimated/unavailable semantics
/// as snapshots.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RunQueuePosition {
    pub run_id: String,
    pub state: RunStatus,
    #[schemars(range(min = 1))]
    #[serde(default)]
    pub queue_position: Option<usize>,
    #[serde(default)]
    pub queue_position_quality: QueuePositionQuality,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RunListResponse {
    pub items: Vec<RunListItem>,
    #[serde(default)]
    pub next_cursor: Option<String>,
}

/// Run history sort order. Ascending is the default and preserves the
/// existing cursor contract; descending serves newest-first views so
/// recent runs never fall out of a capped fetch window (B12).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunListOrder {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct RunListQuery {
    pub limit: Option<usize>,
    pub cursor: Option<String>,
    pub state: Option<RunStatus>,
    pub generator_id: Option<String>,
    pub since: Option<String>,
    pub order: Option<RunListOrder>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct AnswerPayload {
    #[serde(deserialize_with = "contract::deserialize_verified_answers")]
    pub values: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ConfirmDecision {
    pub decision: ConfirmationDecision,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct McpServerSummary {
    pub id: String,
    pub transport: String,
    pub auth: String,
    pub authorized: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct McpServerList {
    pub items: Vec<McpServerSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct McpAuthorizationStart {
    pub authorization_url: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConfirmationDecision {
    Approve,
    Deny,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ProblemFieldError {
    pub field: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ProblemDetails {
    #[serde(rename = "type")]
    pub problem_type: String,
    pub title: String,
    pub status: u16,
    pub detail: String,
    pub instance: String,
    pub code: String,
    // New-optional field default (C-3): `errors` was always optional on the
    // wire (an empty list means no field errors). This is the declared
    // schema default for a newly optional field, not a rescue for a removed
    // required field: writers always emit the key, readers accept its
    // absence as `[]`.
    #[serde(default)]
    pub errors: Vec<ProblemFieldError>,
}

/// Selectable LLM provider/model catalog. Metadata only: the catalog never
/// carries credentials and never grants run permissions.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct LlmCatalogResponse {
    /// RFC 3339 timestamp of the last successful external catalog fetch.
    #[serde(default)]
    pub fetched_at: Option<String>,
    /// True while external metadata is missing or stale.
    #[serde(default)]
    pub stale: bool,
    #[serde(default)]
    pub sources: Vec<LlmCatalogSource>,
    pub providers: Vec<LlmCatalogProvider>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct LlmCatalogSource {
    pub kind: String,
    /// Safe source label; remote URLs show only their origin, while local
    /// catalog and cache paths are replaced with generic labels.
    pub location: String,
    #[serde(default)]
    pub fetched_at: Option<String>,
    /// Static failure category; filesystem, parser, and source text is omitted.
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct LlmCatalogProvider {
    pub id: String,
    #[serde(default)]
    pub label: Option<String>,
    /// False when the provider needs a credential that is not configured.
    pub available: bool,
    /// Whether live `/v1/models` discovery is enabled for this provider.
    pub discovery: bool,
    /// Static discovery failure category; credential paths, URLs, and response text are omitted.
    #[serde(default)]
    pub error: Option<String>,
    pub models: Vec<LlmCatalogModel>,
}

/// Effective rates in USD/1M tokens, after catalog inheritance and registry pins.
/// The greatest threshold <= whole prompt input selects a row for the whole request.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct LlmCatalogCostTier {
    pub threshold_tokens: u64,
    pub input_cost_per_million_usd: Option<f64>,
    pub cache_read_input_cost_per_million_usd: Option<f64>,
    pub cache_creation_input_cost_per_million_usd: Option<f64>,
    pub output_cost_per_million_usd: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct LlmCatalogModel {
    pub id: String,
    /// Model-specific advisory; not a provider failure.
    #[serde(default)]
    pub warning: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    pub enabled: bool,
    /// `built-in`, `explicit`, `external`, or `discovery` (combined sources
    /// are joined with ` + `).
    pub source: String,
    #[serde(default)]
    pub reasoning_effort: Vec<String>,
    #[serde(default)]
    pub input_cost_per_million_usd: Option<f64>,
    pub cache_creation_input_cost_per_million_usd: Option<f64>,
    pub cache_read_input_cost_per_million_usd: Option<f64>,
    #[serde(default)]
    pub output_cost_per_million_usd: Option<f64>,
    /// Effective catalog schedule, not a contract-specific final quote. Empty for no tiers.
    /// Flat price fields above remain base rates; null tier rates are unresolved, not free.
    #[serde(default)]
    pub cost_tiers: Vec<LlmCatalogCostTier>,
    #[serde(default)]
    pub context_tokens: Option<u64>,
    #[serde(default)]
    pub max_output_tokens: Option<u64>,
    pub capabilities: LlmCatalogCapabilities,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct LlmCatalogCapabilities {
    pub tool_use: bool,
    pub json_schema: bool,
    pub json_schema_string_length: bool,
    pub structured_output_with_tools: bool,
    pub seed: bool,
    pub image_input: bool,
    pub audio_input: bool,
    pub file_input: bool,
    pub streaming: bool,
    pub temperature: bool,
    pub top_p: bool,
    pub stop_sequences: bool,
    pub tool_choice: bool,
    pub parallel_tool_calls: bool,
    pub verbosity: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn confirm_spec_requires_scope_and_operation_digest() {
        let valid = json!({
            "id": "node:kind:digest:invocation",
            "title": "Approve",
            "kind": "http",
            "target": "https://example.test/apply",
            "dry_run": false,
            "operation_digest": "a".repeat(64),
            "scope": "invocation",
        });
        serde_json::from_value::<ConfirmSpec>(valid.clone())
            .expect("an explicit scope and digest must deserialize");

        for field in ["scope", "operation_digest"] {
            let mut corrupt = valid.clone();
            corrupt
                .as_object_mut()
                .expect("fixture is an object")
                .remove(field);
            assert!(
                serde_json::from_value::<ConfirmSpec>(corrupt).is_err(),
                "a confirmation without `{field}` is corrupt and must fail closed"
            );
        }
    }

    #[test]
    fn answer_payload_rejects_nested_fake_raw_values_with_bounded_input() {
        let mut nested = "1".to_string();
        for _ in 0..3 {
            let text = format!("{}{nested}{}", "[".repeat(120), "]".repeat(120))
                .replace('\\', "\\u005c")
                .replace('"', "\\u0022");
            nested = format!(r#"{{"$serde_json::private::RawValue":"{text}"}}"#);
        }

        let mut input = String::with_capacity(nested.len() + 24);
        input.push_str(r#"{"values":{"answer":"#);
        input.push_str(&nested);
        input.push_str("}}");
        assert!(input.len() < 4096, "regression input must stay bounded");
        assert!(
            serde_json::from_str::<AnswerPayload>(&input).is_err(),
            "nested fake RawValue markers must not bypass the JSON recursion limit"
        );
    }
}
