//! Policy layer: pure validation, bounds, and schema helpers shared by every
//! crate. Transport and execution code must not reimplement these; resolve
//! policy here and pass plain values down.

use serde::{Deserialize, Serialize};

/// Operator-selected disposition for a missing MCP OAuth prerequisite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum McpAuthorizationAction {
    Fail,
    Wait,
    Degrade,
}

pub mod audit;
pub mod container;
pub mod cost;
pub mod host_cgroup;
pub use container::{ContainerRuntime, ContainerTimeouts};
pub use host_cgroup::{
    CGROUP2_MOUNT, HOST_CGROUP_BINDING_FILE, HOST_CGROUP_BINDING_VERSION, HOST_CGROUP_PARENT_ENV,
    HostCgroupBinding, HostCgroupConfig, HostCgroupScope, host_cgroup_cleanup_timing,
    is_inside_cgroup_mount, is_strictly_inside, run_root_name, sanitize_run_component,
    validate_parent_path,
};
pub mod credential;
pub mod destination_decider;
pub mod host;
mod ip;
pub mod limits;
pub mod params;
pub mod path;
pub mod retention;
pub mod scheduling;
pub mod schema;
pub mod service;
pub mod subscription_auth;
pub mod tier;

pub use audit::{
    AuditConfig, AuditFloor, AuditLevel, AuditLimits, AuditMode, AuditPolicy, EventClass,
    OBSERVATION_EVENT_KINDS, event_class, resolve_effective_audit,
};
pub use cost::{LlmCostBudget, PricingRow, select_pricing};
pub use credential::{
    credential_like_name, extract_mcp_destinations, mcp_destination_is_allowed,
    redact_all_query_values, redact_credential_assignments_in_text, redact_header_values,
    redact_urls_in_text, sanitize_diagnostic_value,
};
pub use destination_decider::{
    DECIDER_INPUT_LIMIT_BYTES, DECIDER_OUTPUT_LIMIT_BYTES, DECIDER_PROTOCOL_VERSION,
    DEFAULT_DECIDER_TIMEOUT_SECONDS, MAX_DECIDER_TIMEOUT_SECONDS, MIN_DECIDER_TIMEOUT_SECONDS,
    decider_request_json, decider_verdict_allows, effective_decider_timeout_seconds,
};
pub use host::{is_loopback_host, validate_host};
pub use ip::{ip_is_denied_when_opted_in, ip_literal};
pub use limits::{
    DEFAULT_ANCHORED_READ_LINES_CEILING, DEFAULT_ANCHORED_READ_WINDOW_LINES,
    DEFAULT_CATALOG_FETCH_TIMEOUT_SECONDS, DEFAULT_DIRECT_MCP_TOOL_VALUE_BYTES,
    DEFAULT_FOREACH_ITERATIONS, DEFAULT_FOREACH_PARALLELISM, DEFAULT_GC_INTERVAL_SECS,
    DEFAULT_GC_KEEP, DEFAULT_GC_KEEP_FAILED, DEFAULT_HTTP_BODY_LIMIT_BYTES,
    DEFAULT_JOURNAL_SCAN_WINDOW_BYTES, DEFAULT_LLM_CONTEXT_LIMIT_BYTES, DEFAULT_MAX_ACTIVE_RUNS,
    DEFAULT_MAX_ASSET_BYTES, DEFAULT_MAX_AUDIT_TOTAL_BYTES, DEFAULT_MAX_DIRECTORY_SCAN_ENTRIES,
    DEFAULT_MAX_JOURNAL_EVENT_BYTES, DEFAULT_MAX_JOURNAL_EVENT_COUNT,
    DEFAULT_MAX_JOURNAL_TOTAL_BYTES, DEFAULT_MAX_REQUEST_BYTES, DEFAULT_MAX_SKILL_LIBRARY_ENTRIES,
    DEFAULT_MAX_STATE_BYTES, DEFAULT_MAX_TOTAL_STEPS, DEFAULT_MAX_TRACKED_RUNS,
    DEFAULT_MCP_MAX_RESPONSE_BYTES, DEFAULT_MCP_TIMEOUT_SECONDS, DEFAULT_METRICS_GENERATOR_LIMIT,
    DEFAULT_PATCH_BYTES, DEFAULT_PATCH_BYTES_CEILING, DEFAULT_PATCH_EDITS,
    DEFAULT_PATCH_HUNKS_CEILING, DEFAULT_PROVIDER_REQUEST_TIMEOUT_SECONDS,
    DEFAULT_QUEUED_RESUMER_SECS, DEFAULT_RATE_LIMIT_MAX_IDENTITIES, DEFAULT_READ_CACHE_BYTES,
    DEFAULT_STORE_RESCAN_SECS, GENERATED_PACKAGE_ENTRIES, IDEMPOTENCY_HEADER,
    IDEMPOTENCY_MAX_ENTRIES, IDEMPOTENCY_SWEEP_INTERVAL, IDEMPOTENCY_SWEEP_MAX_ENTRIES,
    IDEMPOTENCY_TTL, JOURNAL_POLL_CHANNEL_CAPACITY, JOURNAL_POLL_INTERVAL_MILLIS,
    LIVE_EVENT_CHANNEL_CAPACITY, MAX_AGENT_ITERATIONS, MAX_AGENT_TOOL_CALLS,
    MAX_COMMAND_RESULT_FILES, MAX_CONFIRM_INPUT_BYTES, MAX_CREDENTIAL_FILE_BYTES,
    MAX_DIRECTORY_SCAN_ENTRIES, MAX_FALLBACK_MODELS, MAX_INTERACTIVE_INPUT_BYTES,
    MAX_JOURNAL_POLL_INTERVAL_MILLIS, MAX_JOURNAL_SCAN_WINDOW_BYTES,
    MAX_LIVE_EVENT_CHANNEL_CAPACITY, MAX_METRICS_GENERATOR_LIMIT, MAX_METRICS_PINNED_GENERATORS,
    MAX_METRICS_PINNED_ID_BYTES, MAX_PATCH_TARGET_BYTES, MAX_RATE_LIMIT_MAX_IDENTITIES,
    MAX_RETRY_ATTEMPTS, MAX_RETRY_BACKOFF_MS, MAX_RUN_LABEL_BYTES, MAX_RUN_LABELS,
    MAX_SHUTDOWN_PHASE_SECS, MAX_SIGNING_KEY_BYTES, MAX_STORE_RESCAN_SECS, MAX_WEB_SEARCH_RESULTS,
    MIN_DIRECTORY_SCAN_ENTRIES, MIN_JOURNAL_POLL_INTERVAL_MILLIS, MIN_JOURNAL_SCAN_WINDOW_BYTES,
    MIN_LIVE_EVENT_CHANNEL_CAPACITY, MIN_METRICS_GENERATOR_LIMIT, MIN_PATCH_BYTES, MIN_PATCH_EDITS,
    MIN_RATE_LIMIT_MAX_IDENTITIES, MIN_SHUTDOWN_PHASE_SECS, MIN_STORE_RESCAN_SECS,
    OperationalLimits, TOOL_EVENT_VALUE_LIMIT_BYTES, catalog_fetch_timeout,
    effective_provider_timeout_seconds, operational_limits, parse_bool_env, parse_bounded_env,
    parse_positive_env, read_env_value, set_deployment_operational_limits,
};
pub use params::{params_schema, string_array_schema, string_schema};
pub use path::{
    is_safe_glob_pattern, is_safe_path_component, is_safe_relative_path, normalize_path_prefix,
    path_collision_key, path_is_within_prefix, portable_relative_path, validate_path_set,
};
pub use retention::{RetentionPolicy, directory_scan_limit_from_env};
pub use scheduling::{ElapsedBudgetMode, PreemptionMode, PreemptionQueuePosition};
pub use schema::{
    MAX_JSON_SCHEMA_BYTES, MAX_JSON_SCHEMA_DEPTH, MAX_JSON_SCHEMA_NODES,
    MAX_JSON_SCHEMA_OBJECT_MEMBERS, MAX_JSON_SCHEMA_STRING_BYTES, MAX_PATTERN_BACKTRACK_LIMIT,
    compile_bounded_validator, validate_bounded_json_schema,
};
pub use service::{binary_stem, default_service_name};
pub use subscription_auth::{
    DEFAULT_CLIENT_ID_HINT, DEFAULT_ISSUER, DEFAULT_REGISTRATION_CLIENT_ID, DEFAULT_RESOURCE,
    DEFAULT_SCOPES, SubscriptionAuthConfig,
};
pub use tier::{
    CostRates, CostTier, CostTierError, carry_pinned_rates, max_cost_rates, select_cost_tier,
    validate_cost_tiers,
};

#[cfg(target_os = "linux")]
pub mod host_cgroup_launch;
