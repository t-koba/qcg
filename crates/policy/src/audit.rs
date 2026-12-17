//! Event classification and audit policy.
//!
//! The durable/observation split is a mechanism fact, not a configuration
//! choice: state-bearing records must be durable. The gateway explicitly promotes
//! `llm_route_failed` with known token usage or an unresolved hosted-search
//! liability to the durable path; ordinary token-less route failures retain
//! their observation classification.
//! Observation kinds are listed here so every layer (contract validation,
//! engine writer, service readers) agrees on what audit policy may filter.
//! Any kind not listed is durable, so a newly added durable record is never
//! silently dropped by an unclassified audit policy.

use crate::TOOL_EVENT_VALUE_LIMIT_BYTES;
use crate::limits::DEFAULT_MAX_AUDIT_TOTAL_BYTES;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Record classification. `Durable` records build `RunState` and are never
/// filtered. `Observation` records carry audit detail only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventClass {
    Durable,
    Observation,
}

/// Observation record kinds. A kind that `RunState::apply` folds into state
/// must never appear here unless its state-bearing form is explicitly promoted
/// to the durable path (usage-bearing or hosted-search-liability
/// `llm_route_failed`). Durable
/// records that carry no state (operator diagnostics such as
/// `foreach_sibling_ignored`) stay durable on purpose: they are journal
/// history that an audit policy must not be able to filter away. Tool backend
/// resolution is durable for the same reason: its argv proof must reach
/// `qcg run --json` stdout independently of audit policy.
pub const OBSERVATION_EVENT_KINDS: &[&str] = &[
    "graph_resolved",
    "step_retry",
    "step_replayed",
    "foreach_iteration",
    "foreach_budget_exhausted",
    "repair_attempt_finished",
    "regenerate_attempt_finished",
    "llm_delta",
    "agent_delegated",
    "agent_completed",
    "agent_failed",
    "agent_handoff",
    "context_compacted",
    "llm_validation_failed",
    "llm_route_failed",
    "tool_call",
    "guardrail_evaluated",
    "guardrail_error",
    "guardrail_tripwire",
    "user_interaction",
    "out_of_contract",
    "side_effect",
    "dry_run",
    "artifact",
];

/// Classifies a record kind. Unknown kinds are durable (fail-safe).
pub fn event_class(kind: &str) -> EventClass {
    if OBSERVATION_EVENT_KINDS.contains(&kind) {
        EventClass::Observation
    } else {
        EventClass::Durable
    }
}

/// Per-class audit persistence mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuditMode {
    /// Persist the record as written (default; matches the pre-policy
    /// behavior where every observation record was stored).
    #[default]
    Full,
    /// Persist a digest of the payload instead of its content.
    Digest,
    /// Do not persist the record. It is also not broadcast: a filtered
    /// record is indistinguishable from a record the run never emitted.
    Off,
}

/// Audit preset declared by the contract designer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuditLevel {
    /// Persist every observation record (default).
    #[default]
    Standard,
    /// Persist no observation record unless a class override raises it.
    Minimal,
}

impl AuditLevel {
    pub fn default_mode(self) -> AuditMode {
        match self {
            Self::Standard => AuditMode::Full,
            Self::Minimal => AuditMode::Off,
        }
    }
}

/// Deployment-wide audit floor. A floor can only tighten, never loosen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuditFloor {
    /// No floor: the contract decides.
    #[default]
    Minimal,
    /// Every observation record is persisted regardless of contract policy.
    Standard,
}

impl AuditFloor {
    /// Applies the floor to a policy. The floor is expressed as the minimum
    /// per-class mode; `Minimal` imposes no constraint.
    pub fn apply(self, policy: &mut AuditPolicy) {
        if self == Self::Standard {
            policy.default_mode = AuditMode::Full;
            policy.classes.retain(|_, mode| *mode == AuditMode::Full);
        }
    }
}

/// Contract `[audit]` section.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AuditConfig {
    #[serde(default)]
    pub level: AuditLevel,
    /// Per-kind overrides. Keys must be observation kinds.
    #[serde(default)]
    pub classes: BTreeMap<String, AuditMode>,
    /// Total audit bytes retained for the run before degradation.
    #[serde(default)]
    pub max_bytes: Option<usize>,
    /// Audit record count retained for the run before degradation.
    #[serde(default)]
    pub max_events: Option<usize>,
    /// Maximum serialized arguments or result bytes retained in one tool-call event.
    /// Unset uses the 32 KiB mechanism ceiling.
    #[serde(default)]
    pub max_tool_value_bytes: Option<usize>,
}

impl AuditConfig {
    /// Resolves the per-value tool-call event threshold under the default
    /// operational limits. An explicit value is honored as configured;
    /// contract validation refuses values above the ceiling instead of
    /// clamping them. Unset resolves to the lower of the shipped 32 KiB
    /// default and `OperationalLimits::default().audit_tool_value_bytes`.
    /// Production callers with a runtime policy use
    /// [`Self::tool_event_value_limit_bytes_with`].
    pub fn tool_event_value_limit_bytes(&self) -> usize {
        self.tool_event_value_limit_bytes_with(&crate::OperationalLimits::default())
    }

    pub fn tool_event_value_limit_bytes_with(&self, limits: &crate::OperationalLimits) -> usize {
        self.max_tool_value_bytes
            .unwrap_or_else(|| TOOL_EVENT_VALUE_LIMIT_BYTES.min(limits.audit_tool_value_bytes))
    }

    /// Resolves the direct `mcp.call` event detail limit under the default
    /// operational limits. An explicit `max_tool_value_bytes` is honored even
    /// above the shipped default when the deployment ceiling allows it. Unset
    /// resolves to the lower of the shipped 64 KiB default and
    /// `OperationalLimits::default().direct_mcp_tool_value_bytes`. Production
    /// callers with a runtime policy use
    /// [`Self::direct_tool_event_value_limit_bytes_with`].
    pub fn direct_tool_event_value_limit_bytes(&self) -> usize {
        self.direct_tool_event_value_limit_bytes_with(&crate::OperationalLimits::default())
    }

    pub fn direct_tool_event_value_limit_bytes_with(
        &self,
        limits: &crate::OperationalLimits,
    ) -> usize {
        self.max_tool_value_bytes.unwrap_or_else(|| {
            crate::DEFAULT_DIRECT_MCP_TOOL_VALUE_BYTES.min(limits.direct_mcp_tool_value_bytes)
        })
    }

    /// Raises this configuration to the deployment floor. A `Standard` floor
    /// forces every observation class to `Full` and discards lower overrides.
    pub fn apply_floor(&mut self, floor: AuditFloor) {
        if floor == AuditFloor::Standard {
            self.level = AuditLevel::Standard;
            self.classes.retain(|_, mode| *mode == AuditMode::Full);
        }
    }

    /// H02: applies a per-run audit raise recorded at admission. A
    /// `Standard` raise upgrades a `Minimal` contract to `Standard`; any
    /// other combination is a no-op (a raise never loosens a `Standard`
    /// contract, and `Minimal` stays `Minimal` without a raise).
    pub fn apply_raise(&mut self, raise: Option<AuditLevel>) {
        if raise == Some(AuditLevel::Standard) && self.level == AuditLevel::Minimal {
            self.level = AuditLevel::Standard;
        }
    }
}

/// H02: the single effective-audit resolution shared by admission,
/// restart recovery, and peer takeover. `raise` is the journaled per-run
/// request, `floor` the current deployment floor. Both can only tighten:
/// a `Minimal` contract without either stays `Minimal`.
pub fn resolve_effective_audit(
    config: &mut AuditConfig,
    raise: Option<AuditLevel>,
    floor: AuditFloor,
) {
    config.apply_raise(raise);
    config.apply_floor(floor);
}

/// Resolved audit policy handed to the writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditPolicy {
    pub default_mode: AuditMode,
    pub classes: BTreeMap<String, AuditMode>,
}

impl Default for AuditPolicy {
    fn default() -> Self {
        Self {
            default_mode: AuditMode::Full,
            classes: BTreeMap::new(),
        }
    }
}

impl AuditPolicy {
    /// Validates class keys and resolves the preset under the default
    /// operational limits. Durable kinds are rejected: accepting them would
    /// claim a filter that cannot exist. Production callers with a runtime
    /// policy use [`Self::from_config_with_limits`].
    pub fn from_config(config: &AuditConfig) -> Result<Self, String> {
        Self::from_config_with_limits(config, &crate::OperationalLimits::default())
    }

    pub fn from_config_with_limits(
        config: &AuditConfig,
        limits: &crate::OperationalLimits,
    ) -> Result<Self, String> {
        if config
            .max_bytes
            .is_some_and(|value| value == 0 || value > DEFAULT_MAX_AUDIT_TOTAL_BYTES)
        {
            return Err(format!(
                "audit max_bytes must be between 1 and {DEFAULT_MAX_AUDIT_TOTAL_BYTES}"
            ));
        }
        if config
            .max_events
            .is_some_and(|value| value == 0 || value > crate::DEFAULT_MAX_JOURNAL_EVENT_COUNT)
        {
            return Err(format!(
                "audit max_events must be between 1 and {}",
                crate::DEFAULT_MAX_JOURNAL_EVENT_COUNT
            ));
        }
        if config.max_tool_value_bytes.is_some_and(|value| {
            value == 0
                || value > limits.audit_tool_value_bytes
                || value > limits.direct_mcp_tool_value_bytes
        }) {
            let effective = limits
                .audit_tool_value_bytes
                .min(limits.direct_mcp_tool_value_bytes);
            return Err(format!(
                "audit max_tool_value_bytes must be between 1 and {effective}"
            ));
        }
        for kind in config.classes.keys() {
            if event_class(kind) == EventClass::Durable {
                return Err(format!(
                    "audit class `{kind}` is a durable record and cannot be filtered"
                ));
            }
        }
        Ok(Self {
            default_mode: config.level.default_mode(),
            classes: config.classes.clone(),
        })
    }

    /// Raises the policy to the deployment floor. A `Standard` floor forces
    /// every observation class to `Full`, discarding lower overrides.
    pub fn apply_floor(&mut self, floor: AuditFloor) {
        floor.apply(self);
    }

    pub fn mode_for(&self, kind: &str) -> AuditMode {
        self.classes.get(kind).copied().unwrap_or(self.default_mode)
    }

    pub fn is_full(&self) -> bool {
        self.default_mode == AuditMode::Full
            && self.classes.values().all(|mode| *mode == AuditMode::Full)
    }
}

/// Audit retention bounds. Breaching one degrades audit persistence for the
/// run (recorded durably) instead of failing the run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AuditLimits {
    pub max_event_bytes: Option<usize>,
    pub max_total_bytes: Option<usize>,
    pub max_event_count: Option<usize>,
}

impl AuditLimits {
    /// Resolves the effective observation bounds. An unset `max_bytes` is not
    /// "unbounded": it takes [`DEFAULT_MAX_AUDIT_TOTAL_BYTES`], so both the
    /// writer and every reader share one hard cap.
    pub fn from_config(config: &AuditConfig) -> Self {
        Self {
            max_event_bytes: Some(crate::DEFAULT_MAX_JOURNAL_EVENT_BYTES),
            max_total_bytes: Some(
                config
                    .max_bytes
                    .unwrap_or(DEFAULT_MAX_AUDIT_TOTAL_BYTES)
                    .min(DEFAULT_MAX_AUDIT_TOTAL_BYTES),
            ),
            max_event_count: Some(
                config
                    .max_events
                    .unwrap_or(crate::DEFAULT_MAX_JOURNAL_EVENT_COUNT)
                    .min(crate::DEFAULT_MAX_JOURNAL_EVENT_COUNT),
            ),
        }
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        for (resource, value) in [
            ("audit max_bytes", self.max_total_bytes),
            ("audit max_events", self.max_event_count),
        ] {
            if value == Some(0) {
                return Err(resource);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durable_fold_kinds_are_classified_durable() {
        for kind in [
            "run_queued",
            "run_started",
            "run_resumed",
            "step_started",
            "step_finished",
            "step_skipped",
            "llm_call",
            "llm_cost_unresolved",
            "agent_checkpoint",
            "agent_file_changes",
            "resource",
            "confirm_request",
            "run_waiting",
            "user_answered",
            "user_confirmed",
            "user_cancel_requested",
            "mcp_input_pending",
            "mcp_continuation_consumed",
            "mcp_continuation_resumed",
            "operation_started",
            "operation_finished",
            "run_finished",
            "run_error",
            "run_canceled",
            "run_interrupted",
            "state_patched",
            "repair_attempt_started",
            "regenerate_attempt_started",
            "audit_degraded",
        ] {
            assert_eq!(
                event_class(kind),
                EventClass::Durable,
                "`{kind}` is folded into RunState and must be durable"
            );
        }
    }

    #[test]
    fn observation_kinds_are_classified_observation() {
        for kind in OBSERVATION_EVENT_KINDS {
            assert_eq!(
                event_class(kind),
                EventClass::Observation,
                "`{kind}` is listed as observation"
            );
        }
    }

    #[test]
    fn tool_backend_resolved_is_durable() {
        assert_eq!(event_class("tool_backend_resolved"), EventClass::Durable);
        assert!(
            !OBSERVATION_EVENT_KINDS.contains(&"tool_backend_resolved"),
            "backend resolution proof must not be audit-filterable"
        );
    }

    #[test]
    fn minimal_level_disables_observation_unless_overridden() {
        let config = AuditConfig {
            level: AuditLevel::Minimal,
            classes: BTreeMap::from([("side_effect".to_string(), AuditMode::Full)]),
            ..Default::default()
        };
        let policy = AuditPolicy::from_config(&config).expect("config should resolve");
        assert_eq!(policy.mode_for("llm_delta"), AuditMode::Off);
        assert_eq!(policy.mode_for("side_effect"), AuditMode::Full);
        assert_eq!(policy.mode_for("tool_call"), AuditMode::Off);
    }

    #[test]
    fn durable_class_override_is_rejected() {
        let config = AuditConfig {
            classes: BTreeMap::from([("run_finished".to_string(), AuditMode::Off)]),
            ..Default::default()
        };
        let error = AuditPolicy::from_config(&config).expect_err("durable class must be rejected");
        assert!(
            error.contains("run_finished"),
            "the error names the kind: {error}"
        );
    }

    #[test]
    fn standard_floor_forces_full_and_discards_lower_overrides() {
        let config = AuditConfig {
            level: AuditLevel::Minimal,
            classes: BTreeMap::from([
                ("llm_delta".to_string(), AuditMode::Off),
                ("tool_call".to_string(), AuditMode::Digest),
            ]),
            ..Default::default()
        };
        let mut policy = AuditPolicy::from_config(&config).expect("config should resolve");
        policy.apply_floor(AuditFloor::Standard);
        assert_eq!(policy.mode_for("llm_delta"), AuditMode::Full);
        assert_eq!(policy.mode_for("tool_call"), AuditMode::Full);
        assert!(policy.is_full());
    }

    #[test]
    fn tool_value_limit_defaults_and_rejects_out_of_range_values() {
        let default = AuditConfig::default();
        assert_eq!(
            default.tool_event_value_limit_bytes(),
            TOOL_EVENT_VALUE_LIMIT_BYTES
        );
        assert!(AuditPolicy::from_config(&default).is_ok());

        for invalid in [0, TOOL_EVENT_VALUE_LIMIT_BYTES + 1] {
            let config = AuditConfig {
                max_tool_value_bytes: Some(invalid),
                ..AuditConfig::default()
            };
            let error = AuditPolicy::from_config(&config)
                .expect_err("out-of-range tool value threshold must fail closed");
            assert!(error.contains("max_tool_value_bytes"), "{error}");
        }

        let config = AuditConfig {
            max_tool_value_bytes: Some(1),
            ..AuditConfig::default()
        };
        assert_eq!(config.tool_event_value_limit_bytes(), 1);
        assert!(AuditPolicy::from_config(&config).is_ok());

        let config = AuditConfig {
            max_tool_value_bytes: Some(TOOL_EVENT_VALUE_LIMIT_BYTES),
            ..AuditConfig::default()
        };
        assert_eq!(
            config.tool_event_value_limit_bytes(),
            TOOL_EVENT_VALUE_LIMIT_BYTES
        );
        assert!(AuditPolicy::from_config(&config).is_ok());
    }

    #[test]
    fn direct_tool_value_limit_keeps_shipped_default_and_honors_override() {
        assert_eq!(
            AuditConfig::default().direct_tool_event_value_limit_bytes(),
            crate::DEFAULT_DIRECT_MCP_TOOL_VALUE_BYTES
        );
        let configured = AuditConfig {
            max_tool_value_bytes: Some(1024),
            ..AuditConfig::default()
        };
        assert_eq!(configured.direct_tool_event_value_limit_bytes(), 1024);
        // A configured value above the shipped default is honored as
        // resolved: validity is enforced at contract validation against the
        // deployment ceiling, never by silently clamping here.
        let raised = AuditConfig {
            max_tool_value_bytes: Some(crate::DEFAULT_DIRECT_MCP_TOOL_VALUE_BYTES + 1),
            ..AuditConfig::default()
        };
        assert_eq!(
            raised.direct_tool_event_value_limit_bytes(),
            crate::DEFAULT_DIRECT_MCP_TOOL_VALUE_BYTES + 1,
            "a configured value must not be clamped to the shipped default"
        );
        let general_raised = AuditConfig {
            max_tool_value_bytes: Some(TOOL_EVENT_VALUE_LIMIT_BYTES + 1),
            ..AuditConfig::default()
        };
        assert_eq!(
            general_raised.tool_event_value_limit_bytes(),
            TOOL_EVENT_VALUE_LIMIT_BYTES + 1,
            "a configured general value must not be clamped to 32 KiB"
        );
    }

    #[test]
    fn zero_audit_limit_is_invalid() {
        let limits = AuditLimits {
            max_total_bytes: Some(0),
            ..Default::default()
        };
        assert_eq!(limits.validate(), Err("audit max_bytes"));
    }
}

#[cfg(test)]
mod audit_ceiling_tests {
    use super::*;

    #[test]
    fn omitted_tool_value_thresholds_respect_lowered_deployment_ceilings() {
        let limits = crate::OperationalLimits {
            audit_tool_value_bytes: 1024,
            direct_mcp_tool_value_bytes: 2048,
            ..Default::default()
        };
        let config = AuditConfig::default();
        assert_eq!(config.tool_event_value_limit_bytes_with(&limits), 1024);
        assert_eq!(
            config.direct_tool_event_value_limit_bytes_with(&limits),
            2048
        );
        let explicit = AuditConfig {
            max_tool_value_bytes: Some(512),
            ..Default::default()
        };
        assert_eq!(explicit.tool_event_value_limit_bytes_with(&limits), 512);
        assert_eq!(
            explicit.direct_tool_event_value_limit_bytes_with(&limits),
            512
        );
    }
}
