use model::NodePath;
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize, de::Error as DeError};
use serde_json::Value;

use super::completion::{LaggedAction, LaggedEventData};
use super::core::{RunEventData, TERMINAL_EVENT_KINDS, run_event_data_schemas};

#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct RunEvent {
    pub seq: u64,
    pub ts: String,
    pub run_id: String,
    pub trace_id: String,
    pub span_id: String,
    #[serde(default)]
    pub parent_span_id: Option<String>,
    #[serde(default)]
    pub path: Option<NodePath>,
    pub kind: String,
    pub data: RunEventData,
}

/// Internal streamed journal kinds without public payload schemas; engine folding and OpenAPI share this list.
pub const INTERNAL_RUN_EVENT_KINDS: &[&str] = &[
    "audit_degraded",
    "budget_charged",
    "effect_closed",
    "effect_intent",
    "effect_unresolved",
    "elapsed_exceeded",
    "foreach_sibling_drained",
    "foreach_iteration_settled",
    "foreach_sibling_ignored",
    "hook_failed",
    "hook_replayed",
    "hook_skipped",
    "llm_cost_unresolved",
    "mcp_authorization_required",
    "mcp_continuation_consumed",
    "mcp_continuation_resumed",
    "mcp_destination_decision",
    "mcp_input_pending",
    "operation_finished",
    "operation_repeated",
    "parallel_replay_authorized",
    "parallel_task_joined",
    "operation_started",
    "run_forked",
    "run_yielded",
    "state_patched",
    "step_interrupted",
    "step_timeout",
    "user_answered",
    "user_cancel_requested",
    "user_confirmed",
];

/// Transport-only kinds carry opaque payloads; `stream_error` closes with failure.
pub const TRANSPORT_RUN_EVENT_KINDS: &[&str] = &["shutdown", STREAM_ERROR_KIND];

/// Failure-close marker the events endpoint synthesizes.
pub const STREAM_ERROR_KIND: &str = "stream_error";

/// Shutdown marker the events endpoint synthesizes while the server drains.
pub const SHUTDOWN_KIND: &str = "shutdown";

/// Every kind the run-event stream can deliver: the public registry, the
/// internal journal records, and the transport markers.
pub fn all_run_event_kinds() -> Vec<&'static str> {
    let mut kinds: Vec<&'static str> = run_event_data_schemas()
        .into_iter()
        .map(|(kind, _)| kind)
        .collect();
    kinds.extend_from_slice(INTERNAL_RUN_EVENT_KINDS);
    kinds.extend_from_slice(TRANSPORT_RUN_EVENT_KINDS);
    kinds.sort_unstable();
    kinds
}

/// Reports whether a run-event kind ends its stream.
pub fn is_terminal_event_kind(kind: &str) -> bool {
    TERMINAL_EVENT_KINDS.contains(&kind)
}

/// Event kinds that record an error outcome even when the run later recovers.
/// Both OTLP trace exporters share this list so one journal is never reported
/// as OK by one exporter and ERROR by another. Run/step outcome fields are
/// mapped separately from kind. `stream_error` is a transport-only SSE marker
/// that is never journaled and never reaches an exporter, so it is excluded.
pub const FAILURE_EVENT_KINDS: &[&str] = &[
    "audit_degraded",
    "elapsed_exceeded",
    "run_error",
    "run_canceled",
    "run_interrupted",
    "hook_failed",
    "step_interrupted",
    "step_timeout",
    "agent_failed",
    "guardrail_error",
    "guardrail_tripwire",
    "llm_validation_failed",
    "llm_route_failed",
    "llm_cost_unresolved",
    "out_of_contract",
];

/// Reports whether a run-event kind records a failure outcome.
pub fn is_failure_event_kind(kind: &str) -> bool {
    FAILURE_EVENT_KINDS.contains(&kind)
}

/// OTLP `error.type` for a failed event: the recorded structured reason code
/// when present, otherwise the event kind. Both trace exporters derive it here
/// so one journal cannot report different error types.
pub fn error_type_for(kind: &str, data: &Value) -> String {
    data.get("reason")
        .and_then(|reason| reason.get("code").and_then(Value::as_str))
        .unwrap_or(kind)
        .to_owned()
}

/// Reports whether an event records a failed external-operation attempt.
///
/// `operation_finished` is a mixed-outcome kind and stays OUT of
/// `FAILURE_EVENT_KINDS`: a successful attempt is not a failure. Only the
/// payload `status` decides, fail-closed like the engine's state fold, so a
/// missing or unknown status counts as a failure. The enclosing step/run
/// outcome is mapped separately from terminal markers and is not changed.
/// Both OTLP trace exporters share this helper so one journal cannot report
/// different attempt outcomes.
pub fn failed_operation_attempt(kind: &str, data: &Value) -> bool {
    kind == "operation_finished" && data.get("status").and_then(Value::as_str) != Some("success")
}

impl<'de> Deserialize<'de> for RunEvent {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct RawRunEvent {
            seq: u64,
            ts: String,
            run_id: String,
            trace_id: String,
            span_id: String,
            #[serde(default)]
            parent_span_id: Option<String>,
            #[serde(default)]
            path: Option<NodePath>,
            kind: String,
            data: Value,
        }

        let raw = RawRunEvent::deserialize(deserializer)?;
        let data = RunEventData::parse(&raw.kind, raw.data).map_err(D::Error::custom)?;
        Ok(Self {
            seq: raw.seq,
            ts: raw.ts,
            run_id: raw.run_id,
            trace_id: raw.trace_id,
            span_id: raw.span_id,
            parent_span_id: raw.parent_span_id,
            path: raw.path,
            kind: raw.kind,
            data,
        })
    }
}

impl RunEvent {
    pub fn from_flat(value: &Value) -> Result<Self, String> {
        let object = value
            .as_object()
            .ok_or_else(|| "run event must be an object".to_string())?;
        let seq = object
            .get("seq")
            .and_then(Value::as_u64)
            .ok_or_else(|| "run event seq is required".to_string())?;
        let required_string = |field: &str, label: &str| {
            object
                .get(field)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| format!("run event {label} is required"))
        };
        let ts = required_string("ts", "ts")?;
        let kind = required_string("t", "kind")?;
        let run_id = required_string("run_id", "run_id")?;
        let trace_id = required_string("trace_id", "trace_id")?;
        let span_id = required_string("span_id", "span_id")?;
        let path = object
            .get("node")
            .and_then(Value::as_str)
            .map(NodePath::root);
        let mut data = object.clone();
        for common in [
            "seq",
            "ts",
            "t",
            "run_id",
            "trace_id",
            "span_id",
            "parent_span_id",
            "node",
        ] {
            data.remove(common);
        }
        let data = RunEventData::parse(&kind, Value::Object(data))?;
        Ok(Self {
            seq,
            ts,
            run_id,
            trace_id,
            span_id,
            parent_span_id: object
                .get("parent_span_id")
                .and_then(Value::as_str)
                .map(str::to_string),
            path,
            kind,
            data,
        })
    }

    pub fn lagged(run_id: impl Into<String>, seq: u64) -> Self {
        let run_id = run_id.into();
        Self {
            seq,
            ts: chrono::Utc::now().to_rfc3339(),
            trace_id: trace_id_for_run(&run_id),
            span_id: span_id_for_seq(seq),
            parent_span_id: None,
            run_id,
            path: None,
            kind: "lagged".into(),
            data: RunEventData::Lagged(LaggedEventData {
                action: LaggedAction::ResyncSnapshot,
            }),
        }
    }
}

pub fn trace_id_for_run(run_id: &str) -> String {
    let compact = run_id
        .bytes()
        .filter(|byte| byte.is_ascii_hexdigit())
        .map(|byte| (byte as char).to_ascii_lowercase())
        .collect::<String>();
    if compact.len() == 32 && compact.bytes().any(|byte| byte != b'0') {
        return compact;
    }
    let mut state = [0xcbf29ce484222325_u64, 0x84222325cbf29ce4_u64];
    for (index, byte) in run_id.bytes().enumerate() {
        let slot = index & 1;
        state[slot] ^= u64::from(byte);
        state[slot] = state[slot].wrapping_mul(0x100000001b3);
    }
    format!("{:016x}{:016x}", state[0], state[1])
}

pub fn span_id_for_seq(seq: u64) -> String {
    format!("{:016x}", seq.max(1))
}

pub fn span_id_for_scope(run_id: &str, scope: &str) -> String {
    let mut state = 0xcbf29ce484222325_u64;
    for byte in run_id.bytes().chain(*b":").chain(scope.bytes()) {
        state ^= u64::from(byte);
        state = state.wrapping_mul(0x100000001b3);
    }
    if state == 0 {
        state = 1;
    }
    format!("{state:016x}")
}

/// Build the W3C trace-context parent for a run scope represented by qcg's
/// existing trace and span identifiers.
pub fn traceparent_for_scope(run_id: &str, scope: &str) -> String {
    format!(
        "00-{}-{}-01",
        trace_id_for_run(run_id),
        span_id_for_scope(run_id, scope)
    )
}
