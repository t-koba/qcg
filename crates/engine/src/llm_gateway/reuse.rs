//! Continuation reuse: a repeated, identical model request is answered from
//! the source run's recorded response instead of the provider.
use super::types::LlmGateway;
use crate::StepError;
use camino::{Utf8Path, Utf8PathBuf};
use contract::NodeDef;
use llm::{ChatRequest, ChatResponse, TokenUsage};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

/// Recorded `(seq, memo_ref)` pairs by `(node, request digest)`.
type Calls = BTreeMap<(String, String), VecDeque<(u64, String, bool)>>;

const MEMO_DIR: &str = "llm-memo";

/// Memo sidecar record: the recorded segment response plus the
/// failed-attempt usage the gateway settled into the run budget while
/// reaching it.
///
/// `failed_usage` is `None` when the sidecar carries no such field: the
/// charge is unknown, never zero. A missing field covers every pre-change
/// memo — both the pre-082bd721 era (the gateway settled nothing and the
/// fresh path counted nothing, so the journal may hold a token-less
/// `llm_route_failed` or none at all) and the cb19ece8 era (the gateway
/// did settle and report failed usage to its caller, but the memo never
/// persisted it). The sidecar alone cannot distinguish those eras, and
/// journal-derived attribution at memo-hit time is rejected: `llm_route_failed`
/// carries the node but no request digest or segment identity, so two
/// sequential same-node completions (fill retries, agent turns) or two
/// concurrent nodes leave the same-node window ambiguous — e.g. node `a`
/// failing 95 tokens for digest A then node `b` failing 50 tokens interleave
/// as `route_failed(a)`, `route_failed(b)`, `llm_call(a)`, `memo(a)`: a
/// node-filtered window still cannot tell which failure belongs to which
/// digest once retries, multi-segment turns and continuation markers are
/// involved, and token-less failures plus `llm_cost_unresolved` liabilities
/// need separate handling per era. Recomputing is therefore refused and
/// `None` fails closed at local ceilings (exhaustion, no provider dispatch,
/// no journal double-settle: the run-budget side stays with the journal,
/// never the memo). `Some` — including `Some(zero)` for a genuinely
/// failure-free segment — replays exactly. Continuation re-records preserve
/// `None` (the re-recorded sidecar omits the field) and never invent
/// `Some(zero)`.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct MemoRecord {
    #[serde(flatten)]
    response: ChatResponse,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failed_usage: Option<TokenUsage>,
}

/// Recorded responses of a source run, by node and request digest, consumed
/// once each in journal order.
pub struct ReuseSource {
    run_id: String,
    metadata: Utf8PathBuf,
    calls: Mutex<Calls>,
}

impl ReuseSource {
    /// Indexes successful nodes and individually acknowledged Anthropic segments.
    pub fn from_events(run_id: &str, metadata: &Utf8Path, events: &[Value]) -> Self {
        let succeeded: BTreeSet<&str> = events
            .iter()
            .filter(|event| event["t"] == "step_finished" && event["status"] == "success")
            .filter_map(|event| event["node"].as_str())
            .collect();
        let mut calls = BTreeMap::<_, VecDeque<_>>::new();
        for event in events.iter().filter(|event| event["t"] == "llm_memo") {
            let continuation = event["anthropic_continuation"] == true;
            if let (Some(node), Some(digest), Some(name), Some(seq)) = (
                event["node"]
                    .as_str()
                    .filter(|node| continuation || succeeded.contains(node)),
                event["request_digest"].as_str(),
                event["memo_ref"].as_str(),
                event["seq"].as_u64(),
            ) {
                calls
                    .entry((node.to_string(), digest.to_string()))
                    .or_default()
                    .push_back((seq, name.to_string(), continuation));
            }
        }
        Self {
            run_id: run_id.to_string(),
            metadata: metadata.to_owned(),
            calls: Mutex::new(calls),
        }
    }
}

/// Reuse configuration of one step: recording is on, a source is optional.
#[derive(Clone)]
pub(crate) struct ReuseCtx {
    pub(crate) source: Option<Arc<ReuseSource>>,
    pub(crate) metadata: Utf8PathBuf,
}

/// Digest of everything the provider is asked: the node and the full request.
pub(super) fn request_digest(node: &NodeDef, request: &ChatRequest) -> Result<String, StepError> {
    let bytes =
        serde_json::to_vec(&json!({ "node": node.id, "type": node.kind, "request": request }))?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

impl LlmGateway<'_> {
    /// Records responses and, with a source, reuses them when `enabled`.
    pub fn with_reuse(
        mut self,
        enabled: bool,
        source: Option<Arc<ReuseSource>>,
        metadata: &Utf8Path,
    ) -> Self {
        self.reuse = enabled.then(|| ReuseCtx {
            source,
            metadata: metadata.to_owned(),
        });
        self
    }

    /// Digest for a reuse-enabled gateway, `None` when reuse is off.
    pub(crate) fn reuse_digest(
        &self,
        node: &NodeDef,
        request: &ChatRequest,
    ) -> Result<Option<String>, StepError> {
        self.reuse
            .as_ref()
            .map(|_| request_digest(node, request))
            .transpose()
    }

    /// A missing normal memo can be regenerated. A recorded Anthropic segment
    /// must verify, or continuing could repeat a billed search.
    ///
    /// The restored failed-attempt usage travels with the response so the
    /// caller's local ceilings count the same spend as the recorded
    /// execution; `None` means the sidecar predates the field and local
    /// ceilings must fail closed rather than count zero.
    pub(crate) fn reuse_response(
        &self,
        node: &NodeDef,
        digest: &str,
    ) -> Result<Option<(ChatResponse, Option<TokenUsage>)>, StepError> {
        let Some(source) = self.reuse.as_ref().and_then(|reuse| reuse.source.as_ref()) else {
            return Ok(None);
        };
        let Some((seq, name, continuation)) = source.calls.lock().ok().and_then(|mut calls| {
            calls
                .get_mut(&(node.id.clone(), digest.to_string()))?
                .pop_front()
        }) else {
            return Ok(None);
        };
        let restored = (|| {
            let record: MemoRecord =
                serde_json::from_value(read_model_state(&source.metadata, &name)?)?;
            self.scan_response(node, &record.response)?;
            self.record_response(
                node,
                digest,
                &record.response,
                record.failed_usage.as_ref(),
                Some((&source.run_id, seq)),
                continuation,
            )?;
            Ok((record.response, record.failed_usage))
        })();
        if continuation {
            restored.map(Some)
        } else {
            Ok(restored.ok())
        }
    }

    /// Persists a response beside the journal and records its digest.
    /// The settled failed-attempt usage (`Some`, including `Some(zero)`)
    /// is stored alongside the response so a memo hit replays the same
    /// local-ceiling accounting; `None` omits the field so a later replay
    /// still fails closed instead of inventing zero.
    pub(crate) fn record_response(
        &self,
        node: &NodeDef,
        digest: &str,
        response: &ChatResponse,
        failed_usage: Option<&TokenUsage>,
        reused_from: Option<(&str, u64)>,
        continuation: bool,
    ) -> Result<(), StepError> {
        let Some(reuse) = &self.reuse else {
            return Ok(());
        };
        let record = MemoRecord {
            response: response.clone(),
            failed_usage: failed_usage.cloned(),
        };
        let bytes = serde_json::to_vec(&record)?;
        if bytes.len() > policy::DEFAULT_MAX_STATE_BYTES && !continuation {
            return Ok(());
        }
        let name = write_model_state_bytes(&reuse.metadata, &bytes)?;
        let mut event = json!({ "node": node.id, "request_digest": digest, "memo_ref": name });
        if continuation {
            event["anthropic_continuation"] = json!(true);
        }
        if let Some((run_id, seq)) = reused_from {
            event["reused_from"] = json!({ "run_id": run_id, "seq": seq });
        }
        if continuation {
            self.journal.durable_event("llm_memo", event)
        } else {
            self.journal.event("llm_memo", event)
        }
        .map_err(|error| StepError::failed(&node.id, error.to_string()))
    }
}

/// Stores opaque model state beside the journal; only the verified digest is public.
pub fn write_model_state(metadata: &Utf8Path, state: &Value) -> Result<String, StepError> {
    write_model_state_bytes(metadata, &serde_json::to_vec(state)?)
}

fn write_model_state_bytes(metadata: &Utf8Path, bytes: &[u8]) -> Result<String, StepError> {
    if bytes.len() > policy::DEFAULT_MAX_STATE_BYTES {
        return Err(StepError::failed(
            "llm",
            "model state exceeds the response memo size limit",
        ));
    }
    let name = hex::encode(Sha256::digest(bytes));
    let dir = metadata.join(MEMO_DIR);
    std::fs::create_dir_all(&dir)?;
    files::write_sidecar_atomic(&dir.join(format!("{name}.json")), bytes)?;
    Ok(name)
}

pub fn read_model_state(metadata: &Utf8Path, name: &str) -> Result<Value, StepError> {
    let invalid = || StepError::failed("llm", "private model state is missing or did not verify");
    if name.len() != 64 || !name.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(invalid());
    }
    let path = metadata.join(MEMO_DIR).join(format!("{name}.json"));
    let bytes = files::read_nofollow_bounded(&path, Some(policy::DEFAULT_MAX_STATE_BYTES))
        .map_err(|_| invalid())?;
    if hex::encode(Sha256::digest(&bytes)) != name {
        return Err(invalid());
    }
    serde_json::from_slice(&bytes).map_err(|_| invalid())
}
