use anyhow::{Context, Result};
use camino::{Utf8Path, Utf8PathBuf};
use model::OutputManifest;
use serde_json::{Value, json};
use service::{
    DirectRun, read_run_events, read_run_inputs, read_run_output_manifest, resolve_run_dir,
    run_generator_root_with_operational_limits,
};
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) struct ReplayRequest {
    pub(crate) runs_dir: Utf8PathBuf,
    pub(crate) id: String,
    pub(crate) generator: Option<Utf8PathBuf>,
    pub(crate) output: Option<Utf8PathBuf>,
    pub(crate) reuse_seed: bool,
    pub(crate) answers: BTreeMap<String, Value>,
    pub(crate) confirmations: BTreeMap<String, bool>,
    pub(crate) json_output: bool,
}

pub(crate) async fn replay_run(
    request: ReplayRequest,
    deployment: crate::CliDeployment,
) -> Result<()> {
    let ReplayRequest {
        runs_dir,
        id,
        generator,
        output,
        reuse_seed,
        answers,
        confirmations,
        json_output,
    } = request;
    let original_dir = resolve_run_dir(&runs_dir, &id)?;
    let output_dir = match output {
        Some(output) => output,
        None => {
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .context("system clock is before unix epoch")?
                .as_millis();
            runs_dir.join(format!("{id}-replay-{timestamp}"))
        }
    };
    ensure_replay_output_is_distinct(&original_dir, &output_dir)?;

    let operational_limits = *deployment.operational_limits();
    let service = crate::local_cli_service(Utf8PathBuf::new(), runs_dir.to_path_buf(), deployment)?;
    service.reconcile_replay_source(&id).await?;
    let source_events = if is_direct_run_id(&id) || reuse_seed {
        Some(read_run_events(&original_dir)?)
    } else {
        None
    };
    if is_direct_run_id(&id) {
        ensure_direct_replay_output_is_distinct(
            &id,
            source_events
                .as_deref()
                .context("direct source events were not read")?,
            &output_dir,
        )?;
    }
    let inputs = read_run_inputs(&original_dir)?;
    let replay_seed = if reuse_seed {
        Some(replay_seed_from_events(
            source_events
                .as_deref()
                .context("replay source events were not read")?,
            &original_dir,
        )?)
    } else {
        None
    };
    let generator_path = match generator {
        Some(path) => path.clone(),
        None => run_generator_root_with_operational_limits(&original_dir, &operational_limits)?,
    };
    let original_manifest = read_run_output_manifest(&original_dir)?;
    let replay_manifest = service
        .run_generator_path(DirectRun {
            generator_path: generator_path.clone(),
            inputs,
            output_dir: output_dir.clone(),
            json_events: false,
            interactive: false,
            answers,
            confirmations,
            llm_seed_override: replay_seed,
            cancellation: Default::default(),
        })
        .await?;
    let comparison = compare_output_manifests(original_manifest.as_ref(), &replay_manifest);
    let result = json!({
        "source_run": id,
        "source_dir": original_dir,
        "generator_path": generator_path,
        "replay_dir": output_dir,
        "matched": comparison.get("matched").and_then(Value::as_bool).unwrap_or(false),
        "comparison": comparison,
        "replay_seed": replay_seed,
        "artifacts": replay_manifest.artifacts,
    });
    if json_output {
        println!("{}", serde_json::to_string_pretty(&result)?);
    } else {
        println!(
            "replayed {id} -> {}",
            result["replay_dir"].as_str().unwrap_or("")
        );
        println!(
            "matched: {}",
            result
                .get("matched")
                .and_then(Value::as_bool)
                .unwrap_or(false)
        );
        if let Some(seed) = replay_seed {
            println!("replay_seed: {seed}");
        }
        if let Some(changes) = result
            .get("comparison")
            .and_then(|value| value.get("changes"))
            .and_then(Value::as_array)
        {
            for change in changes {
                println!("{}", serde_json::to_string(change)?);
            }
        }
    }
    Ok(())
}

fn ensure_replay_output_is_distinct(source_dir: &Utf8Path, output_dir: &Utf8Path) -> Result<()> {
    let source_meta = service::canonicalized_future_path(&service::run_meta_dir(source_dir))?;
    let replay_meta =
        service::canonicalized_future_path(&service::direct_run_meta_dir(output_dir))?;
    if replay_meta == source_meta {
        anyhow::bail!(
            "replay output `{output_dir}` reuses the source run journal; choose a separate output directory"
        );
    }

    let source = service::canonicalized_future_path(source_dir)?;
    let output = service::canonicalized_future_path(output_dir)?;
    if output.starts_with(&source) {
        anyhow::bail!(
            "replay output `{output_dir}` is inside the source run directory; choose a separate output directory"
        );
    }
    Ok(())
}

fn ensure_direct_replay_output_is_distinct(
    source_id: &str,
    source_events: &[api::RunEvent],
    output_dir: &Utf8Path,
) -> Result<()> {
    let source_output_dir = source_events
        .iter()
        .find_map(|event| {
            event
                .data
                .run_started()
                .and_then(|identity| identity.direct_output_dir.as_deref())
        })
        .with_context(|| {
            format!(
                "direct source run `{source_id}` does not record its output directory; refusing replay"
            )
        })?;
    let source_output_dir = Utf8Path::new(source_output_dir);
    if !source_output_dir.is_absolute() {
        anyhow::bail!(
            "direct source run `{source_id}` records a non-absolute output directory; refusing replay"
        );
    }
    let source_output = service::canonicalized_future_path(source_output_dir)?;
    let output = service::canonicalized_future_path(output_dir)?;
    if output.starts_with(&source_output) {
        anyhow::bail!(
            "replay output `{output_dir}` aliases the direct source output; choose a separate output directory"
        );
    }
    Ok(())
}

fn is_direct_run_id(id: &str) -> bool {
    id.strip_prefix("direct-").is_some_and(|digest| {
        digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}

pub(crate) async fn export_run_trace(
    runs_dir: &Utf8Path,
    id: &str,
    output: Option<&Utf8Path>,
    endpoint: Option<&str>,
) -> Result<()> {
    let run_dir = resolve_run_dir(runs_dir, id)?;
    let events = read_run_events(&run_dir)?;
    // Bind first/last once: later indexing must never assume non-emptiness
    // separately from this check.
    let (Some(first), Some(last)) = (events.first(), events.last()) else {
        anyhow::bail!("run `{id}` has no trace events");
    };
    if events
        .iter()
        .any(|event| event.run_id != id || event.trace_id != first.trace_id)
    {
        anyhow::bail!("run `{id}` contains inconsistent trace identity");
    }
    let trace_id = first.trace_id.clone();
    let start = event_time_unix_nano(first)?;
    let end = event_time_unix_nano(last)?.max(start.saturating_add(1));
    // The root span reflects the run's durable settlement, not any single
    // recoverable step failure. The last terminal event decides it; a journal
    // without one has not settled yet, so leave the status UNSET instead of
    // claiming success.
    let run_status_code = events
        .iter()
        .rev()
        .find(|event| api::is_terminal_event_kind(&event.kind))
        .map(|event| event_status_code(&event.kind, &event.data))
        .unwrap_or(0);
    let run_span_id = api::span_id_for_scope(id, "run");
    let mut spans = vec![json!({
        "traceId": trace_id,
        "spanId": run_span_id,
        "name": format!("run {id}"),
        "kind": 1,
        "startTimeUnixNano": start.to_string(),
        "endTimeUnixNano": end.to_string(),
        "attributes": [otlp_string_attribute("run.id", id)],
        "status": { "code": run_status_code }
    })];
    let mut node_ranges = BTreeMap::<String, (u64, u64)>::new();
    for event in &events {
        let Some(node) = event.path.as_ref().map(model::NodePath::as_str) else {
            continue;
        };
        let timestamp = event_time_unix_nano(event)?;
        node_ranges
            .entry(node.to_string())
            .and_modify(|range| range.1 = timestamp.max(range.1))
            .or_insert((timestamp, timestamp));
    }
    // A synthetic step span describes the node's durable outcome, so it must
    // not claim OK when the last terminal event for that node failed.
    let mut step_codes = BTreeMap::<String, u8>::new();
    for event in &events {
        // Engine hook failures identify the node in `hook`, not `node`, and
        // are not given a `path` by the journal envelope. Read both so the
        // failed hook's own step span does not stay OK.
        let hook_node = || match &event.data {
            api::RunEventData::Unknown(value) => value.get("hook").and_then(Value::as_str),
            _ => None,
        };
        let node = event
            .path
            .as_ref()
            .map(model::NodePath::as_str)
            .or_else(hook_node);
        let Some(node) = node else {
            continue;
        };
        if api::is_failure_event_kind(&event.kind) || event.kind == "step_finished" {
            step_codes.insert(
                node.to_string(),
                event_status_code(&event.kind, &event.data),
            );
        }
    }
    for (node, (node_start, node_end)) in &node_ranges {
        spans.push(json!({
            "traceId": trace_id,
            "spanId": api::span_id_for_scope(id, &format!("step:{node}")),
            "parentSpanId": run_span_id,
            "name": format!("step {node}"),
            "kind": 1,
            "startTimeUnixNano": node_start.to_string(),
            "endTimeUnixNano": node_end.saturating_add(1).to_string(),
            "attributes": [otlp_string_attribute("node.id", node)],
            "status": { "code": step_codes.get(node).copied().unwrap_or(1) }
        }));
    }
    for event in &events {
        let seq = event.seq;
        let kind = event.kind.as_str();
        let timestamp = event_time_unix_nano(event)?;
        let parent = event
            .parent_span_id
            .clone()
            .unwrap_or_else(|| run_span_id.clone());
        let mut attributes = vec![
            otlp_string_attribute("event.kind", kind),
            json!({ "key": "event.seq", "value": { "intValue": seq.to_string() } }),
        ];
        if let Some(node) = event.path.as_ref().map(model::NodePath::as_str) {
            attributes.push(otlp_string_attribute("node.id", node));
        }
        // `operation_finished` is not a registered schema, so the registry
        // leaves its data as raw JSON. Borrow that for the shared classifier
        // and `error.type` instead of serializing every event: OK spans emit
        // no payload, so converting their data is pure overhead.
        let raw_data = match &event.data {
            api::RunEventData::Unknown(value) => Some(value),
            _ => None,
        };
        let status_code = if raw_data.is_some_and(|data| api::failed_operation_attempt(kind, data))
        {
            2
        } else {
            event_status_code(kind, &event.data)
        };
        if status_code == 2 {
            let error_type = match raw_data {
                _ if api::is_llm_route_event(kind) => kind.to_owned(),
                Some(data) => api::error_type_for(kind, data),
                None => {
                    let data = serde_json::to_value(&event.data)?;
                    api::error_type_for(kind, &data)
                }
            };
            attributes.push(otlp_string_attribute("error.type", &error_type));
        }
        let mut span = json!({
            "traceId": trace_id,
            "spanId": event.span_id,
            "parentSpanId": parent,
            "name": format!("event {kind}"),
            "kind": 1,
            "startTimeUnixNano": timestamp.to_string(),
            "endTimeUnixNano": timestamp.saturating_add(1).to_string(),
            "attributes": attributes,
            "status": { "code": status_code }
        });
        if let Some(inference) = api::LlmRouteSpan::from_typed(&event.data) {
            inference.apply(&mut span);
        }
        spans.push(span);
    }
    let payload = json!({
        "resourceSpans": [{
            "resource": {
                "attributes": [otlp_string_attribute("service.name", &policy::default_service_name())]
            },
            "scopeSpans": [{
                "scope": { "name": "harness", "version": env!("CARGO_PKG_VERSION") },
                "spans": spans
            }]
        }]
    });
    let encoded = serde_json::to_vec_pretty(&payload)?;
    if let Some(path) = output {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, &encoded)?;
    }
    if let Some(endpoint) = endpoint {
        let response = crate::http::export_client()?
            .post(endpoint)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(encoded.clone())
            .send()
            .await
            .with_context(|| format!("failed to export trace to `{endpoint}`"))?;
        // `error_for_status` treats 3xx as success, but a final redirect or
        // 300 reply is not an accepted export. Only a 2xx may be parsed for
        // partial success. Report the numeric status alone: neither a
        // collector body nor a transport detail belongs in this diagnostic.
        if !response.status().is_success() {
            anyhow::bail!(
                "trace exporter returned a non-success HTTP status ({})",
                response.status().as_u16()
            );
        }
        // A 2xx is not necessarily full success: OTLP collectors report
        // dropped spans in the response body. Read it with the shared bounded
        // reader and parser so both exporters observe the same contract; a
        // rejected batch is never silently resent.
        let body = server::read_bounded_body(response, 64 * 1024)
            .await
            .map_err(anyhow::Error::msg)
            .with_context(|| format!("failed to read OTLP response from `{endpoint}`"))?;
        let outcome = server::parse_partial_success(&body)
            .map_err(anyhow::Error::msg)
            .with_context(|| format!("invalid OTLP response from `{endpoint}`"))?;
        if outcome.rejected_spans > 0 {
            let detail = if outcome.error_message.is_empty() {
                String::new()
            } else {
                format!(" ({})", outcome.error_message)
            };
            anyhow::bail!(
                "OTLP collector partially accepted the trace: {} spans rejected{}; no automatic resend was performed",
                outcome.rejected_spans,
                detail
            );
        }
        if !outcome.error_message.is_empty() {
            eprintln!(
                "warning: OTLP collector `{endpoint}` reported: {}",
                outcome.error_message
            );
        }
    }
    if output.is_none() && endpoint.is_none() {
        // serde_json emits valid UTF-8 by construction; a failure here is
        // corrupt serializer output and fails closed instead of panicking.
        println!(
            "{}",
            String::from_utf8(encoded)
                .map_err(|error| anyhow::anyhow!("trace payload is not valid UTF-8: {error}"))?
        );
    } else {
        if let Some(path) = output {
            println!("wrote OTLP trace `{path}`");
        }
        if let Some(endpoint) = endpoint {
            println!("exported OTLP trace to `{endpoint}`");
        }
    }
    Ok(())
}

/// OTLP span status (1 = OK, 2 = ERROR) for a run event. Terminal failure
/// markers and failed/unsettled step outcomes are ERROR; a `run_finished`
/// uses its durable `status` so a failed run is never exported as OK. This
/// matches the resident OTLP exporter's mapping. A recoverable step failure
/// is not terminal and does not decide the run's own status. OK is explicit
/// rather than Unset: for a generic event it means the event indicates no
/// failure, not confirmed run/step completion; only `run_finished` and
/// `step_finished` carry a durable terminal outcome. `operation_finished`
/// carries a durable per-event outcome in its payload, mapped only for its
/// own span; the enclosing run/step spans still rely on terminal markers.
/// Terminal success is a validated result, which the Stable Trace API permits
/// as Ok.
fn event_status_code(kind: &str, data: &api::RunEventData) -> u8 {
    if api::is_failure_event_kind(kind) {
        return 2;
    }
    match data {
        api::RunEventData::RunFinished(data) => match data.status {
            api::RunCompletionStatus::Success => 1,
            api::RunCompletionStatus::Failed => 2,
        },
        api::RunEventData::StepFinished(data) => match data.status {
            api::StepStatus::Success
            | api::StepStatus::Repaired
            | api::StepStatus::Routed
            | api::StepStatus::Regenerated
            | api::StepStatus::AnsweredOnFail => 1,
            _ => 2,
        },
        _ => 1,
    }
}

fn event_time_unix_nano(event: &api::RunEvent) -> Result<u64> {
    api::otlp_unix_nano(&event.ts)
        .ok_or_else(|| anyhow::anyhow!("invalid OTLP timestamp `{}`", event.ts))
}

fn otlp_string_attribute(key: &str, value: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": value } })
}

#[cfg(test)]
pub(crate) fn replay_seed_from_journal(run_dir: &Utf8Path) -> Result<u64> {
    let events = read_run_events(run_dir)?;
    replay_seed_from_events(&events, run_dir)
}

fn replay_seed_from_events(events: &[api::RunEvent], run_dir: &Utf8Path) -> Result<u64> {
    events
        .iter()
        .find_map(|event| match &event.data {
            api::RunEventData::LlmCall(data) => data.seed,
            _ => None,
        })
        .with_context(|| format!("run `{run_dir}` does not record an LLM seed"))
}

fn compare_output_manifests(original: Option<&OutputManifest>, replay: &OutputManifest) -> Value {
    let Some(original) = original else {
        return json!({
            "matched": false,
            "changes": [{ "kind": "missing_original_outputs" }],
        });
    };
    let mut changes = Vec::new();
    let original_by_path: BTreeMap<_, _> = original
        .artifacts
        .iter()
        .map(|artifact| (artifact.path.as_str(), artifact))
        .collect();
    let replay_by_path: BTreeMap<_, _> = replay
        .artifacts
        .iter()
        .map(|artifact| (artifact.path.as_str(), artifact))
        .collect();
    for (path, original_artifact) in &original_by_path {
        match replay_by_path.get(path) {
            Some(replay_artifact) => {
                if original_artifact.sha256 != replay_artifact.sha256
                    || original_artifact.bytes != replay_artifact.bytes
                {
                    changes.push(json!({
                        "kind": "changed",
                        "path": path,
                        "original": {
                            "sha256": original_artifact.sha256,
                            "bytes": original_artifact.bytes,
                        },
                        "replay": {
                            "sha256": replay_artifact.sha256,
                            "bytes": replay_artifact.bytes,
                        },
                    }));
                }
            }
            None => changes.push(json!({ "kind": "missing_in_replay", "path": path })),
        }
    }
    for path in replay_by_path.keys() {
        if !original_by_path.contains_key(path) {
            changes.push(json!({ "kind": "new_in_replay", "path": path }));
        }
    }
    json!({
        "matched": changes.is_empty(),
        "changes": changes,
    })
}
