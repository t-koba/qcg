use anyhow::{Context, Result};
use api::{RunEvent, RunEventData, RunIdentityEventData};
use camino::{Utf8Path, Utf8PathBuf};
use contract::Contract;
use model::{NodePath, RunMetrics};
use serde::Serialize;
use serde_json::{Value, json};
use service::{
    RunSummary, list_run_summaries, load_run_contract_with_operational_limits, read_run_events,
    resolve_run_dir, run_summary, terminal_metrics, terminal_run_summary,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};

pub(crate) fn directory_scan_limit() -> Result<usize> {
    policy::retention::directory_scan_limit_from_env().map_err(anyhow::Error::msg)
}

pub(crate) fn list_runs(
    runs_dir: &Utf8Path,
    state: Option<&str>,
    generator: Option<&str>,
) -> Result<()> {
    let max_scan_entries = directory_scan_limit()?;
    for (summary, _) in list_run_summaries(runs_dir, max_scan_entries)? {
        if let Some(want) = state
            && summary.status != want
        {
            continue;
        }
        if let Some(want) = generator
            && summary.generator != want
        {
            continue;
        }
        println!(
            "{}\t{}\t{}\t{}\t{}\t{}",
            summary.run_id,
            summary.status,
            summary.generator,
            summary.started_at,
            summary
                .invalidation
                .as_ref()
                .map(|r| format!(
                    "invalidated: {} ({} at {})",
                    r.reason, r.actor_label, r.invalidated_at
                ))
                .unwrap_or_default(),
            summary.direct_run_hint().unwrap_or_default()
        );
    }
    Ok(())
}

pub(crate) fn show_run(
    runs_dir: &Utf8Path,
    id: &str,
    json_output: bool,
    diagnose: bool,
) -> Result<()> {
    let run_dir = resolve_run_dir(runs_dir, id)?;
    let summary = run_summary(&run_dir)?;
    if json_output {
        if diagnose {
            let diagnosis = diagnose_run(&run_dir)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "summary": summary.to_json(),
                    "diagnosis": diagnosis,
                }))?
            );
        } else {
            println!("{}", serde_json::to_string_pretty(&summary.to_json())?);
        }
        return Ok(());
    }
    println!("run: {id}");
    println!("status: {}", summary.status);
    if summary.unresolved_effect {
        println!(
            "warning: an external effect remains unresolved; qcg has not proved that the effect stopped; reconcile it manually before treating this run as complete"
        );
    }
    if let Some(hint) = summary.direct_run_hint() {
        println!("{hint}");
    }
    if let Some(record) = &summary.invalidation {
        println!(
            "invalidated: {} ({} at {})",
            record.reason, record.actor_label, record.invalidated_at
        );
    }
    println!("generator: {}", summary.generator);
    if !summary.started_at.is_empty() {
        println!("started_at: {}", summary.started_at);
    }
    if let Some(finished_at) = &summary.finished_at {
        println!("finished_at: {finished_at}");
    }
    if let Some(inputs) = summary.to_json()["inputs"].as_object()
        && !inputs.is_empty()
    {
        println!("inputs:");
        for (field, value) in inputs {
            if let (Some(name), Some(bytes), Some(sha256)) = (
                value.get("name").and_then(Value::as_str),
                value.get("bytes").and_then(Value::as_u64),
                value.get("sha256").and_then(Value::as_str),
            ) {
                println!("  {field}\t{name}\t{bytes} bytes\t{sha256}");
            } else {
                println!("  {field}\t{value}");
            }
        }
    }
    if !summary.artifacts.is_empty() {
        println!("artifacts:");
        for artifact in &summary.artifacts {
            println!(
                "  {}\t{} bytes\t{}",
                artifact.path, artifact.bytes, artifact.sha256
            );
        }
    }
    match service::read_run_metrics(&run_dir) {
        Ok(Some(metrics)) => print_run_metrics(&metrics),
        Ok(None) => println!("metrics: no recorded activity yet"),
        Err(error) => println!("metrics: unavailable ({error})"),
    }
    if diagnose {
        let diagnosis = diagnose_run(&run_dir)?;
        print_diagnosis(&diagnosis);
    }
    Ok(())
}

pub(crate) fn compare_runs(
    runs_dir: &Utf8Path,
    reference_id: &str,
    candidate_id: &str,
    allow_variant: bool,
    operational_limits: &policy::OperationalLimits,
    json_output: bool,
) -> Result<()> {
    let reference = read_completed_run(runs_dir, reference_id, "reference", operational_limits)?;
    let candidate = read_completed_run(runs_dir, candidate_id, "candidate", operational_limits)?;
    let comparison = compare_completed(&reference, &candidate, allow_variant, &mut None)?;
    if json_output {
        let mut report = serde_json::to_value(comparison)?;
        report["reference"] = json!(RunReport::from(&reference.summary));
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        let mut out = io::stdout().lock();
        let reference = RunReport::from(&reference.summary);
        write_run_report(&mut out, "reference", reference)?;
        write_run_report(&mut out, "candidate", comparison.candidate)?;
        write_effect_warning(&mut out, "reference", reference)?;
        write_effect_warning(&mut out, "candidate", comparison.candidate)?;
        write_comparison(&mut out, &comparison)?;
    }
    Ok(())
}

pub(crate) fn compare_run_set(
    runs_dir: &Utf8Path,
    reference_id: &str,
    candidate_ids: &[String],
    allow_variant: bool,
    operational_limits: &policy::OperationalLimits,
    json_output: bool,
) -> Result<()> {
    let mut ids = BTreeSet::new();
    for id in candidate_ids.iter().map(String::as_str) {
        anyhow::ensure!(
            id != reference_id && ids.insert(id),
            "repeated run ID {id:?}"
        );
    }
    let reference = read_completed_run(runs_dir, reference_id, "reference", operational_limits)?;
    let reference_report = RunReport::from(&reference.summary);
    let mut reference_nodes = None;
    let mut candidates = Vec::new();
    let mut pattern_counts = BTreeMap::<_, usize>::new();
    // Buffer only redacted reports, so an invalid member cannot leave a partial report.
    let mut text = Vec::new();
    if !json_output {
        write_run_report(&mut text, "reference", reference_report)?;
        write_effect_warning(&mut text, "reference", reference_report)?;
    }
    for id in ids {
        let candidate = read_completed_run(runs_dir, id, "candidate", operational_limits)?;
        let comparison =
            compare_completed(&reference, &candidate, allow_variant, &mut reference_nodes)?;
        if let Some(first) = &comparison.first_divergence {
            *pattern_counts.entry(Pattern::from(first)).or_default() += 1;
        }
        if json_output {
            candidates.push(serde_json::to_value(comparison)?);
        } else {
            writeln!(text)?;
            write_run_report(&mut text, "candidate", comparison.candidate)?;
            write_effect_warning(&mut text, "candidate", comparison.candidate)?;
            write_comparison(&mut text, &comparison)?;
        }
    }
    if json_output {
        let patterns: Vec<_> = pattern_counts
            .into_iter()
            .map(|(pattern, count)| PatternCount { pattern, count })
            .collect();
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "reference": reference_report, "candidates": candidates, "patterns": patterns,
            }))?
        );
    } else {
        writeln!(text, "\nFirst divergence patterns (candidate count):")?;
        if pattern_counts.is_empty() {
            writeln!(text, "  None")?;
        }
        for (pattern, count) in pattern_counts {
            writeln!(text, "  {count}\t{}", serde_json::to_string(&pattern)?)?;
        }
        io::stdout().lock().write_all(&text)?;
    }
    Ok(())
}

#[derive(Clone, Copy, Serialize)]
struct RunReport<'a> {
    run_id: &'a str,
    status: &'a str,
    unresolved_effect: bool,
}

impl<'a> From<&'a RunSummary> for RunReport<'a> {
    fn from(summary: &'a RunSummary) -> Self {
        Self {
            run_id: &summary.run_id,
            status: &summary.status,
            unresolved_effect: summary.unresolved_effect,
        }
    }
}

#[derive(Serialize)]
struct Comparison<'a> {
    candidate: RunReport<'a>,
    comparable: bool,
    reasons: Vec<&'static str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    variant_reasons: Vec<&'static str>,
    first_divergence: Option<Divergence<'a>>,
    later_divergences: usize,
    metrics: Option<RunMetricsComparison>,
}

#[derive(Serialize)]
struct RunMetricsComparison {
    duration_ms: MetricComparison,
    steps_executed: MetricComparison,
    steps_failed: MetricComparison,
    llm_calls: MetricComparison,
    tokens_input: MetricComparison,
    tokens_output: MetricComparison,
    cost_microusd: MetricComparison,
}

#[derive(Serialize)]
struct MetricComparison {
    reference: u64,
    candidate: u64,
    delta: MetricDelta,
}

#[derive(Serialize)]
#[serde(tag = "direction", content = "magnitude", rename_all = "snake_case")]
enum MetricDelta {
    Increase(u64),
    Decrease(u64),
    Unchanged,
}

impl MetricComparison {
    fn new(reference: u64, candidate: u64) -> Self {
        let delta = match candidate.cmp(&reference) {
            std::cmp::Ordering::Greater => MetricDelta::Increase(candidate - reference),
            std::cmp::Ordering::Less => MetricDelta::Decrease(reference - candidate),
            std::cmp::Ordering::Equal => MetricDelta::Unchanged,
        };
        Self {
            reference,
            candidate,
            delta,
        }
    }
}

impl std::fmt::Display for MetricDelta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Increase(magnitude) => write!(f, "+{magnitude}"),
            Self::Decrease(magnitude) => write!(f, "-{magnitude}"),
            Self::Unchanged => f.write_str("0"),
        }
    }
}

struct CompletedRun {
    summary: RunSummary,
    events: Vec<RunEvent>,
    metrics: Option<RunMetrics>,
}

fn compare_completed<'a, 'r: 'a>(
    reference: &'r CompletedRun,
    candidate: &'a CompletedRun,
    allow_variant: bool,
    reference_nodes: &mut Option<NodeObservations<'r>>,
) -> Result<Comparison<'a>> {
    let (reasons, variant_reasons) =
        comparison_reasons(&reference.events, &candidate.events, allow_variant);
    let comparable = reasons.is_empty();
    let (mut first, later) = if comparable {
        let reference_nodes = match reference_nodes {
            Some(nodes) => nodes,
            None => reference_nodes.insert(node_observations(&reference.events)?),
        };
        let candidate_nodes = node_observations(&candidate.events)?;
        first_node_divergence(reference_nodes, &candidate_nodes)
    } else {
        (None, 0)
    };
    if comparable && first.is_none() && reference.summary.status != candidate.summary.status {
        first = Some(Divergence::RunStatus {
            reference: &reference.summary.status,
            candidate: &candidate.summary.status,
        });
    }
    let metrics = run_metrics_comparison(
        reference.metrics.as_ref(),
        candidate.metrics.as_ref(),
        comparable,
    );
    Ok(Comparison {
        candidate: RunReport::from(&candidate.summary),
        comparable,
        reasons,
        variant_reasons,
        first_divergence: first,
        later_divergences: later,
        metrics,
    })
}

fn write_run_report(out: &mut impl Write, label: &str, run: RunReport<'_>) -> Result<()> {
    writeln!(out, "{label}: {:?} ({})", run.run_id, run.status)?;
    Ok(())
}

fn write_effect_warning(out: &mut impl Write, label: &str, run: RunReport<'_>) -> Result<()> {
    if run.unresolved_effect {
        writeln!(
            out,
            "warning: {label} run has an unresolved external effect; qcg has not proved that the effect stopped"
        )?;
    }
    Ok(())
}

fn write_metric(out: &mut impl Write, name: &str, metric: &MetricComparison) -> Result<()> {
    writeln!(
        out,
        "  {name}: {} -> {} (delta {})",
        metric.reference, metric.candidate, metric.delta
    )?;
    Ok(())
}

fn write_run_metrics(out: &mut impl Write, comparison: &Comparison<'_>) -> Result<()> {
    if !comparison.comparable {
        writeln!(out, "Run metrics not compared (task contexts differ).")?;
    } else if let Some(metrics) = &comparison.metrics {
        writeln!(out, "Run metrics (reference -> candidate):")?;
        write_metric(out, "duration_ms", &metrics.duration_ms)?;
        write_metric(out, "steps_executed", &metrics.steps_executed)?;
        write_metric(out, "steps_failed", &metrics.steps_failed)?;
        write_metric(out, "llm_calls", &metrics.llm_calls)?;
        write_metric(out, "tokens_input", &metrics.tokens_input)?;
        write_metric(out, "tokens_output", &metrics.tokens_output)?;
        write_metric(out, "cost_microusd", &metrics.cost_microusd)?;
    } else {
        writeln!(
            out,
            "Run metrics unavailable (terminal metrics were not recorded)."
        )?;
    }
    Ok(())
}

fn write_comparison(out: &mut impl Write, comparison: &Comparison<'_>) -> Result<()> {
    if !comparison.variant_reasons.is_empty() {
        writeln!(out, "Variant identity differences (--allow-variant):")?;
        for reason in &comparison.variant_reasons {
            writeln!(out, "  - {reason}")?;
        }
    }
    let later = comparison.later_divergences;
    match &comparison.first_divergence {
        Some(Divergence::NodeObservation {
            node,
            observation,
            payload_changed,
            reference,
            candidate,
        }) => {
            writeln!(
                out,
                "First divergence at node {:?}, observation {observation}:",
                node.as_str()
            )?;
            for (label, side) in [("reference", reference), ("candidate", candidate)] {
                match side {
                    Some(side) => writeln!(out, "  {label}: {}", serde_json::to_string(side)?)?,
                    None => writeln!(out, "  {label}: no observation")?,
                }
            }
            if *payload_changed {
                writeln!(out, "  Payload changed (values redacted)")?;
            }
            writeln!(out, "Later divergences: {later}")?;
        }
        Some(Divergence::RunStatus {
            reference,
            candidate,
        }) => {
            writeln!(
                out,
                "First divergence: run status ({reference} vs {candidate})"
            )?;
            writeln!(out, "Later divergences: {later}")?;
        }
        None if comparison.comparable => writeln!(out, "Observed step behavior matches.")?,
        None => {
            writeln!(out, "Runs are incomparable:")?;
            for reason in &comparison.reasons {
                writeln!(out, "  - {reason}")?;
            }
        }
    }
    write_run_metrics(out, comparison)?;
    Ok(())
}

fn run_metrics_comparison(
    reference: Option<&RunMetrics>,
    candidate: Option<&RunMetrics>,
    comparable: bool,
) -> Option<RunMetricsComparison> {
    if !comparable {
        return None;
    }
    let (Some(reference), Some(candidate)) = (reference, candidate) else {
        return None;
    };
    Some(RunMetricsComparison {
        duration_ms: MetricComparison::new(reference.duration_ms, candidate.duration_ms),
        steps_executed: MetricComparison::new(reference.steps_executed, candidate.steps_executed),
        steps_failed: MetricComparison::new(reference.steps_failed, candidate.steps_failed),
        llm_calls: MetricComparison::new(reference.llm_calls, candidate.llm_calls),
        tokens_input: MetricComparison::new(reference.tokens_input, candidate.tokens_input),
        tokens_output: MetricComparison::new(reference.tokens_output, candidate.tokens_output),
        cost_microusd: MetricComparison::new(reference.cost_microusd, candidate.cost_microusd),
    })
}

fn read_completed_run(
    runs_dir: &Utf8Path,
    id: &str,
    side: &str,
    operational_limits: &policy::OperationalLimits,
) -> Result<CompletedRun> {
    // Comparisons are meaningful only for the exact recorded package. Keep
    // journal and package errors generic because malformed values may be unsafe.
    let dir = resolve_run_dir(runs_dir, id)
        .map_err(|_| anyhow::anyhow!("cannot resolve {side} run {id:?}"))?;
    load_run_contract_with_operational_limits(&dir, operational_limits)
        .map_err(|_| anyhow::anyhow!("cannot read {side} run journal for {id:?}"))?;
    let events = read_run_events(&dir)
        .map_err(|_| anyhow::anyhow!("cannot read {side} run journal for {id:?}"))?;
    // Require settlement in both the merged event view and the durable state.
    let terminal = events.iter().rev().find(|event| {
        api::is_terminal_event_kind(&event.kind)
            || event.data.run_started().is_some()
            || matches!(
                event.kind.as_str(),
                "run_resumed" | "user_answered" | "user_confirmed"
            )
    });
    anyhow::ensure!(
        terminal.is_some_and(|event| api::is_terminal_event_kind(&event.kind)),
        "{side} run {id:?} must be terminal"
    );
    let summary = terminal_run_summary(&dir)
        .map_err(|_| anyhow::anyhow!("cannot summarize {side} run {id:?}"))?
        .with_context(|| format!("{side} run {id:?} must be terminal"))?;
    let metrics = terminal_metrics(&events);
    Ok(CompletedRun {
        summary,
        events,
        metrics,
    })
}

fn admissions(events: &[RunEvent]) -> impl Iterator<Item = &RunIdentityEventData> {
    events.iter().filter_map(|event| event.data.run_started())
}

// Ignore repeated identical admission facts, including requeues. Do not drop
// changes within a lineage (for example, additional answers admitted at a fork).
fn admissions_differ<'a, T: Copy + PartialEq + 'a>(
    reference: &'a [RunEvent],
    candidate: &'a [RunEvent],
    field: impl Fn(&'a RunIdentityEventData) -> Option<T>,
) -> bool {
    let history = |events: &'a [RunEvent]| {
        let mut previous = None;
        admissions(events)
            .filter_map(&field)
            .filter(move |value| previous.replace(*value).as_ref() != Some(value))
    };
    history(reference).ne(history(candidate))
}

type ResourcePin<'a> = (&'a str, &'a str, &'a str, &'a str, bool);

fn resource_pins(events: &[RunEvent]) -> BTreeSet<ResourcePin<'_>> {
    // Queued identity can precede resolution. Pins in starts and standalone
    // resource events describe the same snapshots, regardless of cache hits.
    admissions(events)
        .flat_map(|data| &data.resource_hashes)
        .chain(events.iter().filter_map(|event| match &event.data {
            RunEventData::Resource(data) => Some(data),
            _ => None,
        }))
        .map(|data| {
            (
                data.name.as_str(),
                data.sha256.as_str(),
                data.resource_type.as_str(),
                data.trust.as_str(),
                data.llm_visible,
            )
        })
        .collect()
}

fn recorded_responses<'a>(
    events: &'a [RunEvent],
    kind: &str,
    id: &str,
    value: &str,
) -> BTreeMap<&'a str, Vec<&'a Value>> {
    // Order distinct prompts independently, preserving the history of each ID.
    let mut responses = BTreeMap::<_, Vec<_>>::new();
    for event in events.iter().filter(|event| event.kind == kind) {
        if let RunEventData::Unknown(data) = &event.data
            && let Some(id) = data[id].as_str()
        {
            responses.entry(id).or_default().push(&data[value]);
        }
    }
    responses
}

fn comparison_reasons(
    reference: &[RunEvent],
    candidate: &[RunEvent],
    allow_variant: bool,
) -> (Vec<&'static str>, Vec<&'static str>) {
    let Some((a, b)) = admissions(reference)
        .next()
        .zip(admissions(candidate).next())
    else {
        return (vec!["Run identity is missing."], Vec::new());
    };
    let mut reasons = Vec::new();
    let mut variant_reasons = Vec::new();
    let identity_reasons = if allow_variant {
        &mut variant_reasons
    } else {
        &mut reasons
    };
    if admissions_differ(reference, candidate, |data| Some(&data.generator)) {
        identity_reasons.push("Generator identities differ.");
    }
    if admissions_differ(reference, candidate, |data| Some(&data.contract_sha256)) {
        identity_reasons.push("Contract identities differ.");
    }
    let is_sha256 = |sha: &str| sha.len() == 64 && sha.bytes().all(|b| b.is_ascii_hexdigit());
    match (a.package_sha256.as_deref(), b.package_sha256.as_deref()) {
        (None, _) | (_, None) => reasons.push("Package identity is unknown (missing SHA-256)."),
        (Some(a), Some(b)) if !is_sha256(a) || !is_sha256(b) => {
            reasons.push("Package identity is invalid (expected a SHA-256).");
        }
        (Some(a), Some(b)) if a != b => {
            identity_reasons.push("Package identities differ.");
        }
        _ => {}
    }
    if admissions_differ(reference, candidate, |data| Some(&data.inputs)) {
        reasons.push("Recorded inputs differ.");
    }
    if resource_pins(reference) != resource_pins(candidate) {
        reasons.push("Recorded resource pins differ.");
    }
    if a.answers != b.answers
        || admissions_differ(reference, candidate, |data| {
            (!data.answers.is_empty()).then_some(&data.answers)
        })
    {
        reasons.push("Initial answers differ.");
    }
    if a.confirmations != b.confirmations
        || admissions_differ(reference, candidate, |data| {
            (!data.confirmations.is_empty()).then_some(&data.confirmations)
        })
    {
        reasons.push("Initial confirmations differ.");
    }
    if recorded_responses(reference, "user_answered", "question_id", "values")
        != recorded_responses(candidate, "user_answered", "question_id", "values")
    {
        reasons.push("Recorded user answers differ.");
    }
    if recorded_responses(reference, "user_confirmed", "confirmation_id", "approved")
        != recorded_responses(candidate, "user_confirmed", "confirmation_id", "approved")
    {
        reasons.push("Recorded user confirmations differ.");
    }
    let events = || reference.iter().chain(candidate);
    if events().any(|event| {
        event.kind == "user_answered"
            && matches!(&event.data,
        RunEventData::Unknown(data) if data.get("private_mcp_answer_commitment").is_some())
    }) {
        reasons.push("Private user answers cannot be compared.");
    }
    if events().any(|event| event.kind == "state_patched") {
        reasons.push("Patched task state cannot be compared.");
    }
    (reasons, variant_reasons)
}

type NodeObservations<'a> = BTreeMap<NodePath, Vec<(u64, Observation<'a>)>>;

#[derive(PartialEq)]
struct Observation<'a> {
    metadata: ObservationMetadata<'a>,
    // A fingerprint of a low-entropy payload can reveal its value.
    payload_fingerprint: Option<[u8; 32]>,
}

#[derive(Clone, Default, PartialEq, Serialize)]
struct ObservationMetadata<'a> {
    kind: &'a str,
    #[serde(skip_serializing_if = "Value::is_null")]
    status: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<&'a str>,
}

fn failure_payload(reason: &model::FailureDetail) -> Value {
    // Do not hash dynamic budget accounting (elapsed time, cost, usage).
    json!({"code": reason.code, "message": reason.message, "dependencies": reason.dependencies})
}

fn retry_payload(decisions: &[model::RetryDecision]) -> Vec<Value> {
    decisions
        .iter()
        .map(|decision| {
            json!({
                "kind": decision.kind, "attempt": decision.attempt, "action": decision.action,
            })
        })
        .collect()
}

fn node_observation(event: &RunEvent) -> Result<Option<Observation<'_>>> {
    use RunEventData::*;
    let mut metadata = ObservationMetadata {
        kind: &event.kind,
        ..ObservationMetadata::default()
    };
    // Only selected behavioral fields enter the digest. No envelopes, metrics,
    // free-standing audit evidence, generated call IDs or continuation records.
    let mut payload = match &event.data {
        StepStarted(data) => {
            metadata.attempt = Some(data.attempt as usize);
            json!({"step_type": data.step_type, "parallel": data.parallel})
        }
        StepFinished(data) => {
            metadata.status = json!(data.status);
            json!({"output": data.output, "output_name": data.output_name, "failed_output": data.failed_output,
                "files": data.files, "failed_files": data.failed_files, "to": data.to,
                "findings": data.findings, "reason": data.reason.as_ref().map(failure_payload), "answer": data.answer,
                "question": data.question, "parallel": data.parallel})
        }
        StepSkipped(data) => failure_payload(&data.reason),
        StepReplayed(data) => {
            metadata.status = json!(data.status);
            Value::Null
        }
        StepRetry(data) => {
            metadata.attempt = Some(data.attempt as usize);
            json!({"error": data.error, "max_attempts": data.max_attempts})
        }
        ForeachIteration(_) => Value::Null, // Index is part of the projected path.
        ForeachBudgetExhausted(data) => json!(data),
        RepairAttemptStarted(data) => {
            metadata.attempt = Some(data.attempt as usize);
            json!({"repair": data.repair, "recheck": data.recheck, "max_attempts": data.max_attempts})
        }
        RegenerateAttemptStarted(data) => {
            metadata.attempt = Some(data.attempt as usize);
            json!(data.max_attempts)
        }
        RepairAttemptFinished(data) | RegenerateAttemptFinished(data) => {
            metadata.status = json!(data.status);
            metadata.attempt = Some(data.attempt as usize);
            json!({"reason": data.reason.as_ref().map(failure_payload), "findings": data.findings,
                "question": data.question, "confirm": data.confirm})
        }
        LlmCall(data) => {
            metadata.provider = Some(&data.provider);
            metadata.model = Some(&data.model);
            metadata.attempt = Some(data.attempt);
            json!({"stop_reason": data.stop_reason, "retries": retry_payload(&data.retry_decisions)})
        }
        LlmRouteFailed(data) => {
            metadata.provider = Some(&data.provider);
            metadata.model = Some(&data.model);
            metadata.attempt = Some(data.attempt);
            json!({"kind": data.kind, "fallback_taken": data.fallback_taken, "retries": retry_payload(&data.retry_decisions)})
        }
        LlmValidationFailed(data) => {
            metadata.attempt = Some(data.attempt);
            json!(data.message)
        }
        ToolCall(data) | McpCleanupSettled(data) => {
            metadata.status = json!(data.status);
            json!({"server": data.server, "tool": data.tool, "phase": data.phase,
                "error": data.error, "cleanup_error": data.cleanup_error, "cleanup_settlement": data.cleanup_settlement,
                "arguments": data.arguments, "result": data.result, "sources": data.sources, "truncated": data.truncated})
        }
        Unknown(data) if event.kind == "step_interrupted" => json!(data.get("reason")),
        Unknown(data) if event.kind == "step_timeout" => json!(data.get("during")),
        _ => return Ok(None),
    };
    let payload_fingerprint = if payload.is_null() {
        None
    } else {
        payload.sort_all_objects();
        Some(Sha256::digest(serde_json::to_vec(&payload)?).into())
    };
    Ok(Some(Observation {
        metadata,
        payload_fingerprint,
    }))
}

fn node_observations(events: &[RunEvent]) -> Result<NodeObservations<'_>> {
    let mut nodes = NodeObservations::new();
    for event in events {
        if let Some(path) = &event.path
            && let Some(observation) = node_observation(event)?
        {
            let path = match &event.data {
                // The start marker names the parent, even when iterations run in parallel.
                RunEventData::ForeachIteration(data) => {
                    NodePath::root(format!("{path}[{}]", data.index))
                }
                _ => path.clone(),
            };
            nodes
                .entry(path)
                .or_default()
                .push((event.seq, observation));
        }
    }
    Ok(nodes)
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Divergence<'a> {
    NodeObservation {
        node: NodePath,
        observation: usize,
        payload_changed: bool,
        reference: Option<ObservationMetadata<'a>>,
        candidate: Option<ObservationMetadata<'a>>,
    },
    RunStatus {
        reference: &'a str,
        candidate: &'a str,
    },
}

// Only kinds and statuses participate in grouping. An ordinal or payload
// difference can identify a candidate's first divergence, but not split a group.
#[derive(PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Pattern {
    NodeObservation {
        node: NodePath,
        reference: Option<ObservationKind>,
        candidate: Option<ObservationKind>,
    },
    RunStatus {
        reference: String,
        candidate: String,
    },
}

#[derive(PartialEq, Eq, PartialOrd, Ord, Serialize)]
struct ObservationKind {
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<String>,
}

impl From<&ObservationMetadata<'_>> for ObservationKind {
    fn from(observation: &ObservationMetadata<'_>) -> Self {
        Self {
            kind: observation.kind.to_owned(),
            status: observation.status.as_str().map(str::to_owned),
        }
    }
}

impl From<&Divergence<'_>> for Pattern {
    fn from(divergence: &Divergence<'_>) -> Self {
        match divergence {
            Divergence::NodeObservation {
                node,
                reference,
                candidate,
                ..
            } => Self::NodeObservation {
                node: node.clone(),
                reference: reference.as_ref().map(ObservationKind::from),
                candidate: candidate.as_ref().map(ObservationKind::from),
            },
            Divergence::RunStatus {
                reference,
                candidate,
            } => Self::RunStatus {
                reference: (*reference).to_owned(),
                candidate: (*candidate).to_owned(),
            },
        }
    }
}

#[derive(Serialize)]
struct PatternCount {
    #[serde(flatten)]
    pattern: Pattern,
    count: usize,
}

fn first_node_divergence<'a>(
    reference: &NodeObservations<'a>,
    candidate: &NodeObservations<'a>,
) -> (Option<Divergence<'a>>, usize) {
    let mut first = None;
    let mut count: usize = 0;
    for node in reference.keys().chain(
        candidate
            .keys()
            .filter(|node| !reference.contains_key(*node)),
    ) {
        let a = reference.get(node).map(Vec::as_slice).unwrap_or_default();
        let b = candidate.get(node).map(Vec::as_slice).unwrap_or_default();
        for index in 0..a.len().max(b.len()) {
            let a = a.get(index);
            let b = b.get(index);
            let before = a.map(|(_, value)| value);
            let after = b.map(|(_, value)| value);
            if before == after {
                continue;
            }
            count += 1;
            // Compare ordinal positions within each node, then choose the
            // earliest journal occurrence of any differing pair or missing side.
            let seq = a
                .into_iter()
                .chain(b)
                .map(|(seq, _)| *seq)
                .min()
                .unwrap_or(u64::MAX);
            let key = (seq, node, index);
            if first.as_ref().is_none_or(|(earliest, _)| key < *earliest) {
                let payload_changed = match (before, after) {
                    (Some(before), Some(after)) if before.metadata.kind == after.metadata.kind => {
                        matches!(
                            (
                                before.payload_fingerprint.as_ref(),
                                after.payload_fingerprint.as_ref(),
                            ),
                            (Some(a), Some(b)) if a != b
                        )
                    }
                    _ => false,
                };
                first = Some((
                    key,
                    Divergence::NodeObservation {
                        node: node.clone(),
                        observation: index + 1,
                        payload_changed,
                        reference: before.map(|o| o.metadata.clone()),
                        candidate: after.map(|o| o.metadata.clone()),
                    },
                ));
            }
        }
    }
    (
        first.map(|(_, divergence)| divergence),
        count.saturating_sub(1),
    )
}

/// Bundle journal failure signals into one ordered diagnosis object,
/// plus read-only per-node LLM cost facts folded from `llm_call` events.
/// No threshold or judgement lives here; policy stays outside.
fn diagnose_run(run_dir: &Utf8Path) -> Result<Value> {
    use service::read_run_events;
    use std::collections::BTreeMap;
    let events = read_run_events(run_dir)?;
    let mut causes: Vec<Value> = Vec::new();
    #[derive(Default)]
    struct NodeCost {
        calls: u64,
        tokens_input: u64,
        tokens_output: u64,
        tokens_cached_input: u64,
        tokens_cache_creation_input: u64,
        cost_microusd: u64,
    }
    let mut node_costs: BTreeMap<String, NodeCost> = BTreeMap::new();
    for event in &events {
        let node = event
            .path
            .as_ref()
            .map(|path| path.as_str().to_string())
            .unwrap_or_default();
        let data = serde_json::to_value(&event.data).unwrap_or(Value::Null);
        let cause = match event.kind.as_str() {
            "step_finished" => {
                let status = data.get("status").and_then(Value::as_str).unwrap_or("");
                if status == "failed" {
                    Some(json!({
                        "seq": event.seq,
                        "kind": "step_failed",
                        "node": node,
                        "code": data.get("reason").and_then(|reason| reason.get("code")).cloned().unwrap_or(Value::Null),
                        "message": data.get("reason").and_then(|reason| reason.get("message")).and_then(Value::as_str).unwrap_or(""),
                    }))
                } else {
                    None
                }
            }
            "step_skipped" => Some(json!({
                "seq": event.seq,
                "kind": "step_skipped",
                "node": node,
                "code": data.get("reason").and_then(|reason| reason.get("code")).cloned().unwrap_or(Value::Null),
                "message": data.get("reason").and_then(|reason| reason.get("message")).and_then(Value::as_str).unwrap_or(""),
            })),
            "tool_call" => {
                let status = data.get("status").and_then(Value::as_str).unwrap_or("");
                if status == "failed" {
                    Some(json!({
                        "seq": event.seq,
                        "kind": "tool_failed",
                        "node": node,
                        "tool": data.get("tool").cloned().unwrap_or(Value::Null),
                        "phase": data.get("phase").cloned().unwrap_or(Value::Null),
                        "code": data.get("error").and_then(|error| error.get("code")).cloned().unwrap_or(Value::Null),
                        "message": data.get("error").and_then(|error| error.get("message")).and_then(Value::as_str).unwrap_or(""),
                    }))
                } else {
                    None
                }
            }
            "effect_unresolved" => Some(json!({
                "seq": event.seq,
                "kind": "effect_unresolved",
                "node": node,
                "message": data.get("detail").and_then(Value::as_str).unwrap_or(""),
            })),
            "llm_route_failed"
            | "llm_validation_failed"
            | "step_retry"
            | "context_compacted"
            | "guardrail_tripwire"
            | "guardrail_error"
            | "run_error"
            | "run_canceled"
            | "run_interrupted" => Some(json!({
                "seq": event.seq,
                "kind": event.kind,
                "node": node,
                "data": data,
            })),
            _ => None,
        };
        if let Some(cause) = cause {
            causes.push(cause);
        }
        if event.kind.as_str() == "llm_call" {
            let entry = node_costs.entry(node.clone()).or_default();
            entry.calls = entry.calls.saturating_add(1);
            entry.tokens_input = entry.tokens_input.saturating_add(
                data.get("tokens")
                    .and_then(|tokens| tokens.get("input"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
            );
            entry.tokens_output = entry.tokens_output.saturating_add(
                data.get("tokens")
                    .and_then(|tokens| tokens.get("output"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
            );
            entry.tokens_cached_input = entry.tokens_cached_input.saturating_add(
                data.get("tokens")
                    .and_then(|tokens| tokens.get("cached_input"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
            );
            entry.tokens_cache_creation_input = entry.tokens_cache_creation_input.saturating_add(
                data.get("tokens")
                    .and_then(|tokens| tokens.get("cache_creation_input"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
            );
            entry.cost_microusd = entry.cost_microusd.saturating_add(
                data.get("cost_microusd")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
            );
        }
    }
    let node_costs = node_costs
        .into_iter()
        .map(|(node, cost)| {
            json!({
                "node": node,
                "llm_calls": cost.calls,
                "tokens_input": cost.tokens_input,
                "tokens_output": cost.tokens_output,
                "tokens_cached_input": cost.tokens_cached_input,
                "tokens_cache_creation_input": cost.tokens_cache_creation_input,
                "cost_microusd": cost.cost_microusd,
            })
        })
        .collect::<Vec<_>>();
    Ok(json!({
        "causes": causes,
        "cause_count": causes.len(),
        "node_costs": node_costs,
    }))
}

fn print_diagnosis(diagnosis: &Value) {
    let causes = diagnosis
        .get("causes")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if causes.is_empty() {
        println!("diagnosis: no failure signals in journal");
    } else {
        println!("diagnosis ({} signals):", causes.len());
        for cause in causes {
            println!(
                "  #{} {} node={} {}",
                cause.get("seq").and_then(Value::as_u64).unwrap_or(0),
                cause
                    .get("kind")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown"),
                cause.get("node").and_then(Value::as_str).unwrap_or("-"),
                cause
                    .get("message")
                    .and_then(Value::as_str)
                    .map_or_else(String::new, |message| message.chars().take(160).collect()),
            );
        }
    }
    // Node costs are journal facts, not failure signals: they print even
    // when no failure fired, matching the `--json` output which always
    // carries `node_costs`.
    let node_costs = diagnosis
        .get("node_costs")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if !node_costs.is_empty() {
        println!("node costs:");
        for entry in node_costs {
            println!(
                "  {} calls={} in={} out={} cached={} creation={} cost={}",
                entry.get("node").and_then(Value::as_str).unwrap_or("-"),
                entry.get("llm_calls").and_then(Value::as_u64).unwrap_or(0),
                entry
                    .get("tokens_input")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                entry
                    .get("tokens_output")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                entry
                    .get("tokens_cached_input")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                entry
                    .get("tokens_cache_creation_input")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                format_usd(
                    entry
                        .get("cost_microusd")
                        .and_then(Value::as_u64)
                        .unwrap_or(0)
                ),
            );
        }
    }
}

/// Human-readable USD estimate for display; the stored unit stays microUSD.
pub(crate) fn format_usd(cost_microusd: u64) -> String {
    format!("${:.6}", cost_microusd as f64 / 1_000_000.0)
}

/// Failure-inclusive total plus quality-adjusted per-success figure.
/// Input is `(is_succeeded, cost_microusd)` per in-scope run; the total keeps
/// every run while the per-success figure divides that total by the succeeded
/// count only.
/// Half-up rounded microUSD per succeeded run, computed in integers:
/// converting the f64 USD figure back would lose exact-half cases
/// (249 microUSD over 2 runs is 124.49999... in binary floating point).
fn per_succeeded_microusd(total_microusd: u64, succeeded_runs: u64) -> Option<u64> {
    if succeeded_runs == 0 {
        return None;
    }
    Some(
        total_microusd
            .saturating_add(succeeded_runs / 2)
            .checked_div(succeeded_runs)
            .unwrap_or(u64::MAX),
    )
}

struct CostTotals {
    total_microusd: u64,
    succeeded_runs: u64,
    cost_per_succeeded_run_usd: Option<f64>,
    unpriced_runs: u64,
}

/// Sum only recorded charges and carry whether any run may have additional
/// unknown charges. The numeric total and per-success figure remain known
/// subtotals when `unpriced_runs` is nonzero.
fn cost_totals(costs: &[(bool, u64, bool)]) -> CostTotals {
    let total_microusd = costs
        .iter()
        .map(|(_, cost, _)| *cost)
        .fold(0_u64, u64::saturating_add);
    let succeeded_runs = costs.iter().filter(|(succeeded, _, _)| *succeeded).count() as u64;
    let cost_per_succeeded_run_usd = if succeeded_runs > 0 {
        Some((total_microusd as f64 / 1_000_000.0) / (succeeded_runs as f64))
    } else {
        None
    };
    let unpriced_runs = costs.iter().filter(|(_, _, unpriced)| *unpriced).count() as u64;
    CostTotals {
        total_microusd,
        succeeded_runs,
        cost_per_succeeded_run_usd,
        unpriced_runs,
    }
}

fn print_run_metrics(metrics: &model::RunMetrics) {
    println!(
        "tokens: in={} out={} cached={} creation={} total={} ({} calls)",
        metrics.tokens_input,
        metrics.tokens_output,
        metrics.tokens_cached_input,
        metrics.tokens_cache_creation_input,
        metrics.tokens_input.saturating_add(metrics.tokens_output),
        metrics.llm_calls
    );
    println!(
        "cost: {} microUSD ({})",
        metrics.cost_microusd,
        format_usd(metrics.cost_microusd)
    );
    println!("duration_ms: {}", metrics.duration_ms);
}

pub(crate) fn show_costs(
    runs_dir: &Utf8Path,
    state_filter: &Option<String>,
    generator_filter: &Option<String>,
    by_model: bool,
    operational_limits: &policy::OperationalLimits,
    json_output: bool,
) -> Result<()> {
    #[derive(Debug, Default)]
    struct ModelAggregate {
        provider: String,
        model: String,
        calls: u64,
        tokens_input: u64,
        tokens_output: u64,
        tokens_cached_input: u64,
        tokens_cache_creation_input: u64,
        cost_microusd: u64,
        base_rates: Option<Option<(f64, f64, f64, f64)>>,
        unpriced_calls: u64,
    }

    struct RunCost {
        run_id: String,
        state: String,
        generator: String,
        metrics: Option<model::RunMetrics>,
        cost_microusd: u64,
        unpriced: bool,
    }

    /// One shared per-model aggregation for every priced-or-liability LLM
    /// row: model lookup, call/token counters, settled-charge merge, and
    /// the base-rate merge from the run contract. Callers keep their own
    /// run-level `unpriced` accounting and their own audit-only skips;
    /// token-less failed routes reach this operation only when their unknown
    /// usage/charge makes the run inexact. `charge_microusd: None` settles
    /// zero known cost, never a fabricated charge.
    fn record_model_call(
        models: &mut BTreeMap<(String, String), ModelAggregate>,
        contract: Option<&Contract>,
        provider: &str,
        model: &str,
        tokens: &api::TokenUsageEventData,
        charge_microusd: Option<u64>,
        unpriced_call: bool,
    ) {
        let billed = tokens.input.saturating_add(tokens.output) > 0;
        let pricing = contract.and_then(|contract| find_pricing(contract, provider, model));
        let entry = models
            .entry((provider.to_owned(), model.to_owned()))
            .or_insert_with(|| ModelAggregate {
                provider: provider.to_owned(),
                model: model.to_owned(),
                ..Default::default()
            });
        entry.calls = entry.calls.saturating_add(1);
        entry.tokens_input = entry.tokens_input.saturating_add(tokens.input);
        entry.tokens_output = entry.tokens_output.saturating_add(tokens.output);
        entry.tokens_cached_input = entry
            .tokens_cached_input
            .saturating_add(tokens.cached_input);
        entry.tokens_cache_creation_input = entry
            .tokens_cache_creation_input
            .saturating_add(tokens.cache_creation_input);
        entry.cost_microusd = entry
            .cost_microusd
            .saturating_add(charge_microusd.unwrap_or(0));
        entry.unpriced_calls = entry
            .unpriced_calls
            .saturating_add(u64::from(unpriced_call));
        match pricing {
            Some(rates) => {
                entry.base_rates = match entry.base_rates {
                    None => Some(Some(rates)),
                    Some(Some(previous)) if previous == rates => Some(Some(rates)),
                    _ => Some(None),
                };
            }
            None if billed => entry.base_rates = Some(None),
            None => {}
        }
    }

    let mut runs: Vec<RunCost> = Vec::new();
    let mut models: BTreeMap<(String, String), ModelAggregate> = BTreeMap::new();
    let max_scan_entries = directory_scan_limit()?;
    let mut scanned = 0_usize;
    let entries = std::fs::read_dir(runs_dir)
        .with_context(|| format!("failed to list runs under `{runs_dir}`"))?;
    for entry in entries {
        scanned = scanned.saturating_add(1);
        if scanned > max_scan_entries {
            anyhow::bail!("runs directory contains more than {max_scan_entries} entries");
        }
        let entry = entry?;
        let run_dir = Utf8PathBuf::from_path_buf(entry.path())
            .map_err(|path| anyhow::anyhow!("run path is not UTF-8: {}", path.display()))?;
        if !run_dir.is_dir() {
            continue;
        }
        let Some(run_id) = run_dir.file_name() else {
            continue;
        };
        let run_dir = match resolve_run_dir(runs_dir, run_id) {
            Ok(run_dir) => run_dir,
            Err(service::ServiceError::Invalid(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        let summary = run_summary(&run_dir)?;
        if let Some(want) = state_filter
            && summary.status != *want
        {
            continue;
        }
        if let Some(want) = generator_filter
            && summary.generator != *want
        {
            continue;
        }
        let events = read_run_events(&run_dir)?;
        // The event read is already needed for charges; reuse its terminal
        // totals instead of scanning the terminal journal a second time. A
        // resumed run can retain an old finished_at, so use current status.
        let metrics = if matches!(
            summary.status.as_str(),
            service::SUCCEEDED_STATUS_NAME | "failed" | "canceled" | "interrupted"
        ) {
            service::terminal_metrics(&events)
        } else {
            service::read_run_metrics(&run_dir)?
        };
        let contract = load_run_contract_with_operational_limits(&run_dir, operational_limits).ok();
        // A terminal record can intentionally omit aggregate metrics, notably
        // cancellation and shutdown. Keep journaled charges in the report,
        // while marking coverage unknown rather than presenting an exact total.
        let mut unpriced = metrics.is_none();
        let mut journaled_cost_microusd = 0_u64;
        for event in events {
            // An unrepresentable failed charge journals its liability FIRST
            // (`llm_cost_unresolved`, durable) and then its token-less
            // `llm_route_failed` audit record. The folded
            // `budget.unresolved_llm_cost` flag is set exactly by that
            // liability and never cleared, so liability presence here is the
            // folded-state signal: known tokens with unknown dollars keep
            // the report from reading as fully priced. Tokens join the
            // provider/model aggregates; an unknown charge never invents a
            // value or changes cost totals. The token-less audit row stays
            // audit-only below and settles nothing twice.
            if let api::RunEventData::LlmCostUnresolved(data) = &event.data {
                unpriced = true;
                if !by_model {
                    continue;
                }
                record_model_call(
                    &mut models,
                    contract.as_ref(),
                    &data.provider,
                    &data.model,
                    &data.tokens,
                    None,
                    true,
                );
                continue;
            }
            // Failed attempts settle exactly once via their journaled charge:
            // usage-bearing `llm_route_failed` rows join the same
            // provider/model aggregates as settled calls. Successful calls
            // aggregate their separate retry usage and charge below.
            if let api::RunEventData::LlmRouteFailed(data) = &event.data {
                journaled_cost_microusd =
                    journaled_cost_microusd.saturating_add(data.cost_microusd.unwrap_or(0));
                let Some(tokens) = data.tokens.as_ref() else {
                    let unpriced_call = data.web_search.is_some()
                        || data.inference.is_some()
                        || data.cost_estimated;
                    unpriced |= unpriced_call;
                    if by_model && unpriced_call {
                        record_model_call(
                            &mut models,
                            contract.as_ref(),
                            &data.provider,
                            &data.model,
                            &api::TokenUsageEventData {
                                input: 0,
                                output: 0,
                                reasoning: 0,
                                cached_input: 0,
                                cache_creation_input: 0,
                                cached_input_omitted: false,
                                cache_creation_input_omitted: false,
                            },
                            data.cost_microusd,
                            true,
                        );
                    }
                    continue;
                };
                unpriced |= data.web_search.is_some();
                let cost = data.cost_microusd.unwrap_or(0);
                let billed = tokens.input.saturating_add(tokens.output) > 0;
                let pricing = contract
                    .as_ref()
                    .and_then(|contract| find_pricing(contract, &data.provider, &data.model));
                // A missing journaled charge for known usage is unpriced
                // (unknown, never free), not silently dropped. A
                // conservatively settled cache split is exact-or-higher, so
                // it joins the same not-exact signal via the existing flag.
                let unpriced_call = (billed && data.cost_microusd.is_none())
                    || (billed && cost == 0 && pricing.is_none());
                let unpriced_call = unpriced_call || data.cost_estimated;
                unpriced |= unpriced_call;
                if !by_model {
                    continue;
                }
                record_model_call(
                    &mut models,
                    contract.as_ref(),
                    &data.provider,
                    &data.model,
                    tokens,
                    data.cost_microusd,
                    unpriced_call,
                );
                continue;
            }
            let api::RunEventData::LlmCall(data) = &event.data else {
                continue;
            };
            journaled_cost_microusd = journaled_cost_microusd
                .saturating_add(data.cost_microusd)
                .saturating_add(data.failed_retry_cost_microusd.unwrap_or(0));
            let mut tokens = data.tokens.clone();
            if let Some(retry) = &data.failed_retry_tokens {
                tokens.input = tokens.input.saturating_add(retry.input);
                tokens.output = tokens.output.saturating_add(retry.output);
                tokens.reasoning = tokens.reasoning.saturating_add(retry.reasoning);
                tokens.cached_input = tokens.cached_input.saturating_add(retry.cached_input);
                tokens.cache_creation_input = tokens
                    .cache_creation_input
                    .saturating_add(retry.cache_creation_input);
                tokens.cached_input_omitted |= retry.cached_input_omitted;
                tokens.cache_creation_input_omitted |= retry.cache_creation_input_omitted;
            }
            let billed = tokens.input.saturating_add(tokens.output) > 0;
            let retry_billed = data
                .failed_retry_tokens
                .as_ref()
                .is_some_and(|retry| retry.input.saturating_add(retry.output) > 0);
            let cost = data
                .cost_microusd
                .saturating_add(data.failed_retry_cost_microusd.unwrap_or(0));
            let pricing = contract
                .as_ref()
                .and_then(|contract| find_pricing(contract, &data.provider, &data.model));
            let search = data.web_search.as_ref();
            let unpriced_call = search.is_some_and(|usage| usage.cost_microusd.is_none())
                || (retry_billed && data.failed_retry_cost_microusd.is_none())
                || (billed && cost == 0 && pricing.is_none())
                || data.cost_estimated;
            unpriced |= unpriced_call;
            if !by_model {
                continue;
            }
            record_model_call(
                &mut models,
                contract.as_ref(),
                &data.provider,
                &data.model,
                &tokens,
                Some(cost),
                unpriced_call,
            );
        }
        let cost_microusd = metrics
            .as_ref()
            .map_or(journaled_cost_microusd, |metrics| metrics.cost_microusd);
        runs.push(RunCost {
            run_id: summary.run_id,
            state: summary.status,
            generator: summary.generator,
            metrics,
            cost_microusd,
            unpriced,
        });
    }
    runs.sort_by(|left, right| left.run_id.cmp(&right.run_id));
    if json_output {
        let items = runs
            .iter()
            .map(|run| {
                let metrics = run.metrics.as_ref();
                json!({
                    "run_id": run.run_id,
                    "state": run.state,
                    "generator": run.generator,
                    "tokens_input": metrics.map(|metrics| metrics.tokens_input),
                    "tokens_output": metrics.map(|metrics| metrics.tokens_output),
                    "tokens_cached_input": metrics.map(|metrics| metrics.tokens_cached_input),
                    "tokens_cache_creation_input": metrics.map(|metrics| metrics.tokens_cache_creation_input),
                    "llm_calls": metrics.map(|metrics| metrics.llm_calls),
                    "cost_microusd": run.cost_microusd,
                    "cost_usd": run.cost_microusd as f64 / 1_000_000.0,
                    "duration_ms": metrics.map(|metrics| metrics.duration_ms),
                    "unpriced": run.unpriced,
                })
            })
            .collect::<Vec<_>>();
        let flagged: Vec<(bool, u64, bool)> = runs
            .iter()
            .map(|run| {
                (
                    run.state == service::SUCCEEDED_STATUS_NAME,
                    run.cost_microusd,
                    run.unpriced,
                )
            })
            .collect();
        let totals = cost_totals(&flagged);
        let mut payload = json!({
            "runs": items,
            "total_cost_microusd": totals.total_microusd,
            "total_cost_usd": totals.total_microusd as f64 / 1_000_000.0,
            "succeeded_runs": totals.succeeded_runs,
            "cost_per_succeeded_run_usd": totals.cost_per_succeeded_run_usd,
            "unpriced_runs": totals.unpriced_runs,
        });
        if by_model {
            payload["models"] = json!(
                models
                    .values()
                    .map(|entry| {
                        let (input, read, creation, output) = match entry.base_rates {
                            Some(Some((input, read, creation, output))) => {
                                (Some(input), Some(read), Some(creation), Some(output))
                            }
                            _ => (None, None, None, None),
                        };
                        json!({
                            "provider": entry.provider,
                            "model": entry.model,
                            "llm_calls": entry.calls,
                            "tokens_input": entry.tokens_input,
                            "tokens_output": entry.tokens_output,
                            "tokens_cached_input": entry.tokens_cached_input,
                            "tokens_cache_creation_input": entry.tokens_cache_creation_input,
                            "base_input_rate": input,
                            "base_cache_read_rate": read,
                            "base_cache_creation_rate": creation,
                            "base_output_rate": output,
                            "cost_microusd": entry.cost_microusd,
                            "unpriced_calls": entry.unpriced_calls,
                        })
                    })
                    .collect::<Vec<_>>()
            );
        }
        println!("{}", serde_json::to_string_pretty(&payload)?);
        return Ok(());
    }
    println!("run\tstate\tgenerator\ttokens(in/out/cached/creation)\tcalls\tcost\tunpriced");
    for run in &runs {
        let (tokens, calls) = run.metrics.as_ref().map_or_else(
            || ("n/a/n/a/n/a/n/a".to_owned(), "n/a".to_owned()),
            |metrics| {
                (
                    format!(
                        "{}/{}/{}/{}",
                        metrics.tokens_input,
                        metrics.tokens_output,
                        metrics.tokens_cached_input,
                        metrics.tokens_cache_creation_input,
                    ),
                    metrics.llm_calls.to_string(),
                )
            },
        );
        println!(
            "{}\t{}\t{}\t{}\t{}\t{}\t{}",
            run.run_id,
            run.state,
            run.generator,
            tokens,
            calls,
            format_usd(run.cost_microusd),
            if run.unpriced { "yes" } else { "no" },
        );
    }
    let flagged: Vec<(bool, u64, bool)> = runs
        .iter()
        .map(|run| {
            (
                run.state == service::SUCCEEDED_STATUS_NAME,
                run.cost_microusd,
                run.unpriced,
            )
        })
        .collect();
    let totals = cost_totals(&flagged);
    let total_label = if totals.unpriced_runs == 0 {
        "total".to_owned()
    } else {
        format!(
            "known subtotal (unpriced run count: {})",
            totals.unpriced_runs
        )
    };
    println!(
        "{total_label}\t\t\t\t\t\t{}\t{} microUSD",
        format_usd(totals.total_microusd),
        totals.total_microusd,
    );
    let per_success_label = if totals.unpriced_runs == 0 {
        "per succeeded run"
    } else {
        "per succeeded run (based on known subtotal)"
    };
    match per_succeeded_microusd(totals.total_microusd, totals.succeeded_runs) {
        Some(per_run) => println!(
            "{per_success_label}\t{}\t{}",
            totals.succeeded_runs,
            format_usd(per_run),
        ),
        None => {
            println!(
                "per succeeded run\t{}\tn/a (no succeeded runs in scope)",
                totals.succeeded_runs
            );
        }
    }
    if by_model && !models.is_empty() {
        println!(
            "model\tprovider\ttokens(in/out/cached/creation)\tcalls\tbase(contract input/read/write/output USD per 1M)\tcost\tunpriced_calls"
        );
        let mut models: Vec<&ModelAggregate> = models.values().collect();
        models.sort_by(|left, right| {
            (left.provider.clone(), left.model.clone())
                .cmp(&(right.provider.clone(), right.model.clone()))
        });
        for entry in models {
            let rates = match entry.base_rates {
                Some(Some((input, read, creation, output))) => {
                    format!("{input}/{read}/{creation}/{output}")
                }
                _ => "n/a".into(),
            };
            println!(
                "{}\t{}\t{}/{}/{}/{}\t{}\t{}\t{}\t{}",
                entry.model,
                entry.provider,
                entry.tokens_input,
                entry.tokens_output,
                entry.tokens_cached_input,
                entry.tokens_cache_creation_input,
                entry.calls,
                rates,
                format_usd(entry.cost_microusd),
                entry.unpriced_calls,
            );
        }
    }
    Ok(())
}

pub(crate) fn find_pricing(
    contract: &Contract,
    provider: &str,
    model: &str,
) -> Option<(f64, f64, f64, f64)> {
    let candidates = contract
        .manifest
        .llm
        .as_ref()
        .map(|llm| {
            llm.model
                .iter()
                .chain(&llm.models)
                .filter(|entry| entry.provider == provider && entry.model == model)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    candidates.iter().find_map(|entry| {
        match (
            entry.input_cost_per_million_usd,
            entry.output_cost_per_million_usd,
        ) {
            (Some(input), Some(output)) => Some((
                input,
                entry.cache_read_rate().unwrap_or(input),
                entry.cache_creation_rate().unwrap_or(input),
                output,
            )),
            _ => None,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn total_keeps_failed_cost_but_divides_by_succeeded_only() {
        let totals = cost_totals(&[
            (true, 1_000_000, false),
            (false, 3_000_000, true),
            (true, 2_000_000, false),
        ]);
        assert_eq!(totals.total_microusd, 6_000_000);
        assert_eq!(totals.succeeded_runs, 2);
        assert_eq!(totals.cost_per_succeeded_run_usd, Some(3.0));
        assert_eq!(totals.unpriced_runs, 1);
        assert_eq!(
            format_usd(
                per_succeeded_microusd(totals.total_microusd, totals.succeeded_runs).unwrap()
            ),
            "$3.000000"
        );
    }

    #[test]
    fn per_success_figure_rounds_half_up_without_truncating() {
        // 1 microUSD over 2 succeeded runs: the JSON field keeps the exact
        // quotient and the text figure must round to $0.000001, never
        // truncate to zero.
        let totals = cost_totals(&[(true, 1, false), (true, 0, false)]);
        assert_eq!((totals.total_microusd, totals.succeeded_runs), (1, 2));
        assert_eq!(totals.cost_per_succeeded_run_usd, Some(0.0000005));
        assert_eq!(totals.unpriced_runs, 0);
        assert_eq!(
            per_succeeded_microusd(totals.total_microusd, totals.succeeded_runs),
            Some(1)
        );
        assert_eq!(
            format_usd(
                per_succeeded_microusd(totals.total_microusd, totals.succeeded_runs).unwrap()
            ),
            "$0.000001"
        );
        // Integer half-up: 249 microUSD over 2 runs is exactly 124.5, which is
        // 125 here while the f64 round trip lands below and shows $0.000124.
        for (total, succeeded, expected) in [
            (249, 2, (125, "$0.000125")),
            (5, 3, (2, "$0.000002")),
            (4, 3, (1, "$0.000001")),
            (0, 3, (0, "$0.000000")),
        ] {
            let per_run = per_succeeded_microusd(total, succeeded).unwrap();
            assert_eq!(per_run, expected.0, "{total} over {succeeded} runs");
            assert_eq!(
                format_usd(per_run),
                expected.1,
                "{total} over {succeeded} runs"
            );
        }
    }

    #[test]
    fn zero_succeeded_scope_has_no_per_success_figure() {
        let totals = cost_totals(&[(false, 100, false), (false, 200, true)]);
        assert_eq!(totals.total_microusd, 300);
        assert_eq!(totals.succeeded_runs, 0);
        assert_eq!(totals.cost_per_succeeded_run_usd, None);
        assert_eq!(totals.unpriced_runs, 1);
        // Without its guard the helper would claim u64::MAX instead of "n/a".
        assert_eq!(
            per_succeeded_microusd(totals.total_microusd, totals.succeeded_runs),
            None
        );

        let empty = cost_totals(&[]);
        assert_eq!(empty.total_microusd, 0);
        assert_eq!(empty.succeeded_runs, 0);
        assert_eq!(empty.cost_per_succeeded_run_usd, None);
        assert_eq!(empty.unpriced_runs, 0);
    }

    #[test]
    fn metric_deltas_are_directional_without_signed_overflow() {
        let decrease = MetricComparison::new(u64::MAX, 0);
        assert_eq!(decrease.delta.to_string(), format!("-{}", u64::MAX));
        assert_eq!(
            serde_json::to_value(&decrease).unwrap()["delta"],
            json!({"direction": "decrease", "magnitude": u64::MAX})
        );
        let increase = MetricComparison::new(0, u64::MAX);
        assert_eq!(increase.delta.to_string(), format!("+{}", u64::MAX));
        assert!(matches!(
            MetricComparison::new(7, 7).delta,
            MetricDelta::Unchanged
        ));
    }

    #[test]
    fn metric_comparison_requires_comparable_runs_and_both_records() {
        let metrics = RunMetrics::default();
        assert!(run_metrics_comparison(Some(&metrics), None, true).is_none());
        assert!(run_metrics_comparison(Some(&metrics), Some(&metrics), false).is_none());

        let comparison = run_metrics_comparison(Some(&metrics), Some(&metrics), true)
            .expect("comparable runs with both records compare");
        assert!(matches!(
            comparison.cost_microusd.delta,
            MetricDelta::Unchanged
        ));
    }

    #[test]
    fn variant_mode_never_overrides_private_answer_safeguards() {
        fn event(kind: &str, seq: u64, data: RunEventData) -> RunEvent {
            RunEvent {
                seq,
                ts: String::new(),
                run_id: "run".into(),
                trace_id: String::new(),
                span_id: String::new(),
                parent_span_id: None,
                path: None,
                kind: kind.into(),
                data,
            }
        }
        let run_started = |generator: &str, contract: &str, package: &str| {
            RunEventData::parse(
                "run_started",
                json!({
                    "generator": generator,
                    "generator_path": "/not-reported",
                    "contract_sha256": contract,
                    "package_sha256": package,
                    "inputs": {},
                    "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                    "schema_version": api::JOURNAL_SCHEMA_VERSION,
                    "elapsed_budget_mode": "wall_clock",
                }),
            )
            .unwrap()
        };
        let private_answer = || {
            RunEventData::Unknown(json!({
                "question_id": "private-question",
                "values": {"answer": "same"},
                "private_mcp_answer_commitment": "private",
            }))
        };
        let reference = vec![
            event(
                "run_started",
                1,
                run_started("demo@1", &"a".repeat(64), &"b".repeat(64)),
            ),
            event("user_answered", 2, private_answer()),
        ];
        let candidate = vec![
            event(
                "run_started",
                1,
                run_started("demo@2", &"c".repeat(64), &"d".repeat(64)),
            ),
            event("user_answered", 2, private_answer()),
        ];
        let (reasons, _) = comparison_reasons(&reference, &candidate, true);
        assert_eq!(reasons, ["Private user answers cannot be compared."]);
    }
}
