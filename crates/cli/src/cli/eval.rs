use anyhow::{Context, Result};
use camino::{Utf8Path, Utf8PathBuf};
use contract::{Contract, RuntimeLimits};
use model::OutputManifest;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use service::DirectRun;
use std::collections::{BTreeMap, BTreeSet};

use super::artifacts::{declared_artifact, read_declared_artifact};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EvalSuite {
    pub(crate) name: String,
    #[serde(default = "default_min_pass_rate")]
    pub(crate) min_pass_rate: f64,
    #[serde(default = "default_eval_repetitions")]
    pub(crate) repetitions: usize,
    pub(crate) cases: Vec<EvalCase>,
}

fn default_min_pass_rate() -> f64 {
    1.0
}

fn default_eval_repetitions() -> usize {
    1
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EvalCase {
    pub(crate) name: String,
    #[serde(default, deserialize_with = "contract::deserialize_verified_inputs")]
    pub(crate) inputs: BTreeMap<String, Value>,
    #[serde(default, deserialize_with = "contract::deserialize_verified_answers")]
    pub(crate) answers: BTreeMap<String, Value>,
    #[serde(default)]
    pub(crate) confirmations: BTreeMap<String, bool>,
    #[serde(default)]
    pub(crate) seed: Option<u64>,
    pub(crate) assertions: Vec<EvalAssertion>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum EvalAssertion {
    ArtifactExists {
        path: String,
    },
    ArtifactSha256 {
        path: String,
        sha256: String,
    },
    ArtifactContains {
        path: String,
        text: String,
    },
    ManifestPointer {
        pointer: String,
        equals: Value,
    },
    EventCount {
        kind: String,
        #[serde(default)]
        min: Option<usize>,
        #[serde(default)]
        max: Option<usize>,
    },
    ArtifactMatches {
        path: String,
        pattern: String,
    },
    ArtifactJsonSchema {
        path: String,
        schema: Value,
    },
    EventSequence {
        kinds: Vec<String>,
    },
    MetricMax {
        metric: String,
        max: u64,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct EvalReport {
    suite: String,
    generator: String,
    passed: usize,
    total: usize,
    pass_rate: f64,
    min_pass_rate: f64,
    repetitions: usize,
    #[serde(default)]
    baseline: Option<EvalBaselineComparison>,
    #[serde(default)]
    case_summary: Vec<EvalCaseSummary>,
    #[serde(default)]
    flaky_cases: Vec<String>,
    cases: Vec<EvalCaseReport>,
}

impl EvalReport {
    /// Single-line pass-rate summary shared by the human report and the
    /// `dev --eval` loop.
    pub(crate) fn summary_line(&self) -> String {
        format!(
            "{}: {}/{} passed ({:.2}%)",
            self.suite,
            self.passed,
            self.total,
            self.pass_rate * 100.0
        )
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct EvalCaseSummary {
    pub(crate) name: String,
    pub(crate) passed: usize,
    pub(crate) total: usize,
    pub(crate) flaky: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct EvalCaseReport {
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) repetition: usize,
    pub(crate) passed: bool,
    pub(crate) failures: Vec<String>,
    #[serde(default)]
    pub(crate) tokens_total: Option<u64>,
    #[serde(default)]
    pub(crate) cost_microusd: Option<u64>,
    #[serde(default)]
    pub(crate) duration_ms: Option<u64>,
    #[serde(default)]
    pub(crate) llm_calls: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct EvalBaselineComparison {
    baseline_pass_rate: f64,
    pass_rate_delta: f64,
    regressed_cases: Vec<String>,
    #[serde(default)]
    baseline_cost_microusd_p50: Option<u64>,
    #[serde(default)]
    cost_microusd_p50_delta: Option<i64>,
    #[serde(default)]
    baseline_duration_ms_p50: Option<u64>,
    #[serde(default)]
    duration_ms_p50_delta: Option<i64>,
}

/// Execute the suite, write `report.json`, and print the report. Returns
/// the report so callers such as the dev loop can summarize the outcome;
/// threshold and baseline failures still return an error.
pub(crate) async fn run_eval(
    generator: Utf8PathBuf,
    suite_path: &Utf8Path,
    output_root: &Utf8Path,
    runs_dir: Utf8PathBuf,
    deployment: crate::CliDeployment,
    baseline_path: Option<&Utf8Path>,
    json_output: bool,
) -> Result<EvalReport> {
    let source = files::read_bounded(suite_path, None)?;
    let suite: EvalSuite = model::parse_json_guarded(&source)
        .map_err(|error| anyhow::anyhow!("invalid eval suite `{suite_path}`: {error}"))?;
    validate_eval_suite(&suite)?;
    let generator_contract =
        Contract::load_with_operational_limits(&generator, deployment.operational_limits())
            .with_context(|| format!("failed to load eval generator `{generator}`"))?;
    let timestamp = chrono::Utc::now().format("%Y%m%dT%H%M%S%.fZ").to_string();
    let eval_root = output_root.join(&suite.name).join(timestamp);
    std::fs::create_dir_all(&eval_root)?;
    let service = crate::local_cli_service(Utf8PathBuf::new(), runs_dir, deployment)?;
    let mut reports = Vec::with_capacity(suite.cases.len() * suite.repetitions);
    for repetition in 0..suite.repetitions {
        for (index, case) in suite.cases.iter().enumerate() {
            let case_root = eval_root.join(format!("{index:04}-{}-run-{repetition:03}", case.name));
            let run = DirectRun {
                generator_path: generator.clone(),
                inputs: case.inputs.clone(),
                output_dir: case_root.clone(),
                json_events: false,
                interactive: false,
                answers: case.answers.clone(),
                confirmations: case.confirmations.clone(),
                llm_seed_override: case.seed.map(|seed| seed.saturating_add(repetition as u64)),
                cancellation: Default::default(),
            };
            let report = match service.run_generator_path_with_events(run).await {
                Ok(result) => {
                    let metrics = eval_terminal_metrics(&result.events);
                    EvalCaseReport {
                        name: case.name.clone(),
                        repetition,
                        failures: evaluate_assertions(
                            &case.assertions,
                            &case_root,
                            &result.manifest,
                            &generator_contract.manifest.runtime,
                            &generator_contract.operational_limits,
                            &result.events,
                        )?,
                        passed: false,
                        tokens_total: metrics.map(|metrics| metrics.0),
                        cost_microusd: metrics.map(|metrics| metrics.1),
                        duration_ms: metrics.map(|metrics| metrics.2),
                        llm_calls: metrics.map(|metrics| metrics.3),
                    }
                }
                Err(error) => {
                    let metrics = eval_failed_run_metrics(&case_root);
                    EvalCaseReport {
                        name: case.name.clone(),
                        repetition,
                        passed: false,
                        failures: vec![format!("run failed: {error}")],
                        tokens_total: metrics.map(|metrics| metrics.0),
                        cost_microusd: metrics.map(|metrics| metrics.1),
                        duration_ms: metrics.map(|metrics| metrics.2),
                        llm_calls: metrics.map(|metrics| metrics.3),
                    }
                }
            };
            reports.push(EvalCaseReport {
                passed: report.failures.is_empty(),
                ..report
            });
        }
    }
    let passed = reports.iter().filter(|case| case.passed).count();
    let total = reports.len();
    let pass_rate = if total == 0 {
        0.0
    } else {
        passed as f64 / total as f64
    };
    let (case_summary, flaky_cases) = summarize_eval_cases(&suite, &reports);
    let baseline = baseline_path
        .map(|path| compare_eval_baseline(path, pass_rate, &reports))
        .transpose()?;
    let report = EvalReport {
        suite: suite.name,
        generator: generator.to_string(),
        passed,
        total,
        pass_rate,
        min_pass_rate: suite.min_pass_rate,
        repetitions: suite.repetitions,
        baseline,
        case_summary,
        flaky_cases: flaky_cases.clone(),
        cases: reports,
    };
    let report_path = eval_root.join("report.json");
    let encoded = serde_json::to_vec_pretty(&report)?;
    std::fs::write(&report_path, &encoded)?;
    if json_output {
        // Same fail-closed UTF-8 handling as the trace exporter above.
        println!(
            "{}",
            String::from_utf8(encoded)
                .map_err(|error| anyhow::anyhow!("eval report is not valid UTF-8: {error}"))?
        );
    } else {
        println!("eval {}, report {report_path}", report.summary_line());
        for case in &report.cases {
            if !case.passed {
                for failure in &case.failures {
                    eprintln!("{}: {failure}", case.name);
                }
            }
        }
        if !report.flaky_cases.is_empty() {
            eprintln!("flaky: {}", report.flaky_cases.join(", "));
        }
    }
    if report.pass_rate < report.min_pass_rate {
        anyhow::bail!(
            "eval pass rate {:.4} is below required {:.4}",
            report.pass_rate,
            report.min_pass_rate
        );
    }
    if let Some(comparison) = &report.baseline
        && (!comparison.regressed_cases.is_empty() || comparison.pass_rate_delta < 0.0)
    {
        anyhow::bail!(
            "eval regressed from baseline by {:.4}; regressed cases: {}",
            comparison.pass_rate_delta,
            comparison.regressed_cases.join(", ")
        );
    }
    Ok(report)
}

fn validate_eval_suite(suite: &EvalSuite) -> Result<()> {
    if !safe_eval_name(&suite.name) || suite.cases.is_empty() {
        anyhow::bail!("eval suite requires a safe name and at least one case");
    }
    if !suite.min_pass_rate.is_finite() || !(0.0..=1.0).contains(&suite.min_pass_rate) {
        anyhow::bail!("eval suite min_pass_rate must be from 0 through 1");
    }
    if suite.repetitions == 0 || suite.repetitions > 100 {
        anyhow::bail!("eval suite repetitions must be from 1 through 100");
    }
    let mut names = BTreeSet::new();
    for case in &suite.cases {
        if !safe_eval_name(&case.name) || !names.insert(case.name.as_str()) {
            anyhow::bail!("eval case names must be safe and unique");
        }
        if case.assertions.is_empty() {
            anyhow::bail!("eval case `{}` requires at least one assertion", case.name);
        }
        for assertion in &case.assertions {
            match assertion {
                EvalAssertion::ArtifactMatches { pattern, .. } => {
                    regex::Regex::new(pattern).with_context(|| {
                        format!("eval case `{}` has invalid regex `{pattern}`", case.name)
                    })?;
                }
                EvalAssertion::ArtifactJsonSchema { schema, .. } => {
                    policy::compile_bounded_validator(schema).map_err(|error| {
                        anyhow::anyhow!(
                            "eval case `{}` has invalid or unsafe JSON Schema: {error}",
                            case.name
                        )
                    })?;
                }
                EvalAssertion::EventSequence { kinds } if kinds.is_empty() => {
                    anyhow::bail!(
                        "eval case `{}` event_sequence requires at least one kind",
                        case.name
                    );
                }
                EvalAssertion::MetricMax { metric, .. } if metric.trim().is_empty() => {
                    anyhow::bail!("eval case `{}` metric_max requires a metric", case.name);
                }
                _ => {}
            }
        }
    }
    Ok(())
}

fn safe_eval_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 80
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn compare_eval_baseline(
    path: &Utf8Path,
    pass_rate: f64,
    reports: &[EvalCaseReport],
) -> Result<EvalBaselineComparison> {
    let baseline: EvalReport = serde_json::from_slice(&files::read_bounded(path, None)?)
        .with_context(|| format!("invalid eval baseline `{path}`"))?;
    let baseline_passed = baseline
        .cases
        .iter()
        .map(|case| ((case.name.as_str(), case.repetition), case.passed))
        .collect::<BTreeMap<_, _>>();
    let mut regressed_cases = reports
        .iter()
        .filter(|case| {
            baseline_passed
                .get(&(case.name.as_str(), case.repetition))
                .copied()
                == Some(true)
                && !case.passed
        })
        .map(|case| format!("{}#{}", case.name, case.repetition))
        .collect::<Vec<_>>();
    regressed_cases.sort();
    let baseline_cost_p50 = percentile_u64(
        &baseline
            .cases
            .iter()
            .filter_map(|case| case.cost_microusd)
            .collect::<Vec<_>>(),
    );
    let current_cost_p50 = percentile_u64(
        &reports
            .iter()
            .filter_map(|case| case.cost_microusd)
            .collect::<Vec<_>>(),
    );
    let baseline_duration_p50 = percentile_u64(
        &baseline
            .cases
            .iter()
            .filter_map(|case| case.duration_ms)
            .collect::<Vec<_>>(),
    );
    let current_duration_p50 = percentile_u64(
        &reports
            .iter()
            .filter_map(|case| case.duration_ms)
            .collect::<Vec<_>>(),
    );
    Ok(EvalBaselineComparison {
        baseline_pass_rate: baseline.pass_rate,
        pass_rate_delta: pass_rate - baseline.pass_rate,
        regressed_cases,
        baseline_cost_microusd_p50: baseline_cost_p50,
        cost_microusd_p50_delta: current_cost_p50
            .zip(baseline_cost_p50)
            .map(|(current, baseline)| current as i64 - baseline as i64),
        baseline_duration_ms_p50: baseline_duration_p50,
        duration_ms_p50_delta: current_duration_p50
            .zip(baseline_duration_p50)
            .map(|(current, baseline)| current as i64 - baseline as i64),
    })
}

/// Middle recorded value, choosing the upper middle for even counts. No observations stays unavailable.
pub(crate) fn percentile_u64(values: &[u64]) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    Some(sorted[sorted.len() / 2])
}

/// Read terminal metrics left by a direct run that returned an execution
/// error. The journal is authoritative even when the direct API cannot return
/// its event tail with the error.
fn eval_failed_run_metrics(case_root: &Utf8Path) -> Option<(u64, u64, u64, u64)> {
    let run_meta = service::direct_run_meta_dir(case_root);
    let run_dir = run_meta.parent()?;
    let events = service::read_run_events(run_dir).ok()?;
    eval_terminal_metrics(&events)
}

/// Recorded metrics from the latest terminal run event, when present.
fn eval_terminal_metrics(events: &[api::RunEvent]) -> Option<(u64, u64, u64, u64)> {
    let event = events
        .iter()
        .rev()
        .find(|event| api::is_terminal_event_kind(&event.kind))?;
    let metrics = match &event.data {
        api::RunEventData::RunFinished(data) => data.metrics.as_ref(),
        api::RunEventData::RunError(data) => data.metrics.as_ref(),
        api::RunEventData::RunCanceled(data) | api::RunEventData::RunInterrupted(data) => {
            data.metrics.as_ref()
        }
        _ => None,
    }?;
    Some((
        metrics.tokens_input.saturating_add(metrics.tokens_output),
        metrics.cost_microusd,
        metrics.duration_ms,
        metrics.llm_calls,
    ))
}

/// Aggregate per-case pass counts across repetitions; a case passing at least
/// once and failing at least once is reported as flaky.
pub(crate) fn summarize_eval_cases(
    suite: &EvalSuite,
    reports: &[EvalCaseReport],
) -> (Vec<EvalCaseSummary>, Vec<String>) {
    let mut summary = Vec::new();
    let mut flaky = Vec::new();
    for case in &suite.cases {
        let total = reports
            .iter()
            .filter(|report| report.name == case.name)
            .count();
        let passed = reports
            .iter()
            .filter(|report| report.name == case.name && report.passed)
            .count();
        let is_flaky = passed > 0 && passed < total;
        if is_flaky {
            flaky.push(case.name.clone());
        }
        summary.push(EvalCaseSummary {
            name: case.name.clone(),
            passed,
            total,
            flaky: is_flaky,
        });
    }
    (summary, flaky)
}

fn evaluate_assertions(
    assertions: &[EvalAssertion],
    output_root: &Utf8Path,
    manifest: &OutputManifest,
    runtime: &RuntimeLimits,
    operational_limits: &policy::OperationalLimits,
    events: &[api::RunEvent],
) -> Result<Vec<String>> {
    let manifest_value = serde_json::to_value(manifest)?;
    let mut failures = Vec::new();
    for assertion in assertions {
        let failure = match assertion {
            EvalAssertion::ArtifactExists { path } => declared_artifact(manifest, path).err(),
            EvalAssertion::ArtifactSha256 { path, sha256 } => {
                match declared_artifact(manifest, path) {
                    Ok(artifact) => (artifact.sha256 != *sha256).then(|| {
                        format!(
                            "artifact `{path}` sha256 was {}, expected {sha256}",
                            artifact.sha256
                        )
                    }),
                    Err(error) => Some(error),
                }
            }
            EvalAssertion::ArtifactContains { path, text } => {
                match read_declared_artifact(
                    output_root,
                    manifest,
                    path,
                    runtime,
                    operational_limits,
                ) {
                    Ok(bytes) => match std::str::from_utf8(&bytes) {
                        Ok(content) if content.contains(text) => None,
                        Ok(_) => Some(format!("artifact `{path}` did not contain expected text")),
                        Err(error) => Some(format!("artifact `{path}` is not UTF-8: {error}")),
                    },
                    Err(error) => Some(error),
                }
            }
            EvalAssertion::ManifestPointer { pointer, equals } => manifest_value
                .pointer(pointer)
                .filter(|actual| *actual == equals)
                .is_none()
                .then(|| format!("manifest pointer `{pointer}` did not equal {equals}")),
            EvalAssertion::EventCount { kind, min, max } => {
                let count = events.iter().filter(|event| event.kind == *kind).count();
                let below = min.is_some_and(|minimum| count < minimum);
                let above = max.is_some_and(|maximum| count > maximum);
                (below || above).then(|| {
                    format!(
                        "event `{kind}` count {count} was outside {}..{}",
                        min.unwrap_or_default(),
                        max.map_or_else(|| "unbounded".into(), |value| value.to_string())
                    )
                })
            }
            EvalAssertion::ArtifactMatches { path, pattern } => {
                let regex = regex::Regex::new(pattern)
                    .with_context(|| format!("invalid artifact regex `{pattern}`"))?;
                match read_declared_artifact(
                    output_root,
                    manifest,
                    path,
                    runtime,
                    operational_limits,
                ) {
                    Ok(bytes) => match std::str::from_utf8(&bytes) {
                        Ok(content) if regex.is_match(content) => None,
                        Ok(_) => Some(format!("artifact `{path}` did not match `{pattern}`")),
                        Err(error) => Some(format!("artifact `{path}` is not UTF-8: {error}")),
                    },
                    Err(error) => Some(error),
                }
            }
            EvalAssertion::ArtifactJsonSchema { path, schema } => {
                let validator = policy::compile_bounded_validator(schema).map_err(|error| {
                    anyhow::anyhow!("invalid JSON Schema for artifact `{path}`: {error}")
                })?;
                match read_declared_artifact(
                    output_root,
                    manifest,
                    path,
                    runtime,
                    operational_limits,
                )
                .and_then(|bytes| {
                    model::parse_json_guarded::<Value>(&bytes).map_err(|error| error.to_string())
                }) {
                    Ok(value) => validator.validate(&value).err().map(|error| {
                        format!(
                            "artifact `{path}` failed JSON Schema at `{}`",
                            error.instance_path()
                        )
                    }),
                    Err(error) => Some(format!(
                        "artifact `{path}` could not be parsed as JSON: {error}"
                    )),
                }
            }
            EvalAssertion::EventSequence { kinds } => {
                let mut expected = kinds.iter();
                let mut next = expected.next();
                for event in events {
                    if next.is_some_and(|kind| kind == &event.kind) {
                        next = expected.next();
                    }
                }
                next.map(|missing| {
                    format!("event trajectory did not reach ordered event `{missing}`")
                })
            }
            EvalAssertion::MetricMax { metric, max } => {
                let pointer = format!("/metrics/{metric}");
                let actual = events
                    .iter()
                    .rev()
                    .find(|event| event.kind == "run_finished")
                    .and_then(|event| serde_json::to_value(&event.data).ok())
                    .and_then(|data| data.pointer(&pointer).and_then(Value::as_u64));
                match actual {
                    Some(actual) if actual <= *max => None,
                    Some(actual) => Some(format!(
                        "metric `{metric}` was {actual}, exceeding maximum {max}"
                    )),
                    None => Some(format!("metric `{metric}` was not recorded")),
                }
            }
        };
        if let Some(failure) = failure {
            failures.push(failure);
        }
    }
    Ok(failures)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinded(seq: u64, kind: &str) -> api::RunEvent {
        api::RunEvent {
            seq,
            ts: "2026-10-08T00:00:00Z".into(),
            run_id: "run-dup".into(),
            trace_id: "trace-dup".into(),
            span_id: format!("span-{seq}"),
            parent_span_id: None,
            path: None,
            kind: kind.into(),
            data: api::RunEventData::Unknown(serde_json::json!({})),
        }
    }

    fn finished(seq: u64) -> api::RunEvent {
        kinded(seq, "step_finished")
    }

    fn typed_event(seq: u64, kind: &str, data: Value) -> api::RunEvent {
        let mut event = kinded(seq, kind);
        event.data = api::RunEventData::parse(kind, data).unwrap();
        event
    }

    fn metered(seq: u64, kind: &str, calls: u64) -> api::RunEvent {
        let mut event = kinded(seq, kind);
        event.data = api::RunEventData::Unknown(serde_json::json!({
            "metrics": { "llm_calls": calls },
        }));
        event
    }

    #[test]
    fn manifest_pointer_can_assert_artifact_paths_without_hashes() {
        let mut manifest = OutputManifest {
            artifacts: ["report.md", "summary.json"]
                .map(|path| model::OutputArtifact {
                    path: path.into(),
                    sha256: format!("sha-{path}"),
                    bytes: path.len() as u64,
                    label: path.into(),
                    required: true,
                    mime: None,
                    description: String::new(),
                    preview: model::ArtifactPreview::None,
                })
                .to_vec(),
        };
        let assertions = [
            EvalAssertion::ManifestPointer {
                pointer: "/artifacts/0/path".into(),
                equals: serde_json::json!("report.md"),
            },
            EvalAssertion::ManifestPointer {
                pointer: "/artifacts/1/path".into(),
                equals: serde_json::json!("summary.json"),
            },
        ];
        let root = Utf8PathBuf::from(".");
        let runtime = RuntimeLimits::default();
        let operational_limits = policy::OperationalLimits::default();
        let failures = evaluate_assertions(
            &assertions,
            root.as_path(),
            &manifest,
            &runtime,
            &operational_limits,
            &[],
        )
        .expect("path assertions should evaluate");
        assert!(failures.is_empty(), "unexpected failures: {failures:?}");

        manifest.artifacts[0].sha256 = "new-content-hash".into();
        manifest.artifacts[0].bytes += 100;
        let failures = evaluate_assertions(
            &assertions,
            root.as_path(),
            &manifest,
            &runtime,
            &operational_limits,
            &[],
        )
        .expect("path assertions should ignore content metadata");
        assert!(failures.is_empty(), "unexpected failures: {failures:?}");

        let wrong_path = [EvalAssertion::ManifestPointer {
            pointer: "/artifacts/0/path".into(),
            equals: serde_json::json!("unexpected.md"),
        }];
        let failures = evaluate_assertions(
            &wrong_path,
            root.as_path(),
            &manifest,
            &runtime,
            &operational_limits,
            &[],
        )
        .expect("a wrong path should be an assertion failure");
        assert_eq!(failures.len(), 1);
    }

    #[test]
    fn artifact_json_schema_rejects_unsupported_numbers_before_validation() {
        // This integer rounds to the schema constant as f64 if parsed directly
        // into Value, so it must fail before JSON Schema sees the artifact.
        let root =
            std::env::temp_dir().join(format!("qcg-eval-artifact-number-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&root).expect("artifact directory should create");
        let content = b"18446744073709551617";
        std::fs::write(root.join("out.json"), content).expect("artifact should write");
        let manifest = OutputManifest {
            artifacts: vec![model::OutputArtifact {
                path: "out.json".into(),
                sha256: String::new(),
                bytes: content.len() as u64,
                label: "out.json".into(),
                required: true,
                mime: Some("application/json".into()),
                description: String::new(),
                preview: model::ArtifactPreview::None,
            }],
        };
        let assertions = [EvalAssertion::ArtifactJsonSchema {
            path: "out.json".into(),
            schema: serde_json::json!({"const": 18446744073709551616.0}),
        }];
        let failures = evaluate_assertions(
            &assertions,
            Utf8Path::from_path(&root).expect("temp path should be UTF-8"),
            &manifest,
            &RuntimeLimits::default(),
            &policy::OperationalLimits::default(),
            &[],
        )
        .expect("valid schema should evaluate");
        std::fs::remove_dir_all(&root).ok();

        assert_eq!(
            failures.len(),
            1,
            "unsupported integer must fail the assertion"
        );
        assert!(
            failures[0].contains("could not be parsed as JSON")
                && failures[0].contains("numbers must be integers"),
            "failure should identify the unsupported JSON number: {}",
            failures[0]
        );
    }

    #[test]
    fn duplicate_effect_passes_uncapped_but_trips_explicit_max() {
        // Replay of the duplicate-write probe through the real eval gate:
        // two `step_finished` events with identical checked artifact content
        // pass a declared-only uncapped suite (false accept) and fail only
        // when the suite caps the count with an explicit `max`.
        let events = vec![finished(0), finished(1)];
        let manifest = OutputManifest { artifacts: vec![] };
        let runtime = RuntimeLimits::default();
        let operational_limits = policy::OperationalLimits::default();
        let root = Utf8PathBuf::from(".");
        let uncapped = vec![EvalAssertion::EventCount {
            kind: "step_finished".into(),
            min: Some(1),
            max: None,
        }];
        let failures = evaluate_assertions(
            &uncapped,
            root.as_path(),
            &manifest,
            &runtime,
            &operational_limits,
            &events,
        )
        .expect("uncapped eval must run");
        assert!(
            failures.is_empty(),
            "uncapped suite false-accepts the duplicate effect: {failures:?}"
        );
        let capped = vec![EvalAssertion::EventCount {
            kind: "step_finished".into(),
            min: Some(1),
            max: Some(1),
        }];
        let failures = evaluate_assertions(
            &capped,
            root.as_path(),
            &manifest,
            &runtime,
            &operational_limits,
            &events,
        )
        .expect("capped eval must run");
        assert_eq!(failures.len(), 1, "explicit max must catch the duplicate");
        assert!(
            failures[0].contains("outside 1..1"),
            "cap failure must name the bound, got: {}",
            failures[0]
        );
    }

    #[test]
    fn event_sequence_tolerates_noise_but_count_cap_catches_extra() {
        // Replay of a noise-interleaved trajectory through the real eval
        // gate: `event_sequence` is a subsequence match, so an interleaved
        // `llm_delta` passes declared-only and only an explicit
        // `event_count` max on the noise kind catches the extra event.
        let events = vec![
            kinded(0, "step_started"),
            kinded(1, "llm_delta"),
            kinded(2, "step_finished"),
        ];
        let manifest = OutputManifest { artifacts: vec![] };
        let runtime = RuntimeLimits::default();
        let operational_limits = policy::OperationalLimits::default();
        let root = Utf8PathBuf::from(".");
        let sequence = vec![EvalAssertion::EventSequence {
            kinds: vec!["step_started".into(), "step_finished".into()],
        }];
        let failures = evaluate_assertions(
            &sequence,
            root.as_path(),
            &manifest,
            &runtime,
            &operational_limits,
            &events,
        )
        .expect("sequence eval must run");
        assert!(
            failures.is_empty(),
            "sequence false-accepts interleaved noise by design: {failures:?}"
        );
        let capped = vec![EvalAssertion::EventCount {
            kind: "llm_delta".into(),
            min: None,
            max: Some(0),
        }];
        let failures = evaluate_assertions(
            &capped,
            root.as_path(),
            &manifest,
            &runtime,
            &operational_limits,
            &events,
        )
        .expect("capped eval must run");
        assert_eq!(failures.len(), 1, "explicit max must catch the extra event");
        assert!(
            failures[0].contains("outside 0..0"),
            "cap failure must name the bound, got: {}",
            failures[0]
        );
    }

    #[test]
    fn absent_latest_terminal_metrics_stay_unavailable() {
        let recorded = typed_event(
            0,
            "run_finished",
            serde_json::json!({
                "status": "success",
                "metrics": model::RunMetrics::default(),
            }),
        );
        let absent = typed_event(1, "run_error", serde_json::json!({"error": "recovery"}));
        assert_eq!(eval_terminal_metrics(&[recorded, absent]), None);
    }

    #[tokio::test]
    async fn failed_eval_case_keeps_metrics_from_its_terminal_journal() {
        let root = Utf8PathBuf::from_path_buf(
            std::env::temp_dir().join(format!("qcg-eval-failed-metrics-{}", uuid::Uuid::now_v7())),
        )
        .unwrap();
        std::fs::create_dir_all(&root).expect("test directory should create");
        let suite = root.join("suite.json");
        std::fs::write(
            &suite,
            r#"{"name":"suite","min_pass_rate":0,"cases":[{"name":"case","assertions":[{"type":"event_count","kind":"run_finished","min":1}]}]}"#,
        )
        .expect("suite should write");
        let generator = Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/generators/format-check");
        let deployment = crate::CliDeployment::from_runtime(
            std::sync::Arc::new(service::LlmRuntime::builtins()),
            policy::ContainerTimeouts::default(),
            policy::RetentionPolicy::default(),
            Some(1),
        );
        let output_root = root.join("evals");
        let report = run_eval(
            generator,
            suite.as_path(),
            output_root.as_path(),
            root.join("runs"),
            deployment,
            None,
            false,
        )
        .await
        .expect("zero minimum pass rate should return the failed-case report");
        let case = &report.cases[0];
        assert!(
            !case.passed,
            "the second step should exceed the run ceiling"
        );
        assert!(
            case.failures[0].contains("global step budget exceeded"),
            "expected the configured ceiling failure: {:?}",
            case.failures
        );
        assert_eq!(case.tokens_total, Some(0));
        assert_eq!(case.cost_microusd, Some(0));
        assert!(case.duration_ms.is_some());
        assert_eq!(case.llm_calls, Some(0));
        std::fs::remove_dir_all(root).expect("test directory should be removed");
    }

    #[test]
    fn eval_p50_uses_upper_middle_for_even_samples() {
        assert_eq!(percentile_u64(&[40, 10, 30, 20]), Some(30));
    }

    #[test]
    fn baseline_metric_deltas_are_unavailable_when_current_metrics_are_missing() {
        let path = Utf8PathBuf::from_path_buf(
            std::env::temp_dir().join(format!("qcg-eval-baseline-{}.json", uuid::Uuid::now_v7())),
        )
        .unwrap();
        let baseline = serde_json::json!({
            "suite": "suite",
            "generator": "demo",
            "passed": 1,
            "total": 1,
            "pass_rate": 1.0,
            "min_pass_rate": 1.0,
            "repetitions": 1,
            "cases": [{
                "name": "case",
                "repetition": 0,
                "passed": true,
                "failures": [],
                "tokens_total": 10,
                "cost_microusd": 12,
                "duration_ms": 34,
                "llm_calls": 1,
            }],
        });
        std::fs::write(&path, serde_json::to_vec(&baseline).unwrap()).unwrap();
        let current = [EvalCaseReport {
            name: "case".into(),
            repetition: 0,
            passed: true,
            failures: vec![],
            tokens_total: None,
            cost_microusd: None,
            duration_ms: None,
            llm_calls: None,
        }];
        let comparison = compare_eval_baseline(path.as_path(), 1.0, &current).unwrap();
        let _ = std::fs::remove_file(path);
        assert_eq!(comparison.baseline_cost_microusd_p50, Some(12));
        assert_eq!(comparison.cost_microusd_p50_delta, None);
        assert_eq!(comparison.baseline_duration_ms_p50, Some(34));
        assert_eq!(comparison.duration_ms_p50_delta, None);
    }

    #[test]
    fn metric_max_reads_run_finished_only_and_fails_closed_otherwise() {
        // Replay of a failed-run trajectory through the real eval gate:
        // `metric_max` resolves only against `run_finished`, so a
        // `run_error` carrying metrics still fails closed with
        // "was not recorded" while the same payload on `run_finished`
        // enforces the ceiling.
        let manifest = OutputManifest { artifacts: vec![] };
        let runtime = RuntimeLimits::default();
        let operational_limits = policy::OperationalLimits::default();
        let root = Utf8PathBuf::from(".");
        let ceiling = vec![EvalAssertion::MetricMax {
            metric: "llm_calls".into(),
            max: 5,
        }];
        let failures = evaluate_assertions(
            &ceiling,
            root.as_path(),
            &manifest,
            &runtime,
            &operational_limits,
            &[metered(0, "run_error", 3)],
        )
        .expect("error-trajectory eval must run");
        assert_eq!(
            failures.len(),
            1,
            "failed-run metrics must not satisfy the ceiling: {failures:?}"
        );
        assert!(
            failures[0].contains("was not recorded"),
            "missing terminal must fail closed, got: {}",
            failures[0]
        );
        let failures = evaluate_assertions(
            &ceiling,
            root.as_path(),
            &manifest,
            &runtime,
            &operational_limits,
            &[metered(0, "run_finished", 3)],
        )
        .expect("finished-trajectory eval must run");
        assert!(
            failures.is_empty(),
            "finished-run metrics within ceiling must pass: {failures:?}"
        );
        let failures = evaluate_assertions(
            &ceiling,
            root.as_path(),
            &manifest,
            &runtime,
            &operational_limits,
            &[metered(0, "run_finished", 7)],
        )
        .expect("over-ceiling eval must run");
        assert_eq!(failures.len(), 1, "over-ceiling metrics must fail");
        assert!(
            failures[0].contains("exceeding maximum 5"),
            "ceiling failure must name the bound, got: {}",
            failures[0]
        );
    }

    #[test]
    fn eval_case_inputs_enforce_raw_integer_bounds() {
        let ok: EvalSuite = serde_json::from_str(
            r#"{"name": "suite", "cases": [{"name": "case", "inputs": {"small": -9223372036854775808}, "assertions": [{"type": "event_count", "kind": "x"}]}]}"#,
        )
        .expect("exact bound must pass");
        assert_eq!(ok.cases[0].inputs["small"].as_i64(), Some(i64::MIN));

        let error = serde_json::from_str::<EvalSuite>(
            r#"{"name": "suite", "cases": [{"name": "case", "inputs": {"payload": 18446744073709551616}, "assertions": [{"type": "event_count", "kind": "x"}]}]}"#,
        )
        .expect_err("out-of-range integer must be rejected");
        assert!(
            error.to_string().contains("numbers must be integers"),
            "unexpected message: {error}"
        );

        let error = serde_json::from_str::<EvalSuite>(
            r#"{"name": "suite", "cases": [{"name": "case", "inputs": {"payload": {"nested": [{"number": 1e9999}]}}, "assertions": [{"type": "event_count", "kind": "x"}]}]}"#,
        )
        .expect_err("non-finite float must be rejected");
        assert!(
            error.to_string().contains("numbers must be integers"),
            "unexpected message: {error}"
        );
    }

    #[tokio::test]
    async fn run_eval_refuses_out_of_range_suite_numbers() {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("qcg-eval-guard-{stamp}"));
        std::fs::create_dir_all(&dir).expect("temp dir should create");
        let suite = dir.join("suite.json");
        std::fs::write(
            &suite,
            r#"{"name": "suite", "cases": [{"name": "case", "assertions": [{"type": "manifest_pointer", "pointer": "/value", "equals": 18446744073709551616}]}]}"#,
        )
        .expect("suite should write");
        let deployment = crate::CliDeployment {
            llm_runtime: std::sync::Arc::new(service::LlmRuntime::builtins()),
            container_timeouts: policy::ContainerTimeouts::default(),
            retention: policy::RetentionPolicy::default(),
            max_total_steps: None,
        };
        let error = run_eval(
            Utf8PathBuf::from("/nonexistent/generator"),
            Utf8Path::from_path(&suite).expect("suite path is UTF-8"),
            Utf8Path::from_path(&dir).expect("dir path is UTF-8"),
            Utf8PathBuf::from_path_buf(dir.join("runs")).expect("runs path is UTF-8"),
            deployment,
            None,
            false,
        )
        .await
        .expect_err("an out-of-range suite must be refused");
        std::fs::remove_dir_all(&dir).ok();
        assert!(error.to_string().contains("invalid eval suite"), "{error}");
        assert!(error.to_string().contains("[-2^63, 2^64-1]"), "{error}");
    }

    #[test]
    fn eval_suite_assertions_enforce_raw_integer_bounds() {
        let ok: EvalSuite = model::parse_json_guarded(
            r#"{"name": "suite", "cases": [{"name": "case", "assertions": [{"type": "manifest_pointer", "pointer": "/value", "equals": 9223372036854775807}]}]}"#
                .as_bytes(),
        )
        .expect("in-range integer expectation must pass");
        let [EvalAssertion::ManifestPointer { equals, .. }] = &ok.cases[0].assertions[..] else {
            panic!("expected a manifest pointer assertion");
        };
        assert_eq!(equals.as_i64(), Some(i64::MAX));

        let error = model::parse_json_guarded::<EvalSuite>(
            r#"{"name": "suite", "cases": [{"name": "case", "assertions": [{"type": "manifest_pointer", "pointer": "/value", "equals": 18446744073709551616}]}]}"#
                .as_bytes(),
        )
        .expect_err("out-of-range expectation must be refused");
        assert!(
            error.to_string().contains("numbers must be integers"),
            "{error}"
        );

        let error = model::parse_json_guarded::<EvalSuite>(
            r#"{"name": "suite", "cases": [{"name": "case", "assertions": [{"type": "artifact_json_schema", "path": "out.json", "schema": {"type": "integer", "maximum": 18446744073709551616}}]}]}"#
                .as_bytes(),
        )
        .expect_err("out-of-range schema bound must be refused");
        assert!(
            error.to_string().contains("numbers must be integers"),
            "{error}"
        );

        let ok: EvalSuite = model::parse_json_guarded(
            r#"{"name": "suite", "cases": [{"name": "case", "assertions": [{"type": "manifest_pointer", "pointer": "/ratio", "equals": 0.5}]}]}"#
                .as_bytes(),
        )
        .expect("finite float expectation must pass");
        let [EvalAssertion::ManifestPointer { equals, .. }] = &ok.cases[0].assertions[..] else {
            panic!("expected a manifest pointer assertion");
        };
        assert_eq!(equals.as_f64(), Some(0.5));
    }

    #[test]
    fn eval_case_answers_enforce_raw_integer_bounds() {
        let ok: EvalSuite = serde_json::from_str(
            r#"{"name":"suite","cases":[{"name":"case","inputs":{},"answers":{"q":{"amount":1.25}},"assertions":[{"type":"event_count","kind":"x"}]}]}"#,
        )
        .expect("finite float answers must pass");
        assert_eq!(ok.cases[0].answers["q"]["amount"].as_f64(), Some(1.25));

        let error = serde_json::from_str::<EvalSuite>(
            r#"{"name":"suite","cases":[{"name":"case","inputs":{},"answers":{"q":{"amount":18446744073709551616}},"assertions":[{"type":"event_count","kind":"x"}]}]}"#,
        )
        .expect_err("out-of-range answer integer must be rejected");
        assert!(
            error.to_string().contains("numbers must be integers"),
            "unexpected message: {error}"
        );
    }
}
