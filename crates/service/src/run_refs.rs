//! Run-reference resolution: turn a `run_ref` resource selector into an
//! immutable, hash-pinned material for one execution.
//!
//! Resolution is policy (which run, which declared artifact) and happens
//! once per run; the result is persisted under the run metadata so a resume
//! never depends on the source run surviving retention. The engine only
//! consumes the material and copies it into its own workspace.

use std::collections::BTreeMap;

use crate::runs_api::RunFailure;
use api::{ApiError, RunReferenceContext};
use camino::{Utf8Path, Utf8PathBuf};
use contract::{Contract, ResourceKind};
use engine::RunRefMaterial;
use serde::{Deserialize, Serialize};
use sha2::Digest as _;
use std::io::Write as _;

/// Persisted resolution result: the bytes live beside this index, so resume
/// reads them without touching the source run.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedRunRef {
    source_run_id: String,
    artifact: String,
    sha256: String,
    bytes: usize,
}

const RUN_REF_INDEX: &str = "run-refs.json";
const RUN_REF_DIR: &str = "run-refs";

/// Failure from [`load_or_resolve_run_refs`]: the underlying [`ApiError`]
/// for direct-run propagation plus an optional bounded [`RunReferenceContext`]
/// for queued journaling. Only source-selection failures carry a context,
/// and only when both the resource token and the selector value are
/// conservative identifiers; every other failure omits it.
#[derive(Debug)]
pub(crate) struct RunRefResolveError {
    pub failure: Box<RunFailure>,
    pub context: Option<RunReferenceContext>,
}

impl RunRefResolveError {
    fn persisted(
        operation: &'static str,
        object: &str,
        fields: crate::lifecycle::FailureFields,
        detail: String,
    ) -> Self {
        Self {
            failure: Box::new(RunFailure {
                operation,
                object: policy::sanitize_diagnostic_value(object).into(),
                fields,
                api: ApiError::internal(detail),
            }),
            context: None,
        }
    }

    fn io(operation: &'static str, object: &str, detail: &str, error: std::io::Error) -> Self {
        Self::persisted(
            operation,
            object,
            ("io", Some(error.kind()), error.raw_os_error()),
            format!("{detail}: {error}"),
        )
    }

    fn without_context(error: ApiError) -> Self {
        Self {
            failure: Box::new(RunFailure::api(
                "load_or_resolve_run_refs",
                "run_references",
                error,
            )),
            context: None,
        }
    }
}

/// Builds the bounded journal context for a source-selection failure, or
/// `None` when the resource token, selector kind, or selector value is not
/// a conservative identifier (ASCII letters/digits plus `._-`, max 128
/// bytes). Artifact names, digests, paths, and underlying error text never
/// enter the context.
fn run_reference_context(
    resource: &str,
    selector: &Option<(&'static str, &str)>,
) -> Option<RunReferenceContext> {
    let (kind, value) = (*selector)?;
    let selector_kind = RunReferenceContext::selector_kind_from_str(kind)?;
    RunReferenceContext::new(resource, selector_kind, value)
}

/// Loads persisted run references for this run, or resolves and persists
/// them on first execution. An unresolved reference fails explicitly; there
/// is no fallback to a different run or artifact.
///
/// The error carries the underlying [`ApiError`] for direct-run callers and,
/// for source-selection failures with validated tokens, the bounded
/// [`RunReferenceContext`] queued lifecycle journals alongside its generic
/// `run_error.error`. Package, index, artifact, and persistence failures
/// never carry a context.
pub(crate) fn load_or_resolve_run_refs(
    runs_dir: &Utf8Path,
    contract: &Contract,
    metadata_dir: &Utf8Path,
) -> Result<BTreeMap<String, RunRefMaterial>, RunRefResolveError> {
    let referenced: Vec<(&str, &contract::ResourceDef)> = contract
        .manifest
        .resources
        .iter()
        .filter(|(_, resource)| resource.kind == ResourceKind::RunRef)
        .map(|(name, resource)| (name.as_str(), resource))
        .collect();
    if referenced.is_empty() {
        return Ok(BTreeMap::new());
    }
    if let Some(persisted) = load_persisted(metadata_dir, &referenced)? {
        return Ok(persisted);
    }
    let mut resolved = BTreeMap::new();
    for (name, resource) in &referenced {
        let params = match resource.run_ref_params(name) {
            Ok(params) => params,
            Err(error) => {
                return Err(RunRefResolveError::without_context(ApiError::internal(
                    error.to_string(),
                )));
            }
        };
        let selector = params.selector.single();
        let source = match resolve_source_run(runs_dir, &selector) {
            Ok(source) => source,
            Err(reason) => {
                let context = run_reference_context(name, &selector);
                return Err(RunRefResolveError {
                    failure: Box::new(RunFailure::api(
                        "resolve_source_run",
                        "source_run",
                        ApiError::invalid_field(*name, reason),
                    )),
                    context,
                });
            }
        };
        let artifact = match read_source_artifact(&source, &params) {
            Ok(artifact) => artifact,
            Err(reason) => {
                return Err(RunRefResolveError::without_context(
                    ApiError::invalid_field(*name, reason),
                ));
            }
        };
        resolved.insert(
            (*name).to_string(),
            RunRefMaterial {
                source_run_id: source.run_id,
                artifact: artifact.path,
                sha256: artifact.sha256,
                bytes: artifact.bytes,
            },
        );
    }
    persist(metadata_dir, &resolved)?;
    Ok(resolved)
}

/// The parent's recorded model responses when this run is a continuation
/// (`reuse` on its queued record). An unreadable parent yields none, so every
/// step simply executes.
pub(crate) fn reuse_source(
    runs_dir: &Utf8Path,
    journaled: &[serde_json::Value],
) -> Option<std::sync::Arc<engine::ReuseSource>> {
    let queued = journaled
        .iter()
        .find(|event| event["t"] == "run_queued" && event["reuse"] == "matching")?;
    let parent = queued["parent_run_id"]
        .as_str()
        .filter(|id| policy::is_safe_path_component(id))?;
    let dir = runs_dir.join(parent);
    let events = crate::summaries::read_journal_events(&dir).ok()?;
    let metadata = crate::summaries::run_meta_dir(&dir);
    Some(std::sync::Arc::new(engine::ReuseSource::from_events(
        parent, &metadata, &events,
    )))
}

#[derive(Debug)]
struct SourceRun {
    bounds: engine::RunReadBounds,
    run_id: String,
    meta_dir: Utf8PathBuf,
}

struct SourceArtifact {
    path: String,
    sha256: String,
    bytes: Vec<u8>,
}

struct SourceCandidate {
    bounds: engine::RunReadBounds,
    started_at: String,
    run_id: String,
    status: String,
    run_dir: Utf8PathBuf,
}

fn resolve_source_run(
    runs_dir: &Utf8Path,
    selector: &Option<(&'static str, &str)>,
) -> Result<SourceRun, String> {
    let Some((kind, value)) = selector else {
        return Err(
            "requires exactly one selector: run_id, latest_success, or latest_terminal".to_string(),
        );
    };
    match *kind {
        "run_id" => {
            if !policy::is_safe_path_component(value) {
                return Err(format!(
                    "source run id `{value}` is not a safe path component"
                ));
            }
            let source_dir = runs_dir.join(value);
            let summary = crate::summaries::run_selector_info(&source_dir)
                .map_err(|error| format!("source run `{value}` is unreadable: {error}"))?;
            if let Some(record) =
                crate::invalidation::read_invalidation(&source_dir).map_err(|error| {
                    format!("source run `{value}` invalidation is unreadable: {error}")
                })?
            {
                return Err(format!(
                    "source run `{value}` is invalidated: {}",
                    record.reason
                ));
            }
            if summary.status != "success" {
                return Err(format!(
                    "source run `{value}` is `{}`; declared artifacts require a successful run",
                    summary.status
                ));
            }
            Ok(SourceRun {
                bounds: summary.bounds,
                run_id: value.to_string(),
                meta_dir: crate::summaries::run_meta_dir(&source_dir),
            })
        }
        "latest_success" | "latest_terminal" => {
            let mut candidates = Vec::new();
            let mut scanned = 0_usize;
            for entry in std::fs::read_dir(runs_dir)
                .map_err(|error| format!("runs directory is unreadable: {error}"))?
            {
                scanned += 1;
                if scanned > policy::MAX_DIRECTORY_SCAN_ENTRIES {
                    return Err("runs directory scan limit exceeded".to_string());
                }
                let entry =
                    entry.map_err(|error| format!("runs directory is unreadable: {error}"))?;
                let path = Utf8PathBuf::from_path_buf(entry.path())
                    .map_err(|path| format!("run path is not UTF-8: {}", path.display()))?;
                if !path.join("meta").join("journal.jsonl").exists() {
                    continue;
                }
                // Read only execution history here. Invalidation is checked
                // after generator/status filtering and candidate ordering, so
                // unrelated or unchosen corrupt sidecars cannot shadow a valid
                // selector result.
                let summary = match crate::summaries::run_selector_info(&path) {
                    Ok(summary) => summary,
                    Err(_) => continue,
                };
                let generator_id = summary
                    .generator
                    .split_once('@')
                    .map(|(id, _)| id)
                    .unwrap_or(summary.generator.as_str());
                if generator_id != *value {
                    continue;
                }
                let matched = if *kind == "latest_success" {
                    summary.status == "success"
                } else {
                    matches!(
                        summary.status.as_str(),
                        "success" | "failed" | "canceled" | "interrupted"
                    )
                };
                if matched {
                    candidates.push(SourceCandidate {
                        bounds: summary.bounds,
                        started_at: summary.started_at,
                        run_id: summary.run_id,
                        status: summary.status,
                        run_dir: path,
                    });
                }
            }
            // Stable ordering preserves the existing directory-order tie
            // behavior while examining the newest candidate first.
            candidates.sort_by(|left, right| right.started_at.cmp(&left.started_at));
            let candidate = if *kind == "latest_success" {
                let mut selected = None;
                for candidate in candidates {
                    let invalidation = crate::invalidation::read_invalidation(&candidate.run_dir)
                        .map_err(|error| {
                        format!(
                            "source run `{}` invalidation is unreadable: {error}",
                            candidate.run_id
                        )
                    })?;
                    if invalidation.is_none() {
                        selected = Some(candidate);
                        break;
                    }
                }
                selected
            } else {
                candidates.into_iter().next()
            };
            let Some(candidate) = candidate else {
                return Err(format!(
                    "no {} run of generator `{value}` is available",
                    if *kind == "latest_success" {
                        "successful"
                    } else {
                        "terminal"
                    }
                ));
            };
            if *kind == "latest_terminal"
                && let Some(record) = crate::invalidation::read_invalidation(&candidate.run_dir)
                    .map_err(|error| {
                        format!(
                            "source run `{}` invalidation is unreadable: {error}",
                            candidate.run_id
                        )
                    })?
            {
                return Err(format!(
                    "source run `{}` is invalidated: {}",
                    candidate.run_id, record.reason
                ));
            }
            if *kind == "latest_terminal" && candidate.status != "success" {
                return Err(format!(
                    "latest terminal run `{}` of generator `{value}` is `{}`; declared artifacts require a successful run",
                    candidate.run_id, candidate.status
                ));
            }
            Ok(SourceRun {
                bounds: candidate.bounds,
                run_id: candidate.run_id,
                meta_dir: crate::summaries::run_meta_dir(&candidate.run_dir),
            })
        }
        other => Err(format!("unsupported selector `{other}`")),
    }
}

fn read_source_artifact(
    source: &SourceRun,
    params: &contract::RunRefParams,
) -> Result<SourceArtifact, String> {
    let manifest = engine::read_output_manifest_with_bounds(&source.meta_dir, source.bounds.output)
        .map_err(|error| {
            format!(
                "source run `{}` has no output manifest: {error}",
                source.run_id
            )
        })?;
    let declared = manifest
        .artifacts
        .iter()
        .find(|artifact| artifact.path == params.artifact)
        .ok_or_else(|| {
            format!(
                "source run `{}` does not declare artifact `{}`",
                source.run_id, params.artifact
            )
        })?;
    let workspace = source
        .meta_dir
        .parent()
        .ok_or_else(|| "source run metadata has no parent".to_string())?
        .join("workspace");
    let resolved = engine::resolve_artifact_path(&workspace, &declared.path)
        .map_err(|error| format!("source artifact path is unsafe: {error}"))?;
    let bytes = files::read_bounded(&resolved, Some(params.max_bytes)).map_err(|error| {
        format!(
            "source artifact `{}` could not be read within {} bytes: {error}",
            params.artifact, params.max_bytes
        )
    })?;
    let sha256 = hex::encode(sha2::Sha256::digest(&bytes));
    if sha256 != declared.sha256 {
        return Err(format!(
            "source artifact `{}` does not match its manifest digest",
            params.artifact
        ));
    }
    if let Some(required) = &params.require_sha256
        && !sha256.eq_ignore_ascii_case(required)
    {
        return Err(format!(
            "source artifact `{}` does not match the declared require_sha256",
            params.artifact
        ));
    }
    Ok(SourceArtifact {
        path: declared.path.clone(),
        sha256,
        bytes,
    })
}

fn load_persisted(
    metadata_dir: &Utf8Path,
    referenced: &[(&str, &contract::ResourceDef)],
) -> Result<Option<BTreeMap<String, RunRefMaterial>>, RunRefResolveError> {
    let index_path = metadata_dir.join(RUN_REF_INDEX);
    let bytes = match files::read_nofollow_bounded(&index_path, Some(1024 * 1024)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(RunRefResolveError::io(
                "read_run_ref_index",
                RUN_REF_INDEX,
                "run reference index is unreadable",
                error,
            ));
        }
    };
    let index: BTreeMap<String, PersistedRunRef> =
        serde_json::from_slice(&bytes).map_err(|error| {
            RunRefResolveError::persisted(
                "parse_run_ref_index",
                RUN_REF_INDEX,
                ("parse", None, None),
                format!("run reference index is corrupt: {error}"),
            )
        })?;
    let mut materials = BTreeMap::new();
    for (name, _resource) in referenced {
        let Some(entry) = index.get(*name) else {
            return Err(RunRefResolveError::persisted(
                "lookup_run_ref_entry",
                RUN_REF_INDEX,
                ("missing_entry", None, None),
                format!("run reference `{name}` is missing from the persisted index"),
            ));
        };
        let object = format!("{RUN_REF_DIR}/{name}.bin");
        let path = metadata_dir.join(&object);
        let bytes = files::read_nofollow_bounded(&path, Some(entry.bytes)).map_err(|error| {
            RunRefResolveError::io(
                "read_run_ref_material",
                &object,
                &format!("run reference `{name}` bytes are unreadable"),
                error,
            )
        })?;
        let sha256 = hex::encode(sha2::Sha256::digest(&bytes));
        if sha256 != entry.sha256 || bytes.len() != entry.bytes {
            return Err(RunRefResolveError::persisted(
                "verify_run_ref_material",
                &object,
                ("revision_mismatch", None, None),
                format!("run reference `{name}` bytes do not match the persisted revision"),
            ));
        }
        materials.insert(
            (*name).to_string(),
            RunRefMaterial {
                source_run_id: entry.source_run_id.clone(),
                artifact: entry.artifact.clone(),
                sha256: entry.sha256.clone(),
                bytes,
            },
        );
    }
    Ok(Some(materials))
}

fn persist(
    metadata_dir: &Utf8Path,
    materials: &BTreeMap<String, RunRefMaterial>,
) -> Result<(), RunRefResolveError> {
    let failure = |operation, object: &str, error| {
        RunRefResolveError::io(operation, object, "failed to persist run references", error)
    };
    std::fs::create_dir_all(metadata_dir.join(RUN_REF_DIR))
        .map_err(|e| failure("create_run_ref_dir", RUN_REF_DIR, e))?;
    let mut index = BTreeMap::new();
    for (name, material) in materials {
        let object = format!("{RUN_REF_DIR}/{name}.bin");
        files::write_file_atomic(&metadata_dir.join(&object), |file| {
            file.write_all(&material.bytes)
        })
        .map_err(|e| failure("write_run_ref_material", &object, e))?;
        index.insert(
            name.clone(),
            PersistedRunRef {
                source_run_id: material.source_run_id.clone(),
                artifact: material.artifact.clone(),
                sha256: material.sha256.clone(),
                bytes: material.bytes.len(),
            },
        );
    }
    let encoded = serde_json::to_vec_pretty(&index)
        .map_err(|e| failure("encode_run_ref_index", RUN_REF_INDEX, e.into()))?;
    let target = metadata_dir.join(RUN_REF_INDEX);
    files::write_file_atomic(&target, |file| file.write_all(&encoded))
        .map_err(|e| failure("write_run_ref_index", RUN_REF_INDEX, e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use camino::Utf8Path;
    use serde_json::{Value, json};

    fn write_terminal_run(runs_dir: &Utf8Path, run_id: &str, status: &str, started_at: &str) {
        write_terminal_run_for_generator(runs_dir, run_id, "generator", status, started_at);
    }

    fn write_terminal_run_for_generator(
        runs_dir: &Utf8Path,
        run_id: &str,
        generator_id: &str,
        status: &str,
        started_at: &str,
    ) {
        let meta_dir = runs_dir.join(run_id).join("meta");
        std::fs::create_dir_all(&meta_dir).expect("run metadata directory should be created");
        let journal_path = meta_dir.join("journal.jsonl");
        let journal = engine::JournalWriter::create(&journal_path, run_id, false, None)
            .expect("test journal should be created");
        journal
            .event(
                "run_started",
                json!({
                    "generator": format!("{generator_id}@1.0.0"),
                    "generator_path": crate::DIRECT_FIXTURE.root,
                    "contract_sha256": crate::DIRECT_FIXTURE.sha256,
                    "inputs": {},
                    "resource_hashes": [],
                    "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                    "schema_version": api::JOURNAL_SCHEMA_VERSION,
                    "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
                }),
            )
            .expect("run should start");
        match status {
            "success" => journal
                .event("run_finished", json!({"status": "success"}))
                .expect("run should finish successfully"),
            "failed" => journal
                .event("run_error", json!({"error": "test failure"}))
                .expect("run should fail"),
            other => panic!("unsupported test terminal status `{other}`"),
        }
        drop(journal);

        // Use explicit, stable start times so the selector tests do not rely
        // on the host clock's timestamp precision or scheduling.
        let contents = std::fs::read_to_string(&journal_path).expect("journal should be readable");
        let mut events = contents
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).expect("journal line should parse"))
            .collect::<Vec<_>>();
        events[0]["ts"] = Value::String(started_at.to_string());
        let contents = events
            .iter()
            .map(|event| serde_json::to_string(event).expect("event should serialize"))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(journal_path, format!("{contents}\n")).expect("journal should be updated");
    }

    fn test_runs_dir(name: &str) -> (Utf8PathBuf, crate::tests::support::TempGuard) {
        let root = crate::tests::support::temp_run_dir(name);
        std::fs::create_dir_all(&root).expect("temporary root should be created");
        (root.join("runs"), crate::tests::support::TempGuard(root))
    }

    #[test]
    fn require_sha256_accepts_hex_case_and_rejects_wrong_pin() {
        let bytes = b"hello";
        let sha256 = hex::encode(sha2::Sha256::digest(bytes));
        let (runs_dir, _guard) = test_runs_dir("run-ref-require-sha256-case");
        let run_dir = runs_dir.join("producer-run");
        let meta_dir = run_dir.join("meta");
        let workspace = run_dir.join("workspace");
        std::fs::create_dir_all(&meta_dir).expect("metadata directory should be created");
        std::fs::create_dir_all(&workspace).expect("workspace should be created");
        std::fs::write(workspace.join("report.txt"), bytes).expect("artifact should be written");
        engine::write_output_manifest(
            &meta_dir,
            &model::OutputManifest {
                artifacts: vec![model::OutputArtifact {
                    path: "report.txt".into(),
                    sha256: sha256.clone(),
                    bytes: bytes.len() as u64,
                    label: "Report".into(),
                    required: true,
                    mime: Some("text/plain".into()),
                    description: String::new(),
                    preview: model::ArtifactPreview::Text,
                }],
            },
        )
        .expect("output manifest should be written");
        let source = SourceRun {
            bounds: engine::JournalLimits::default().into(),
            run_id: "producer-run".into(),
            meta_dir,
        };
        let params_for_pin = |pin: &str| {
            let resource: contract::ResourceDef = serde_json::from_value(json!({
                "type": "run_ref",
                "params": {
                    "selector": { "run_id": "producer-run" },
                    "artifact": "report.txt",
                    "max_bytes": bytes.len(),
                    "require_sha256": pin,
                }
            }))
            .expect("run_ref resource should deserialize");
            resource
                .run_ref_params("report")
                .expect("hexadecimal pin should validate")
        };

        for pin in [&sha256, &sha256.to_ascii_uppercase()] {
            let artifact = read_source_artifact(&source, &params_for_pin(pin))
                .expect("the matching digest should be accepted in either hex case");
            assert_eq!(artifact.bytes, bytes);
        }

        let mut wrong_bytes = sha256.into_bytes();
        wrong_bytes[0] = if wrong_bytes[0] == b'0' { b'1' } else { b'0' };
        let wrong_pin = String::from_utf8(wrong_bytes).expect("hex digest is ASCII");
        let error = match read_source_artifact(&source, &params_for_pin(&wrong_pin)) {
            Ok(_) => panic!("a different SHA-256 pin must be rejected"),
            Err(error) => error,
        };
        assert!(error.contains("require_sha256"), "{error}");
    }

    #[test]
    fn latest_terminal_errors_for_newer_failed_run_instead_of_falling_back() {
        let (runs_dir, _guard) = test_runs_dir("run-ref-latest-terminal-failure");
        std::fs::create_dir_all(&runs_dir).expect("runs directory should be created");
        write_terminal_run(
            &runs_dir,
            "older-success",
            "success",
            "2026-01-01T00:00:00Z",
        );
        write_terminal_run(&runs_dir, "newer-failure", "failed", "2026-01-02T00:00:00Z");

        let error = resolve_source_run(&runs_dir, &Some(("latest_terminal", "generator")))
            .expect_err("latest_terminal must reject the newest failed terminal run");
        assert!(error.contains("newer-failure"), "{error}");
        assert!(error.contains("failed"), "{error}");
        assert!(!error.contains("older-success"), "{error}");
    }

    #[test]
    fn latest_success_still_selects_older_success() {
        let (runs_dir, _guard) = test_runs_dir("run-ref-latest-success");
        std::fs::create_dir_all(&runs_dir).expect("runs directory should be created");
        write_terminal_run(
            &runs_dir,
            "older-success",
            "success",
            "2026-01-01T00:00:00Z",
        );
        write_terminal_run(&runs_dir, "newer-failure", "failed", "2026-01-02T00:00:00Z");

        let source = resolve_source_run(&runs_dir, &Some(("latest_success", "generator")))
            .expect("latest_success should select the older successful run");
        assert_eq!(source.run_id, "older-success");
    }

    #[test]
    fn latest_terminal_resolves_newest_successful_terminal_run() {
        let (runs_dir, _guard) = test_runs_dir("run-ref-latest-terminal-success");
        std::fs::create_dir_all(&runs_dir).expect("runs directory should be created");
        write_terminal_run(&runs_dir, "older-failure", "failed", "2026-01-01T00:00:00Z");
        write_terminal_run(
            &runs_dir,
            "newer-success",
            "success",
            "2026-01-02T00:00:00Z",
        );

        let source = resolve_source_run(&runs_dir, &Some(("latest_terminal", "generator")))
            .expect("latest_terminal should resolve a newest successful terminal run");
        assert_eq!(source.run_id, "newer-success");
    }
    #[test]
    fn selectors_ignore_unrelated_and_unchosen_corrupt_invalidation_records() {
        let (runs_dir, _guard) = test_runs_dir("run-ref-irrelevant-corruption");
        write_terminal_run(
            &runs_dir,
            "older-corrupt",
            "success",
            "2026-01-01T00:00:00Z",
        );
        write_terminal_run(&runs_dir, "newer-valid", "success", "2026-01-02T00:00:00Z");
        write_terminal_run_for_generator(
            &runs_dir,
            "other-generator-corrupt",
            "other",
            "success",
            "2026-01-03T00:00:00Z",
        );
        std::fs::write(runs_dir.join("older-corrupt/meta/invalidation.json"), "{").unwrap();
        std::fs::write(
            runs_dir.join("other-generator-corrupt/meta/invalidation.json"),
            "{",
        )
        .unwrap();

        for selector in [
            ("latest_success", "generator"),
            ("latest_terminal", "generator"),
        ] {
            let source = resolve_source_run(&runs_dir, &Some(selector))
                .expect("corrupt non-candidates must not shadow the selected run");
            assert_eq!(source.run_id, "newer-valid");
        }
    }

    #[tokio::test]
    async fn invalidation_selectors_refuse_or_fall_back_and_corruption_fails_closed() {
        let (runs_dir, _guard) = test_runs_dir("invalidation-run-refs");
        write_terminal_run(&runs_dir, "older", "success", "2026-01-01T00:00:00Z");
        write_terminal_run(&runs_dir, "newer", "success", "2026-01-02T00:00:00Z");
        let service = crate::tests::support::test_service(vec![], runs_dir.clone());
        service
            .invalidate_run(
                "newer",
                api::InvalidateRun {
                    reason: "incorrect data".into(),
                    actor_label: "reviewer".into(),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            resolve_source_run(&runs_dir, &Some(("latest_success", "generator")))
                .unwrap()
                .run_id,
            "older"
        );
        for selector in [("run_id", "newer"), ("latest_terminal", "generator")] {
            let error = resolve_source_run(&runs_dir, &Some(selector)).unwrap_err();
            assert!(error.contains("incorrect data"), "{error}");
        }
        // Persisted materials are deliberately independent of live source
        // eligibility, including after the source is deleted.
        let material = RunRefMaterial {
            source_run_id: "newer".into(),
            artifact: "out.txt".into(),
            bytes: b"saved".to_vec(),
            sha256: hex::encode(sha2::Sha256::digest(b"saved")),
        };
        let metadata = runs_dir.join("consumer/meta");
        let materials = BTreeMap::from([("source".into(), material)]);
        persist(&metadata, &materials).unwrap();
        let resource: contract::ResourceDef =
            serde_json::from_value(json!({"type": "run_ref"})).unwrap();
        let loaded = load_persisted(&metadata, &[("source", &resource)])
            .unwrap()
            .unwrap();
        assert_eq!(loaded["source"].bytes, b"saved");
        assert_eq!(loaded["source"].source_run_id, "newer");
        // Corrupt sidecars may not silently turn into absence or fallback.
        std::fs::write(runs_dir.join("newer/meta/invalidation.json"), "{").unwrap();
        for selector in [
            ("run_id", "newer"),
            ("latest_success", "generator"),
            ("latest_terminal", "generator"),
        ] {
            assert!(resolve_source_run(&runs_dir, &Some(selector)).is_err());
        }
        std::fs::remove_dir_all(runs_dir.join("newer")).expect("source run should be removed");
        let loaded = load_persisted(&metadata, &[("source", &resource)])
            .unwrap()
            .expect("consumer copy should survive source-run removal");
        assert_eq!(loaded["source"].bytes, b"saved");
    }

    #[test]
    fn persisted_failures_identify_only_safe_files_and_typed_causes() {
        let (dir, _guard) = test_runs_dir("run-ref-diagnostics");
        let index = dir.join(RUN_REF_INDEX);
        std::fs::create_dir_all(&index).unwrap();
        let write = persist(&dir, &BTreeMap::new()).unwrap_err().failure;
        assert_eq!(write.operation, "write_run_ref_index");
        assert_eq!(&*write.object, RUN_REF_INDEX);
        assert_eq!(write.fields.0, "io");
        std::fs::remove_dir(&index).unwrap();

        let resource = serde_json::from_value(json!({"type": "run_ref"})).unwrap();
        let failure = |name: &str| {
            load_persisted(&dir, &[(name, &resource)])
                .unwrap_err()
                .failure
        };
        for (text, cause) in [(r#"{"PARSER_MARKER":1}"#, "parse"), ("{}", "missing_entry")] {
            std::fs::write(&index, text).unwrap();
            let error = failure("source");
            assert_eq!(&*error.object, RUN_REF_INDEX);
            assert_eq!(error.fields, (cause, None, None));
        }
        for name in ["first", "second", "password=PRIVATE_MARKER"] {
            let entry = json!({"source_run_id":"id","artifact":"file","sha256":"wrong","bytes":1});
            std::fs::write(&index, json!({(name): entry}).to_string()).unwrap();
            let object = format!("run-refs/{name}.bin");
            let path = dir.join(&object);
            let io = std::fs::read(&path).unwrap_err();
            let error = failure(name);
            assert_eq!(error.operation, "read_run_ref_material");
            assert_eq!(error.fields, ("io", Some(io.kind()), io.raw_os_error()));
            assert!(!error.object.contains("PRIVATE_MARKER"));
            if !name.contains('=') {
                assert_eq!(&*error.object, object);
            }
            std::fs::write(path, "x").unwrap();
            let mismatch = failure(name);
            assert_eq!(mismatch.object, error.object);
            assert_eq!(mismatch.fields, ("revision_mismatch", None, None));
        }
    }

    #[test]
    fn run_reference_context_keeps_only_bounded_selector_tokens() {
        let context = run_reference_context("prev", &Some(("latest_success", "no-such-generator")))
            .expect("safe selector context should be available");
        assert_eq!(context.resource, "prev");
        assert_eq!(
            context.selector_kind,
            api::RunReferenceSelectorKind::LatestSuccess
        );
        assert_eq!(context.selector_value, "no-such-generator");

        for (resource, selector) in [
            ("bad/resource", "safe"),
            ("prev", "bad/selector value!"),
            ("prev", &"a".repeat(129)),
        ] {
            assert!(
                run_reference_context(resource, &Some(("run_id", selector))).is_none(),
                "unsafe context must be omitted: {resource:?}, {selector:?}"
            );
        }
        assert!(run_reference_context("prev", &Some(("unknown", "safe"))).is_none());
        assert!(run_reference_context("prev", &None).is_none());
    }
}
