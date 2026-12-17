use super::*;
use crate::{
    OutputLimits, collect_outputs, read_output_manifest_file_with_bounds,
    read_output_manifest_with_bounds, write_output_manifest_with_bounds,
};

#[test]
fn collection_policy_defaults_and_ceilings() {
    let root = temp_run_dir("collection-policy");
    let _guard = TempGuard(root.clone());
    std::fs::create_dir_all(&root).unwrap();
    let source = "[generator]\nid = 'limits'\nname = 'Limits'\nversion = '0.1.0'\n";
    let path = root.join(contract::MANIFEST_FILE);
    std::fs::write(&path, source).unwrap();
    let defaults = policy::OperationalLimits::default();
    let original = Contract::load_with_operational_limits(&root, &defaults).unwrap();
    let raw_runtime = toml::to_string(&original.manifest.runtime).unwrap();
    let deployment = "[operational_limits]\nfile_count_limit = 3\noutput_file_limit_bytes = 1024\noutput_total_limit_bytes = 1200\noutput_artifact_limit = 2\n";

    let mut input_source = format!("{source}\n[[inputs.stages]]\nid = 'files'\n");
    let file = serde_json::to_value(model::FileValue::from_text("a.txt", "a").unwrap()).unwrap();
    let mut values = BTreeMap::new();
    for id in ["one", "two", "three", "four"] {
        input_source.push_str(&format!(
            "\n[[inputs.stages.fields]]\nid = '{id}'\nlabel = '{id}'\ntype = 'file'\n"
        ));
        values.insert(id.into(), file.clone());
    }
    let inputs: Manifest = toml::from_str(&input_source).unwrap();
    assert!(
        inputs
            .resolve_inputs_with_operational_limits(values.clone(), &defaults)
            .is_ok()
    );

    let mut cases = Vec::new();
    for (name, sizes, error, replay_error) in [
        (
            "file",
            &[1025][..],
            Some("exceeds 1024 bytes"),
            Some("per-blob verification bound of 1024 bytes"),
        ),
        (
            "total",
            &[601, 600][..],
            Some("output bytes exceed 1200"),
            Some("remaining aggregate output allowance"),
        ),
        (
            "count",
            &[1, 1, 1][..],
            Some("output artifact count exceeds 2"),
            Some("output artifact count exceeds 2"),
        ),
        ("fits", &[1024, 176][..], None, None),
    ] {
        let workspace = root.join(name);
        let metadata = root.join(format!("{name}-meta"));
        std::fs::create_dir_all(&workspace).unwrap();
        let mut case_source = source.to_owned();
        let files = sizes
            .iter()
            .enumerate()
            .map(|(index, &size)| {
                let name = format!("{index}.txt");
                case_source.push_str(&format!(
                    "\n[[outputs.extras]]\nglob = '{name}'\nlabel = '{name}'\n"
                ));
                let path = workspace.join(name);
                std::fs::write(&path, vec![b'x'; size]).unwrap();
                path
            })
            .collect::<Vec<_>>();
        let manifest: Manifest = toml::from_str(&case_source).unwrap();
        let unbounded = OutputLimits::from_runtime(&contract::RuntimeLimits::default()).unwrap();
        let outputs = collect_outputs(
            &workspace,
            &manifest,
            &contract::ValueBag::default(),
            &crate::TemplateService,
        )
        .unwrap();
        let accounting = || Arc::new(std::sync::Mutex::new(CheckpointAccounting::default()));
        let pins = pin_files(&workspace, &metadata, &files, unbounded, &accounting()).unwrap();
        let mut state = RunState::default();
        state.latest_file_pins.extend(
            pins.into_iter()
                .map(|pin| (pin.path.into_string(), pin.sha256)),
        );
        write_output_manifest_with_bounds(&metadata, &outputs, unbounded).unwrap();
        let mut verification_manifest = manifest;
        verification_manifest.runtime.file_count_limit = Some(3);
        verification_manifest.runtime.output_file_limit_bytes = Some(1024);
        verification_manifest.runtime.output_total_limit_bytes = Some(1200);
        verification_manifest.runtime.output_artifact_limit = Some(2);
        let limits = OutputLimits::from_runtime(&verification_manifest.runtime).unwrap();
        cases.push((
            workspace,
            metadata,
            files,
            verification_manifest,
            outputs,
            JournalReplay::from_state(state),
            error,
            replay_error,
            limits,
        ));
    }

    let settings = llm::ProvidersFile::parse(deployment)
        .unwrap()
        .operational_limits
        .unwrap();
    let inherited = Contract::load_with_operational_limits(&root, &settings).unwrap();
    assert_eq!(inherited.sha256, original.sha256);
    assert_eq!(
        toml::to_string(&inherited.manifest.runtime).unwrap(),
        raw_runtime
    );
    assert_eq!(inherited.operational_limits, settings);

    for (key, max) in [
        ("file_count_limit", 3),
        ("output_file_limit_bytes", 1024),
        ("output_total_limit_bytes", 1200),
        ("output_artifact_limit", 2),
    ] {
        for value in [max - 1, max, max + 1] {
            std::fs::write(&path, format!("{source}\n[runtime]\n{key} = {value}\n")).unwrap();
            assert_eq!(
                Contract::load_pinned_with_operational_limits(&root, &settings).is_ok(),
                key != "file_count_limit" || value <= max
            );
            let result = Contract::load_with_operational_limits(&root, &settings);
            if value <= max {
                assert!(result.is_ok(), "{key}={value}: {result:?}");
            } else {
                let message = result.unwrap_err().to_string();
                assert!(
                    message.contains(&format!("operational_limits.{key} ({max})")),
                    "{message}"
                );
            }
        }
    }

    // Distinct contracts carry distinct explicit policies without bleeding:
    // the same manifest succeeds under the loose policy and fails under a
    // tightened policy passed to a separate load.
    let tighter = policy::OperationalLimits {
        file_count_limit: Some(1),
        ..settings
    };
    std::fs::write(
        &path,
        format!("{source}\n[runtime]\nfile_count_limit = 2\n"),
    )
    .unwrap();
    let loose_contract = Contract::load_with_operational_limits(&root, &settings).unwrap();
    assert_eq!(loose_contract.operational_limits, settings);
    let error = Contract::load_with_operational_limits(&root, &tighter)
        .expect_err("a tightened explicit policy must refuse the same manifest");
    assert!(
        error
            .to_string()
            .contains("operational_limits.file_count_limit (1)"),
        "{error}"
    );
    assert_eq!(loose_contract.operational_limits, settings);

    let mut inputs = inputs;
    inputs.runtime.file_count_limit = Some(3);
    assert_refused(
        inputs.resolve_inputs_with_operational_limits(values.clone(), &settings),
        "input file count 4",
    );
    inputs.runtime.file_count_limit = Some(2);
    values.remove("four");
    assert_refused(
        inputs.resolve_inputs_with_operational_limits(values, &settings),
        "input file count 3",
    );

    for (workspace, metadata, paths, manifest, outputs, replay, error, replay_error, limits) in
        cases
    {
        let accounting = || Arc::new(std::sync::Mutex::new(CheckpointAccounting::default()));
        let collected = collect_outputs(
            &workspace,
            &manifest,
            &contract::ValueBag::default(),
            &crate::TemplateService,
        );
        let pinned = pin_files(&workspace, &metadata, &paths, limits, &accounting());
        let verified = replay.verify_files(&workspace, &metadata, limits, &accounting());
        let read = read_output_manifest_with_bounds(&metadata, limits);
        let file = std::fs::File::open(metadata.join("outputs.json")).unwrap();
        let capped_read = read_output_manifest_file_with_bounds(file, limits, Some(4096));
        let written = write_output_manifest_with_bounds(&metadata, &outputs, limits);
        if let Some(error) = error {
            assert_refused(collected, error);
            assert_refused(pinned, error);
            assert_refused(
                verified,
                replay_error.expect("failing cases have replay errors"),
            );
            assert_refused(read, error);
            assert_refused(capped_read, error);
            assert_refused(written, error);
        } else {
            assert_eq!(collected.unwrap().artifacts.len(), 2);
            assert_eq!(pinned.unwrap().len(), 2);
            assert_eq!(verified.unwrap().len(), 2);
            assert_eq!(read.unwrap().artifacts.len(), 2);
            assert_eq!(capped_read.unwrap().artifacts.len(), 2);
            written.unwrap();
            let extras: Manifest = toml::from_str(&format!(
                "{source}\n[runtime]\nfile_count_limit = 3\noutput_file_limit_bytes = 1024\noutput_total_limit_bytes = 1200\noutput_artifact_limit = 2\n[[outputs.extras]]\nglob = '*.txt'\nlabel = 'Text'\n"
            ))
            .unwrap();
            let scan = || {
                collect_outputs(
                    &workspace,
                    &extras,
                    &contract::ValueBag::default(),
                    &crate::TemplateService,
                )
            };
            assert_eq!(scan().unwrap().artifacts.len(), 2);
            std::fs::write(workspace.join("ignored.bin"), b"unused").unwrap();
            assert_refused(scan(), "artifact scan contains more than 3 entries");
            let mut json = serde_json::to_vec(&outputs).unwrap();
            json.resize(1025, b' ');
            std::fs::write(metadata.join("outputs.json"), json).unwrap();
            assert_refused(
                read_output_manifest_with_bounds(&metadata, limits),
                "outputs.json exceeds 1024 bytes",
            );
        }
    }
}

fn assert_refused<T: std::fmt::Debug>(result: Result<T, impl std::fmt::Display>, expected: &str) {
    let message = result.unwrap_err().to_string();
    assert!(
        message.contains(expected),
        "expected {expected:?}; got {message:?}"
    );
}

struct WriteBoundedArtifact;

#[async_trait::async_trait]
impl crate::StepExecutor for WriteBoundedArtifact {
    fn type_id(&self) -> &'static str {
        "test.write_bounded_artifact"
    }

    async fn execute(
        &self,
        context: &mut crate::StepContext<'_>,
        node: &contract::NodeDef,
    ) -> Result<crate::StepOutcome, crate::StepError> {
        let path = context
            .run
            .fs
            .resolve_write("artifact.bin")
            .map_err(|error| crate::StepError::from_gateway(&node.id, error))?;
        context
            .run
            .fs
            .write_file_atomic(&path, &vec![b'x'; 600])
            .await
            .map_err(|error| crate::StepError::from_gateway(&node.id, error))?;
        Ok(crate::StepOutcome::Success {
            output: None,
            files: vec![path],
        })
    }
}

#[test]
fn distinct_contract_policies_apply_independently_in_one_process() {
    let root = temp_run_dir("distinct-contract-policies");
    let _guard = TempGuard(root.clone());
    let dir = root.join("generator");
    std::fs::create_dir_all(&dir).unwrap();
    let source = r#"
[generator]
id = "independent"
name = "Independent"
version = "0.1.0"

[[inputs.stages]]
id = "files"

[[inputs.stages.fields]]
id = "one"
label = "one"
type = "file"

[[inputs.stages.fields]]
id = "two"
label = "two"
type = "file"

[[outputs.extras]]
glob = "out.txt"
label = "Out"
"#;
    std::fs::write(dir.join(contract::MANIFEST_FILE), source).unwrap();
    let loose_policy = policy::OperationalLimits {
        file_count_limit: Some(2),
        output_file_limit_bytes: Some(200),
        output_total_limit_bytes: Some(300),
        output_artifact_limit: Some(2),
        ..policy::OperationalLimits::default()
    };
    let tight_policy = policy::OperationalLimits {
        file_count_limit: Some(1),
        output_file_limit_bytes: Some(100),
        output_total_limit_bytes: Some(150),
        output_artifact_limit: Some(1),
        ..policy::OperationalLimits::default()
    };
    let loose = Contract::load_with_operational_limits(&dir, &loose_policy).unwrap();
    let tight = Contract::load_with_operational_limits(&dir, &tight_policy).unwrap();

    let file = serde_json::to_value(model::FileValue::from_text("a.txt", "a").unwrap()).unwrap();
    let two_files = BTreeMap::from([("one".to_string(), file.clone()), ("two".to_string(), file)]);
    assert!(
        loose
            .manifest
            .resolve_inputs_with_operational_limits(two_files.clone(), &loose.operational_limits)
            .is_ok()
    );
    assert_refused(
        tight
            .manifest
            .resolve_inputs_with_operational_limits(two_files, &tight.operational_limits),
        "input file count 2 exceeds runtime.file_count_limit 1",
    );

    let loose_bounds = crate::RunReadBounds::from_manifest_with_operational_limits(
        &loose.manifest,
        &loose.operational_limits,
    )
    .unwrap();
    let tight_bounds = crate::RunReadBounds::from_manifest_with_operational_limits(
        &tight.manifest,
        &tight.operational_limits,
    )
    .unwrap();
    assert_eq!(loose_bounds.output.file_bytes, Some(200));
    assert_eq!(tight_bounds.output.file_bytes, Some(100));

    let workspace = root.join("workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("out.txt"), vec![b'x'; 150]).unwrap();
    let vars = contract::ValueBag::default();
    let collected = crate::collect_outputs_with_limits(
        &workspace,
        &loose.manifest,
        &vars,
        &crate::TemplateService,
        loose_bounds.output,
    );
    assert!(collected.is_ok());
    assert_refused(
        crate::collect_outputs_with_limits(
            &workspace,
            &tight.manifest,
            &vars,
            &crate::TemplateService,
            tight_bounds.output,
        ),
        "artifact file exceeds 100 bytes",
    );
    assert_eq!(loose.operational_limits, loose_policy);
    assert_eq!(tight.operational_limits, tight_policy);
}

#[tokio::test]
async fn execution_uses_captured_journal_and_output_bounds() {
    async fn execute(
        name: &str,
        source_journal_bytes: usize,
        source_output_bytes: usize,
        current_journal_bytes: usize,
        current_output_bytes: usize,
    ) -> Result<
        (
            model::OutputManifest,
            camino::Utf8PathBuf,
            crate::RunReadBounds,
            TempGuard,
        ),
        crate::EngineError,
    > {
        let root = temp_run_dir(name);
        let guard = TempGuard(root.clone());
        std::fs::create_dir_all(&root).unwrap();
        let manifest: contract::Manifest = toml::from_str(&format!(
            r#"
[generator]
id = "captured-bounds"
name = "Captured bounds"
version = "0.1.0"
[runtime]
journal_event_limit_bytes = {source_journal_bytes}
output_file_limit_bytes = {source_output_bytes}
output_total_limit_bytes = 4096
output_artifact_limit = 2
[[flow]]
id = "write"
type = "test.write_bounded_artifact"
artifact = {{ label = "output" }}
params = {{ output_file = "artifact.bin" }}
"#
        ))
        .unwrap();
        let mut manifest = manifest;
        manifest.permissions.fs_write.push("workspace".into());
        let mut contract = test_contract(&root, manifest);
        let bounds = crate::RunReadBounds::from_manifest_with_operational_limits(
            &contract.manifest,
            &contract.operational_limits,
        )
        .unwrap();
        contract.manifest.runtime.journal_event_limit_bytes = Some(current_journal_bytes);
        contract.manifest.runtime.output_file_limit_bytes = Some(current_output_bytes);
        let workspace = root.join("workspace");
        let metadata = root.join("meta");
        let mut registry = crate::StepRegistry::new();
        registry.register(WriteBoundedArtifact);
        let result = crate::Engine::new(registry)
            .run_with_id_and_bounds(
                format!("{name}-run"),
                metadata.clone(),
                contract,
                std::collections::BTreeMap::new(),
                bounds,
                run_options(workspace),
            )
            .await;
        match result {
            Ok(outputs) => Ok((outputs, metadata, bounds, guard)),
            Err(error) => Err(error),
        }
    }

    // A lower current ceiling cannot prevent a fork/resume from writing data
    // within the immutable bounds recorded at its admission.
    let (outputs, metadata, bounds, _guard) =
        execute("captured-bounds-lower", 4096, 2048, 128, 128)
            .await
            .expect("execution should retain admitted journal and output bounds");
    assert_eq!(outputs.artifacts.len(), 1);
    assert_eq!(outputs.artifacts[0].bytes, 600);
    assert_eq!(
        read_output_manifest_with_bounds(&metadata, bounds.output)
            .unwrap()
            .artifacts[0]
            .bytes,
        600
    );
    assert!(
        crate::read_journal_values(&metadata.join("journal.jsonl"), bounds.journal)
            .unwrap()
            .events
            .len()
            > 1
    );

    // A higher current ceiling cannot enlarge either the journal writer or
    // the output collector beyond the saved admission bounds.
    let error = execute("captured-bounds-journal-high", 128, 2048, 4096, 2048)
        .await
        .err()
        .expect("current journal limit must not replace the captured bound");
    assert!(error.to_string().contains("128 bytes"), "{error}");

    let error = execute("captured-bounds-output-high", 4096, 128, 8192, 2048)
        .await
        .err()
        .expect("current output limit must not replace the captured bound");
    assert!(error.to_string().contains("128 bytes"), "{error}");
}
