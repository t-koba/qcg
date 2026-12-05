use super::*;
use crate::{
    collect_outputs, read_output_manifest, read_output_manifest_file, write_output_manifest,
};

#[test]
fn collection_policy_defaults_and_ceilings() {
    // Install the process-wide policy only in an isolated copy of this test.
    const CHILD: &str = "QCG_TEST_COLLECTION_POLICY_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let module = module_path!().split_once("::").unwrap().1;
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("{module}::collection_policy_defaults_and_ceilings"),
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let root = temp_run_dir("collection-policy");
    let _guard = TempGuard(root.clone());
    std::fs::create_dir_all(&root).unwrap();
    let source = "[generator]\nid = 'limits'\nname = 'Limits'\nversion = '0.1.0'\n";
    let path = root.join(contract::MANIFEST_FILE);
    std::fs::write(&path, source).unwrap();
    let original = Contract::load(&root).unwrap();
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
    assert!(inputs.resolve_inputs(values.clone()).is_ok());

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
        let outputs = collect_outputs(
            &workspace,
            &manifest,
            &contract::ValueBag::default(),
            &crate::TemplateService,
        )
        .unwrap();
        let accounting = || Arc::new(std::sync::Mutex::new(CheckpointAccounting::default()));
        let pins = pin_files(
            &workspace,
            &metadata,
            &files,
            &manifest.runtime,
            &accounting(),
        )
        .unwrap();
        let mut state = RunState::default();
        state.latest_file_pins.extend(
            pins.into_iter()
                .map(|pin| (pin.path.into_string(), pin.sha256)),
        );
        write_output_manifest(&metadata, &outputs).unwrap();
        cases.push((
            workspace,
            metadata,
            files,
            manifest,
            outputs,
            JournalReplay::from_state(state),
            error,
            replay_error,
        ));
    }

    let settings = llm::ProvidersFile::parse(deployment)
        .unwrap()
        .operational_limits
        .unwrap();
    policy::set_deployment_operational_limits(settings).unwrap();
    let inherited = Contract::load(&root).unwrap();
    assert_eq!(inherited.sha256, original.sha256);
    assert_eq!(
        toml::to_string(&inherited.manifest.runtime).unwrap(),
        raw_runtime
    );

    for (key, max) in [
        ("file_count_limit", 3),
        ("output_file_limit_bytes", 1024),
        ("output_total_limit_bytes", 1200),
        ("output_artifact_limit", 2),
    ] {
        for value in [max - 1, max, max + 1] {
            std::fs::write(&path, format!("{source}\n[runtime]\n{key} = {value}\n")).unwrap();
            let result = Contract::load(&root);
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
    assert_refused(inputs.resolve_inputs(values.clone()), "input file count 4");
    let mut inputs = inputs;
    inputs.runtime.file_count_limit = Some(2);
    values.remove("four");
    assert_refused(inputs.resolve_inputs(values), "input file count 3");

    for (workspace, metadata, paths, manifest, outputs, replay, error, replay_error) in cases {
        let accounting = || Arc::new(std::sync::Mutex::new(CheckpointAccounting::default()));
        let collected = collect_outputs(
            &workspace,
            &manifest,
            &contract::ValueBag::default(),
            &crate::TemplateService,
        );
        let pinned = pin_files(
            &workspace,
            &metadata,
            &paths,
            &manifest.runtime,
            &accounting(),
        );
        let verified = replay.verify_files(&workspace, &metadata, &manifest.runtime, &accounting());
        let read = read_output_manifest(&metadata);
        let file = std::fs::File::open(metadata.join("outputs.json")).unwrap();
        let capped_read = read_output_manifest_file(file, Some(4096));
        let written = write_output_manifest(&metadata, &outputs);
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
                "{source}\n[[outputs.extras]]\nglob = '*.txt'\nlabel = 'Text'\n"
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
                read_output_manifest(&metadata),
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
