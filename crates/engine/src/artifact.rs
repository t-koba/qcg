mod collect;
mod manifest;
mod resolve;

pub use collect::*;
pub use manifest::*;
pub use resolve::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn artifact_templates_record_node_and_output_scope_dependencies() {
        let root = temp_workspace().join(format!("read-trace-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("node.txt"), "node").unwrap();
        std::fs::write(root.join("extra.txt"), "extra").unwrap();
        let mut manifest: contract::Manifest = toml::from_str(
            r#"
[generator]
id = "trace"
name = "Trace"
version = "0.1.0"
[[flow]]
id = "render"
type = "render"
artifact = { label = "node" }
params = { template = "source.j2", output_file = "{{ inputs.file }}" }
[[outputs.extras]]
glob = "{{ inputs.extra }}"
label = "extra"
required = true
"#,
        )
        .unwrap();
        let vars = contract::ValueBag::with_inputs(std::collections::BTreeMap::from([
            ("file".into(), serde_json::json!("node.txt")),
            ("extra".into(), serde_json::json!("extra.txt")),
        ]));
        let outputs = collect_outputs(&root, &manifest, &vars, &crate::TemplateService).unwrap();
        assert_eq!(outputs.artifacts.len(), 2);
        assert_eq!(
            outputs
                .artifacts
                .iter()
                .map(|artifact| artifact.path.as_str())
                .collect::<Vec<_>>(),
            ["extra.txt", "node.txt"]
        );
        let trace = vars.read_trace();
        for (owner, field) in [("render", "file"), ("@outputs", "extra")] {
            let owner = contract::ReadOwner::Node(owner.into());
            assert!(trace.complete_for(&owner));
            assert!(
                trace
                    .reads
                    .iter()
                    .any(|r| r.owner == owner && r.path == ["inputs", field])
            );
        }
        assert!(!trace.owners.contains(&contract::ReadOwner::Unscoped));

        manifest.runtime.output_artifact_limit = Some(1);
        let error = collect_outputs(&root, &manifest, &vars, &crate::TemplateService)
            .expect_err("a third unique collected path must exceed the configured limit");
        assert!(
            error
                .to_string()
                .contains("output artifact count exceeds 1")
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn glob_replacement_reuses_the_exact_artifacts_byte_allowance() {
        let root = temp_workspace().join(format!("replacement-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("z.txt"), b"123").unwrap();
        std::fs::write(root.join("a.txt"), b"12").unwrap();
        let manifest: contract::Manifest = toml::from_str(
            r#"
[generator]
id = "replacement"
name = "Replacement"
version = "0.1.0"
[runtime]
output_total_limit_bytes = 5
output_artifact_limit = 2
[[flow]]
id = "render"
type = "render"
artifact = { label = "node" }
params = { template = "source.j2", output_file = "z.txt" }
[[outputs.extras]]
glob = "*.txt"
label = "extra"
"#,
        )
        .unwrap();
        let collect = || {
            collect_outputs(
                &root,
                &manifest,
                &contract::ValueBag::default(),
                &crate::TemplateService,
            )
        };

        let outputs = collect().unwrap();
        assert_eq!(
            outputs
                .artifacts
                .iter()
                .map(|a| (a.path.as_str(), a.bytes, a.label.as_str()))
                .collect::<Vec<_>>(),
            [("a.txt", 2, "extra"), ("z.txt", 3, "extra")]
        );

        std::fs::write(root.join("a.txt"), b"123").unwrap();
        assert_eq!(collect().unwrap_err().to_string(), "output bytes exceed 5");
        std::fs::remove_dir_all(root).unwrap();
    }

    fn collision_manifest(paths: &[&str]) -> OutputManifest {
        serde_json::from_value(serde_json::json!({"artifacts": paths.iter().map(|p|
            serde_json::json!({"path": p, "sha256": "unused", "bytes": 1, "label": p,
                "required": true})).collect::<Vec<_>>()}))
        .unwrap()
    }

    #[test]
    fn output_manifest_path_sets_validate_on_write_and_both_reads() {
        let root = temp_workspace().join(format!("path-sets-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&root).unwrap();
        for pair in [
            ["Report.md", "report.md"],
            ["Maße", "MASSE"],
            ["é", "e\u{301}"],
            ["A", "a/x"],
            ["A/x", "a/y"],
        ] {
            let manifest = collision_manifest(&pair);
            std::fs::write(root.join("outputs.json"), b"unchanged").unwrap();
            assert!(write_output_manifest(&root, &manifest).is_err());
            assert_eq!(
                std::fs::read(root.join("outputs.json")).unwrap(),
                b"unchanged"
            );
            std::fs::write(
                root.join("outputs.json"),
                serde_json::to_vec(&manifest).unwrap(),
            )
            .unwrap();
            assert!(read_output_manifest(&root).is_err());
            assert!(
                read_output_manifest_with_limits(
                    &root,
                    &RuntimeLimits {
                        output_file_limit_bytes: Some(4096),
                        ..RuntimeLimits::default()
                    },
                    &policy::OperationalLimits::default(),
                )
                .is_err()
            );
        }
        let manifest = collision_manifest(&["A/x", "A/y", "é", "e"]);
        write_output_manifest(&root, &manifest).unwrap();
        let loaded = read_output_manifest(&root).unwrap();
        assert_eq!(
            loaded
                .artifacts
                .iter()
                .map(|a| a.path.as_str())
                .collect::<Vec<_>>(),
            ["A/x", "A/y", "é", "e"]
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    use camino::Utf8PathBuf;
    use contract::RuntimeLimits;
    use model::{OutputArtifact, OutputManifest};

    fn temp_workspace() -> Utf8PathBuf {
        Utf8PathBuf::from_path_buf(std::env::temp_dir().join("artifact-test"))
            .expect("temporary directory path must be utf-8")
    }

    #[test]
    fn resolve_artifact_path_rejects_escape() {
        let workspace = temp_workspace();
        assert!(resolve_artifact_path(&workspace, "../secret").is_err());
        assert!(resolve_artifact_path(&workspace, "/tmp/secret").is_err());
    }

    #[test]
    fn artifact_open_rejects_trailing_and_empty_components() {
        let workspace = temp_workspace().join(format!("artifact-open-{}", uuid::Uuid::now_v7()));
        let _ = std::fs::remove_dir_all(&workspace);
        std::fs::create_dir_all(workspace.join("reports")).expect("workspace");
        std::fs::write(workspace.join("reports/result.txt"), b"ok").expect("artifact");

        let control = crate::gateway::open_artifact_file(&workspace, "reports/result.txt")
            .expect("a canonical artifact path must open in the production path");
        assert!(
            control.metadata().expect("control metadata").is_file(),
            "the control must be a regular file"
        );
        drop(control);

        for path in [
            "reports/",
            "reports//result.txt",
            "reports/./result.txt",
            "/absolute/",
        ] {
            let error = crate::gateway::open_artifact_file(&workspace, path)
                .expect_err("malformed artifact path must be refused by the production open");
            assert_eq!(
                error.kind(),
                std::io::ErrorKind::PermissionDenied,
                "`{path}` must fail path validation, not lookup or file type: {error}"
            );
        }
        let _ = std::fs::remove_dir_all(&workspace);
    }

    #[test]
    fn artifact_glob_distinguishes_segment_and_recursive_wildcards() {
        assert!(glob_matches(b"reports/*.json", b"reports/one.json").unwrap());
        assert!(!glob_matches(b"reports/*.json", b"reports/archive/one.json").unwrap());
        assert!(glob_matches(b"reports/**/*.json", b"reports/archive/one.json").unwrap());
        assert!(glob_matches(b"reports/?.json", b"reports/a.json").unwrap());
        assert!(!glob_matches(b"reports/?.json", b"reports/ab.json").unwrap());
    }

    #[test]
    fn artifact_glob_rejects_oversized_patterns_and_state_spaces() {
        let oversized_pattern = vec![b'a'; MAX_ARTIFACT_GLOB_BYTES + 1];
        let workspace = temp_workspace();
        let error = matching_files(
            &workspace,
            std::str::from_utf8(&oversized_pattern).expect("ASCII pattern"),
            Some(1),
            Some(1),
        )
        .expect_err("oversized artifact glob must fail before scanning");
        assert!(
            error.to_string().contains("artifact glob exceeds"),
            "{error}"
        );

        let pattern = vec![b'?'; 2_048];
        let path = vec![b'a'; 2_048];
        let error = glob_matches(&pattern, &path)
            .expect_err("oversized artifact glob state space must fail before allocation");
        assert!(
            error.to_string().contains("glob matching exceeds"),
            "{error}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn resolve_artifact_path_rejects_symlink_escape() {
        let workspace = temp_workspace().join(format!("symlink-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&workspace).expect("workspace should be created");
        let outside = workspace
            .parent()
            .expect("workspace should have a parent")
            .join("outside-artifact.txt");
        std::fs::write(&outside, "outside").expect("outside file should be written");
        std::os::unix::fs::symlink(&outside, workspace.join("escaped.txt"))
            .expect("symlink should be created");
        let error = resolve_artifact_path(&workspace, "escaped.txt")
            .expect_err("symlink escape must be rejected");
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    }

    #[test]
    fn output_manifest_round_trips() {
        let workspace = temp_workspace();
        std::fs::create_dir_all(&workspace).unwrap();
        let manifest = OutputManifest {
            artifacts: vec![OutputArtifact {
                path: "done.txt".into(),
                sha256: "abc".into(),
                bytes: 3,
                label: "Done".into(),
                required: true,
                mime: Some("text/plain".into()),
                description: "Generated text".into(),
                preview: model::ArtifactPreview::Text,
            }],
        };
        write_output_manifest(&workspace, &manifest).unwrap();
        let loaded = read_output_manifest(&workspace).unwrap();
        assert_eq!(loaded.artifacts[0].path, "done.txt");
        assert_eq!(loaded.artifacts[0].mime.as_deref(), Some("text/plain"));
    }

    #[test]
    fn output_manifest_reads_preserve_artifact_limits() {
        let workspace = temp_workspace().join(format!("read-limits-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&workspace).unwrap();
        let two = collision_manifest(&["one", "two"]);
        std::fs::write(
            workspace.join("outputs.json"),
            serde_json::to_vec(&two).unwrap(),
        )
        .unwrap();
        let error = read_output_manifest_with_limits(
            &workspace,
            &RuntimeLimits {
                output_artifact_limit: Some(1),
                ..RuntimeLimits::default()
            },
            &policy::OperationalLimits::default(),
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("output artifact count exceeds 1")
        );
        let error = read_output_manifest_with_limits(
            &workspace,
            &RuntimeLimits {
                output_total_limit_bytes: Some(1),
                ..RuntimeLimits::default()
            },
            &policy::OperationalLimits::default(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("output bytes exceed 1"));

        let large = OutputManifest {
            artifacts: vec![OutputArtifact {
                path: "large.bin".into(),
                sha256: "unused".into(),
                bytes: 1025,
                label: "Large".into(),
                required: true,
                mime: None,
                description: String::new(),
                preview: model::ArtifactPreview::None,
            }],
        };
        std::fs::write(
            workspace.join("outputs.json"),
            serde_json::to_vec(&large).unwrap(),
        )
        .unwrap();
        let error = read_output_manifest_with_limits(
            &workspace,
            &RuntimeLimits {
                output_file_limit_bytes: Some(1024),
                ..RuntimeLimits::default()
            },
            &policy::OperationalLimits::default(),
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("output artifact `large.bin` exceeds 1024 bytes")
        );
        std::fs::remove_dir_all(workspace).unwrap();
    }

    #[test]
    fn output_manifest_limits_reject_oversized_artifacts_before_writing() {
        let workspace = temp_workspace().join(format!("limits-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&workspace).expect("workspace should be created");
        let manifest = OutputManifest {
            artifacts: vec![OutputArtifact {
                path: "large.bin".into(),
                sha256: "abc".into(),
                bytes: 3,
                label: "Large".into(),
                required: true,
                mime: None,
                description: String::new(),
                preview: model::ArtifactPreview::None,
            }],
        };
        let runtime = RuntimeLimits {
            output_file_limit_bytes: Some(2),
            ..RuntimeLimits::default()
        };
        let error = write_output_manifest_with_limits(
            &workspace,
            &manifest,
            &runtime,
            &policy::OperationalLimits::default(),
        )
        .expect_err("oversized output artifact must be rejected");
        assert!(error.to_string().contains("output artifact `large.bin`"));
        assert!(!workspace.join("outputs.json").exists());
    }
}
