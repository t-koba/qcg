use std::process::Command;

struct Fixture(std::path::PathBuf);

impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("qcg-run-plan-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(root.join("generator")).unwrap();
        std::fs::write(
            root.join("generator/qcg.toml"),
            r#"[generator]
id = "plan-check"
name = "Plan Check"
version = "1.0.0"
[[inputs.stages]]
id = "basic"
[[inputs.stages.fields]]
id = "name"
type = "string"
required = false
[permissions]
fs_read = []
fs_write = ["workspace"]
network = []
network_deny_private_ips = true
side_effects = "none"
side_effects_scope = "content"
[[permissions.commands]]
bin = "echo"
args = ["planned"]
purpose = "report the command policy in a plan"
isolation = "trusted_host"
[permissions.containers]
enabled = false
[[flow]]
id = "write"
type = "write"
[flow.params]
content = "must not be written by a plan"
output_file = "sentinel.txt"
"#,
        )
        .unwrap();
        Self(root)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn run_plan_forecasts_without_creating_run_or_output_files() {
    let fixture = Fixture::new();
    let output = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .current_dir(&fixture.0)
        .args([
            "run",
            "generator",
            "--output",
            "out",
            "--plan",
            "--diff",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let plan: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(plan["steps"][0]["id"], "write");
    assert_eq!(
        plan["steps"][0]["forecast"]["writes"],
        serde_json::json!(["sentinel.txt"])
    );
    assert!(
        !fixture.0.join("out").exists(),
        "planning must not create the run output directory"
    );
    assert!(
        !fixture.0.join(".data/runs").exists(),
        "planning must not create the direct-run store"
    );
}

#[test]
fn json_run_plan_lists_input_fields_without_echoing_values() {
    let fixture = Fixture::new();
    let value = "plan-sensitive-value-sentinel";
    let output = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .current_dir(&fixture.0)
        .args(["run", "generator", "--plan", "--json"])
        .arg(format!("--input=name={value}"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        !stdout.contains(value),
        "plan JSON must not echo input values: {stdout}"
    );
    let plan: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(plan["provided_inputs"], serde_json::json!(["name"]));
}

#[test]
fn json_plan_reports_confirmation_prefix_candidates_without_claiming_exact_coverage() {
    let fixture = Fixture::new();
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/generators/side-effect-confirm/qcg.toml");
    std::fs::copy(source, fixture.0.join("generator/qcg.toml")).unwrap();

    let wrong_kind = format!("effect:http:{}:{}", "a".repeat(64), "b".repeat(64));
    let same_kind = format!("effect:command:{}:{}", "c".repeat(64), "d".repeat(64));
    for (confirmation_id, expected_prefix_match) in [(&wrong_kind, false), (&same_kind, true)] {
        let output = Command::new(env!("CARGO_BIN_EXE_qcg"))
            .current_dir(&fixture.0)
            .args(["run", "generator", "--plan", "--json"])
            .arg(format!("--confirm={confirmation_id}=approve"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let plan: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let shapes = plan["ids"]["confirmation_shapes"].as_array().unwrap();
        assert_eq!(shapes.len(), 1);
        assert_eq!(
            shapes[0]["matching_node_kind_prefix_present"],
            expected_prefix_match
        );
        assert!(shapes[0].get("pre_provisioned").is_none());
        assert!(
            plan["ids"]["note"]
                .as_str()
                .unwrap()
                .contains("exact confirmation coverage is not predicted")
        );
    }
}

#[test]
fn json_run_plan_serializes_complete_permission_policy() {
    let fixture = Fixture::new();
    let output = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .current_dir(&fixture.0)
        .args(["run", "generator", "--plan", "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let plan: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(plan["steps"][0]["on_deps"], "all_succeeded");
    assert_eq!(plan["permissions"]["side_effects"], "none");
    assert_eq!(plan["permissions"]["side_effects_scope"], "content");
    assert_eq!(plan["permissions"]["network_deny_private_ips"], true);
    assert_eq!(plan["permissions"]["containers"]["enabled"], false);
    assert_eq!(
        plan["permissions"]["commands"][0]["purpose"],
        "report the command policy in a plan"
    );
    assert_eq!(
        plan["permissions"]["commands"][0]["isolation"],
        "trusted_host"
    );

    let text = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .current_dir(&fixture.0)
        .args(["run", "generator", "--plan"])
        .output()
        .unwrap();
    assert!(text.status.success());
    let text = String::from_utf8_lossy(&text.stdout);
    assert!(
        text.contains("\"network_deny_private_ips\": true"),
        "{text}"
    );
    assert!(
        text.contains("\"side_effects_scope\": \"content\""),
        "{text}"
    );
    assert!(text.contains("supplied confirmation IDs: 0"), "{text}");
}
