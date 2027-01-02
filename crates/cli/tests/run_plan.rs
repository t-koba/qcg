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
side_effects = "none"
side_effects_scope = "invocation"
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
fn json_run_plan_uses_contract_wire_values_for_permissions() {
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
    assert!(String::from_utf8_lossy(&text.stdout).contains("side_effects policy: none;"));
}
