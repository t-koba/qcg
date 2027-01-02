use std::process::Command;

struct Fixture(std::path::PathBuf);

impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "install-permission-summary-{}",
            uuid::Uuid::now_v7()
        ));
        std::fs::create_dir_all(root.join("generator")).unwrap();
        std::fs::write(
            root.join("generator/qcg.toml"),
            r#"[generator]
id = "permission-summary"
name = "Permission Summary"
version = "1.0.0"
[permissions]
fs_read = []
fs_write = []
network = []
side_effects = "dry_run_first"
side_effects_scope = "content"
network_deny_private_ips = true
[[permissions.commands]]
bin = "echo"
args = ["planned"]
purpose = "show install permissions"
isolation = "trusted_host"
[permissions.containers]
enabled = true
runtime = "docker_runsc"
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
fn install_summary_uses_contract_values_for_permissions() {
    let fixture = Fixture::new();
    let package = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .current_dir(&fixture.0)
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .env("DATA_HOME", fixture.0.join("data"))
        .args(["package", "generator", "--output", "generator.pkg"])
        .output()
        .unwrap();
    assert!(
        package.status.success(),
        "{}",
        String::from_utf8_lossy(&package.stderr)
    );
    let output = Command::new(env!("CARGO_BIN_EXE_qcg"))
        .current_dir(&fixture.0)
        .env_remove("PROVIDERS")
        .env("AUTO_GC", "false")
        .env("DATA_HOME", fixture.0.join("data"))
        .args([
            "install",
            "generator.pkg",
            "--generators-dir",
            "installed",
            "--yes",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("\"isolation\": \"trusted_host\""),
        "{stdout}"
    );
    assert!(stdout.contains("\"runtime\": \"docker_runsc\""), "{stdout}");
    assert!(
        stdout.contains("\"side_effects\": \"dry_run_first\""),
        "{stdout}"
    );
    assert!(
        stdout.contains("\"network_deny_private_ips\": true"),
        "{stdout}"
    );
    assert!(
        stdout.contains("\"side_effects_scope\": \"content\""),
        "{stdout}"
    );
    assert!(
        stdout.contains("\"purpose\": \"show install permissions\""),
        "{stdout}"
    );
    assert!(!stdout.contains("Some(TrustedHost)"), "{stdout}");
    assert!(!stdout.contains("Some(DockerRunsc)"), "{stdout}");
    assert!(!stdout.contains("DryRunFirst"), "{stdout}");
}
