use camino::Utf8Path;
use serde_json::{Value, json};

/// Synthetic histories without a writer-generated admission need its sidecar too.
pub fn write_identity(meta: &Utf8Path) -> Value {
    let path =
        Utf8Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators/llm-repair-fake");
    let contract = contract::Contract::load(&path).unwrap();
    let identity = json!({
        "read_bounds": engine::RunReadBounds::from_manifest_with_operational_limits(&contract.manifest, &contract.operational_limits).unwrap(),
        "generator_path": path,
        "package_sha256": null,
        "contract_sha256": contract.sha256,
    });
    std::fs::write(
        meta.join(engine::JOURNAL_IDENTITY_FILE),
        serde_json::to_vec(&identity).unwrap(),
    )
    .unwrap();
    identity
}
