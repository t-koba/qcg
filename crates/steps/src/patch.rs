use async_trait::async_trait;
use contract::{Contract, NodeDef};
use engine::{StepContext, StepError, StepExecutor, StepOutcome};
use policy::{OperationalLimits, params_schema, string_schema};
use serde::Deserialize;
use serde_json::{Value, json};

use super::common::require;

pub(crate) struct ReadAnchoredStep;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadAnchoredParams {
    path: String,
    #[serde(default)]
    offset: Option<u64>,
    #[serde(default)]
    limit: Option<u64>,
}

#[async_trait]
impl StepExecutor for ReadAnchoredStep {
    engine::step_type_id!("read_anchored");

    fn params_schema(&self) -> Option<Value> {
        Some(params_schema(
            &["path"],
            json!({
                "path": string_schema(),
                "offset": { "type": "integer", "minimum": 1 },
                "limit": { "type": "integer", "minimum": 1, "maximum": 2000 },
            }),
        ))
    }

    engine::parallel_step_traits!();

    fn validate(&self, node: &NodeDef, _contract: &Contract) -> Result<(), StepError> {
        let params = read_anchored_params(node)?;
        if let Some(limit) = params.limit
            && (limit == 0 || limit > policy::MAX_ANCHORED_READ_LINES as u64)
        {
            return Err(StepError::failed(
                &node.id,
                format!(
                    "read_anchored limit must be from 1 through {}",
                    policy::MAX_ANCHORED_READ_LINES
                ),
            ));
        }
        Ok(())
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let params = read_anchored_params(node)?;
        let path = ctx.render_inline(node, &params.path)?;
        let target = ctx
            .run
            .fs
            .resolve_read(&path)
            .map_err(|error| StepError::from_gateway(&node.id, error))?;
        let offset = params.offset.unwrap_or(1).max(1) as usize;
        let limit = params.limit.unwrap_or(200) as usize;
        if limit == 0 || limit > policy::MAX_ANCHORED_READ_LINES {
            return Err(StepError::failed(
                &node.id,
                format!(
                    "read_anchored limit must be from 1 through {}",
                    policy::MAX_ANCHORED_READ_LINES
                ),
            ));
        }
        let max_bytes = ctx.run.contract.manifest.runtime.file_input_limit_bytes;
        let snapshot = ctx
            .run
            .fs
            .read_anchored(&target, offset, limit, max_bytes)
            .map_err(|error| StepError::from_gateway(&node.id, error))?;
        let lines: Vec<Value> = snapshot
            .lines
            .iter()
            .map(|line| json!({"anchor": line.anchor(), "text": line.text}))
            .collect();
        Ok(StepOutcome::success(Some(json!({
            "file": path,
            "base_sha256": snapshot.base_sha256,
            "total_lines": snapshot.total_lines,
            "lines": lines,
        }))))
    }
}

fn read_anchored_params(node: &NodeDef) -> Result<ReadAnchoredParams, StepError> {
    let params: ReadAnchoredParams = engine::step_params(node, "read_anchored")?;
    require(node, Some(&params.path), "path")?;
    Ok(params)
}

pub(crate) struct PatchStep;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchEditParam {
    op: String,
    anchor: String,
    #[serde(default)]
    lines: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchParams {
    target: String,
    // Required compare-and-swap pin: every patch binds the exact snapshot
    // it was computed against, so two sequential or racing patches to one
    // file fail closed on the loser instead of losing updates. The agent
    // `fs.patch` tool enforces the same pin; the step must not accept less.
    expected_base_sha256: String,
    edits: Vec<PatchEditParam>,
}

#[async_trait]
impl StepExecutor for PatchStep {
    engine::step_type_id!("patch");

    fn params_schema(&self) -> Option<Value> {
        Some(patch_params_schema(policy::operational_limits()))
    }

    engine::parallel_step_traits!();

    fn validate(&self, node: &NodeDef, contract: &Contract) -> Result<(), StepError> {
        let params = patch_params(node)?;
        if !contract
            .manifest
            .permissions
            .fs_read
            .iter()
            .any(|scope| scope == "workspace")
        {
            return Err(StepError::failed(
                &node.id,
                "patch requires permissions.fs_read to include workspace",
            ));
        }
        if !contract
            .manifest
            .permissions
            .fs_write
            .iter()
            .any(|scope| scope == "workspace")
        {
            return Err(StepError::failed(
                &node.id,
                "patch requires permissions.fs_write to include workspace",
            ));
        }
        let max_edits = policy::operational_limits()
            .resolve_patch_hunks_limit(contract.manifest.runtime.patch_hunks_limit)
            .map_err(|error| StepError::failed(&node.id, error))?;
        if params.edits.len() > max_edits {
            return Err(StepError::failed(
                &node.id,
                format!("patch edits must contain from 1 through {max_edits} items"),
            ));
        }
        for edit in &params.edits {
            if !matches!(edit.op.as_str(), "replace" | "append" | "prepend")
                && !edit.op.contains("{{")
            {
                return Err(StepError::failed(
                    &node.id,
                    "patch edit op must be replace, append, or prepend",
                ));
            }
            if edit.anchor.trim().is_empty() {
                return Err(StepError::failed(
                    &node.id,
                    "patch edit anchor must not be empty",
                ));
            }
        }
        Ok(())
    }

    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let params = patch_params(node)?;
        let target_name = ctx.render_inline(node, &params.target)?;
        let expected = ctx.render_inline(node, &params.expected_base_sha256)?;
        let mut raw = Vec::with_capacity(params.edits.len());
        for edit in &params.edits {
            let op = ctx.render_inline(node, &edit.op)?;
            let anchor = ctx.render_inline(node, &edit.anchor)?;
            let mut lines = Vec::with_capacity(edit.lines.len());
            for line in &edit.lines {
                lines.push(ctx.render_inline(node, line)?);
            }
            raw.push(files::RawPatchEdit { op, anchor, lines });
        }
        let edits = files::parse_edits(&raw)
            .map_err(|error| StepError::failed(&node.id, error.to_string()))?;
        let limits = patch_limits(ctx, node)?;
        let target = ctx
            .run
            .fs
            .resolve_write(&target_name)
            .map_err(|error| StepError::from_gateway(&node.id, error))?;
        match ctx
            .run
            .fs
            .apply_anchored_patch(&target, Some(&expected), edits, limits)
            .await
        {
            Ok(outcome) => Ok(StepOutcome::Success {
                output: Some(json!({
                    "file": target_name,
                    "applied": outcome.applied,
                    "base_sha256": outcome.new_base_sha256,
                })),
                files: vec![target],
            }),
            Err(engine::GatewayError::AnchoredPatch(inner)) => {
                Err(StepError::failed(&node.id, patch_error_message(&inner)))
            }
            Err(error) => Err(StepError::from_gateway(&node.id, error)),
        }
    }
}

fn patch_params_schema(limits: &OperationalLimits) -> Value {
    params_schema(
        &["target", "expected_base_sha256", "edits"],
        json!({
            "target": string_schema(),
            "expected_base_sha256": string_schema(),
            "edits": {
                "type": "array",
                "minItems": 1,
                "maxItems": limits.patch_hunks_limit,
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["op", "anchor"],
                    "properties": {
                        "op": { "type": "string", "enum": ["replace", "append", "prepend"] },
                        "anchor": string_schema(),
                        "lines": { "type": "array", "items": { "type": "string" } },
                    }
                }
            },
        }),
    )
}

fn patch_params(node: &NodeDef) -> Result<PatchParams, StepError> {
    let params: PatchParams = engine::step_params(node, "patch")?;
    require(node, Some(&params.target), "target")?;
    require(
        node,
        Some(params.expected_base_sha256.as_str()),
        "expected_base_sha256",
    )?;
    if params.edits.is_empty() {
        return Err(StepError::failed(
            &node.id,
            "patch requires at least one edit",
        ));
    }
    Ok(params)
}

fn patch_limits(ctx: &StepContext<'_>, node: &NodeDef) -> Result<files::PatchLimits, StepError> {
    let runtime = &ctx.run.contract.manifest.runtime;
    let deployment_limits = policy::operational_limits();
    let max_edits = deployment_limits
        .resolve_patch_hunks_limit(runtime.patch_hunks_limit)
        .map_err(|error| StepError::failed(&node.id, error))?;
    let max_patch_bytes = deployment_limits
        .resolve_patch_bytes_limit(runtime.patch_bytes_limit)
        .map_err(|error| StepError::failed(&node.id, error))?;
    let limits = ctx.collection_limits(node)?;
    Ok(files::PatchLimits {
        max_edits,
        max_patch_bytes,
        max_result_bytes: limits
            .output_file_limit_bytes
            .or(limits.output_total_limit_bytes)
            .unwrap_or(policy::DEFAULT_LLM_CONTEXT_LIMIT_BYTES),
    })
}

fn patch_error_message(error: &files::AnchoredPatchError) -> String {
    engine::anchored_patch_error_message(error, "patch")
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::test_helpers::{package_node, test_contract};

    #[test]
    fn patch_schema_and_validation_follow_effective_limits() {
        let defaults = OperationalLimits::default();
        let schema = patch_params_schema(&defaults);
        assert_eq!(
            schema["properties"]["edits"]["maxItems"],
            defaults.patch_hunks_limit
        );
        let lowered = OperationalLimits {
            patch_hunks_limit: 8,
            ..defaults
        };
        assert_eq!(
            patch_params_schema(&lowered)["properties"]["edits"]["maxItems"],
            8
        );
        let raised = OperationalLimits {
            patch_hunks_limit: defaults.patch_hunks_limit + 32,
            ..defaults
        };
        let schema = patch_params_schema(&raised);
        assert_eq!(
            schema["properties"]["edits"]["maxItems"],
            raised.patch_hunks_limit
        );

        let (mut contract, root) = test_contract("patch-effective-hunk-limit");
        contract.manifest.permissions.fs_read = vec!["workspace".into()];
        contract.manifest.permissions.fs_write = vec!["workspace".into()];
        contract.manifest.runtime.patch_hunks_limit = Some(2);
        let at_limit = package_node(
            "patch-at-limit",
            "patch",
            r#"target = "out.txt"
expected_base_sha256 = "digest"
edits = [
 { op = "replace", anchor = "a", lines = ["one"] },
 { op = "append", anchor = "b", lines = ["two"] },
]"#,
        );
        PatchStep
            .validate(&at_limit, &contract)
            .expect("a patch within the contract limit must validate");

        let above_limit = package_node(
            "patch-above-limit",
            "patch",
            r#"target = "out.txt"
expected_base_sha256 = "digest"
edits = [
 { op = "replace", anchor = "a", lines = ["one"] },
 { op = "append", anchor = "b", lines = ["two"] },
 { op = "prepend", anchor = "c", lines = ["three"] },
]"#,
        );
        let error = PatchStep
            .validate(&above_limit, &contract)
            .expect_err("a node above its contract runtime limit must fail validation");
        assert!(error.to_string().contains("through 2"), "{error}");
        let _ = std::fs::remove_dir_all(root);
    }
}
