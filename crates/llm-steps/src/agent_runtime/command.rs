use super::*;

pub(super) async fn execute_command(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    call_id: &str,
    command: &[String],
) -> Result<AgentToolOutcome, StepError> {
    // Same side-effect gate as ordinary command steps (A05):
    // command allowlist alone never substitutes for the
    // permissions.side_effects policy.
    let full_target = command.join(" ");
    // E09c: the journaled target never carries plaintext secrets;
    // credential assignments and URL secrets are redacted while the
    // full argv stays bound through the salted plan digest below.
    let target = redact_command_target_for_journal(&full_target);
    // Bind the full plaintext target into the digest so redacted
    // journaling never aliases distinct commands to one approval.
    // `target_sha256` binds the joined display string; `argv_sha256`
    // binds the exact argv array bytes so boundary-shuffled argvs
    // never alias. Both are salted with the run id.
    let target_binding =
        engine::salted_binding_digest("command-target-v1", &ctx.run.run_id, full_target.as_bytes());
    let argv_bytes = serde_json::to_vec(command).map_err(|error| {
        StepError::failed(
            &node.id,
            format!("command argv is not serializable: {error}"),
        )
    })?;
    let argv_binding =
        engine::salted_binding_digest("command-argv-v1", &ctx.run.run_id, &argv_bytes);
    let plan = ctx
        .run
        .cmd
        .command_plan(command)
        .map_err(|error| StepError::from_gateway(&node.id, error))?;
    // Run-scoped salt so identical commands in this run bind
    // identically (content-scope reuse); runs never share a digest.
    // Invocation separation comes from the operation id (E09/Q1).
    let salt = ctx.run.run_id.clone();
    let mut plan_value = agent_command_details(
        &node.id,
        serde_json::to_value(&plan).map_err(|error| {
            StepError::failed(
                &node.id,
                format!("command plan is not serializable: {error}"),
            )
        })?,
        &salt,
    )?
    .unwrap_or(serde_json::json!({}));
    if let Some(object) = plan_value.as_object_mut() {
        object.insert("target_sha256".into(), Value::String(target_binding));
        object.insert("argv_sha256".into(), Value::String(argv_binding));
    }
    let plan_value = Some(plan_value);
    if let Some(confirm) = ctx.run.require_side_effect(
        ctx.journal,
        node,
        "command",
        &target,
        plan_value.clone(),
        call_id,
    )? {
        return Ok(AgentToolOutcome::NeedsConfirm(confirm));
    }
    // Agent invocations identify by call id: the checkpoint
    // re-issues the exact suspended call on resume.
    let operation_id = match ctx.run.guard_external_operation(
        ctx.journal,
        node,
        "command",
        &target,
        &plan_value,
        call_id,
    )? {
        engine::GuardDecision::Proceed { operation_id } => operation_id,
        // Same invocation already succeeded: return the cached
        // result without touching the remote again.
        engine::GuardDecision::Resend { result, .. } => {
            return Ok(AgentToolOutcome::Result(result));
        }
    };
    let output = ctx
        .run
        .cmd
        .run(command)
        .await
        .map_err(|error| ctx.side_effecting_gateway_error(node, &operation_id, error))?;
    let output = json!({
        "status": output.status,
        "stdout": output.stdout,
        "stderr": output.stderr,
    });
    Ok(AgentToolOutcome::OperationResult {
        value: output,
        operation_id,
    })
}

#[cfg(test)]
mod tests {
    use super::execute_command;
    use camino::Utf8PathBuf;
    use contract::{CommandIsolation, CommandPermission, Contract, NodeDef};
    use engine::{JournalWriter, RunContext, StepContext, StepError};
    use serde_json::json;
    use std::collections::BTreeMap;

    const SENTINEL: &str = "SENTINEL_AGENT_CMD_7f31a4";

    fn test_contract(root: &std::path::Path) -> Contract {
        std::fs::create_dir_all(root.join("workspace")).expect("workspace");
        std::fs::create_dir_all(root.join("meta")).expect("meta");
        std::fs::write(
            root.join(contract::MANIFEST_FILE),
            "[generator]\nid = \"t\"\nname = \"t\"\nversion = \"0.1.0\"\n\n[llm]\nmodel = { provider = \"fake\", model = \"test\" }\nmax_tokens = 8\nmax_media_bytes = 1048576\n\n[[flow]]\nid = \"n\"\ntype = \"llm.generate\"\n\n[flow.params]\nprompt = \"p\"\n",
        )
        .expect("manifest");
        let mut contract =
            Contract::load(Utf8PathBuf::from_path_buf(root.to_path_buf()).expect("utf8"))
                .expect("contract");
        contract.manifest.permissions.fs_read = vec!["workspace".into()];
        contract.manifest.permissions.fs_write = vec!["workspace".into()];
        contract
    }

    fn test_node() -> NodeDef {
        serde_json::from_value(json!({
            "id": "n",
            "type": "llm.generate",
            "params": {"prompt": "p"},
        }))
        .expect("node")
    }

    fn temp_root(name: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!(
            "llm-agent-cmd-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        root
    }

    async fn plan_error(
        root: &std::path::Path,
        contract: &Contract,
        run_id: &str,
        command: Vec<String>,
    ) -> StepError {
        let run = RunContext::for_tests(
            run_id.to_string(),
            Utf8PathBuf::from_path_buf(root.join("workspace")).expect("utf8"),
            Utf8PathBuf::from_path_buf(root.join("meta")).expect("utf8"),
            contract.clone(),
            BTreeMap::new(),
            BTreeMap::new(),
        )
        .expect("run");
        let journal_path = Utf8PathBuf::from_path_buf(root.join("journal.jsonl")).expect("utf8");
        let journal = JournalWriter::create(&journal_path, run_id, false, None).expect("journal");
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        let node = test_node();
        match execute_command(&mut ctx, &node, "call-1", &command).await {
            Err(error) => error,
            Ok(_) => panic!("denied command should fail"),
        }
    }

    #[tokio::test]
    async fn denied_bin_omits_sentinel_binary_and_args() {
        let root = temp_root("denied-bin");
        let contract = test_contract(&root);
        let run_id = format!("llm-agent-cmd-bin-{}", std::process::id());
        let error = plan_error(
            &root,
            &contract,
            &run_id,
            vec![
                format!("{SENTINEL}-bin"),
                format!("--token={SENTINEL}-secret"),
            ],
        )
        .await;
        let message = error.to_string();
        assert!(
            !message.contains(SENTINEL),
            "denied bin leaked sentinel: {message}"
        );
        assert!(
            message.contains("command is not allowed by permissions.commands"),
            "unexpected sanitized message: {message}"
        );
        assert!(!error.is_cancelled());
        assert!(matches!(error, StepError::Failed { .. }));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn denied_args_omit_sentinel_values() {
        let root = temp_root("denied-args");
        let mut contract = test_contract(&root);
        contract
            .manifest
            .permissions
            .commands
            .push(CommandPermission {
                bin: "echo".to_string(),
                args: vec![],
                purpose: "test".to_string(),
                isolation: Some(CommandIsolation::TrustedHost),
                image: None,
            });
        let run_id = format!("llm-agent-cmd-args-{}", std::process::id());
        let error = plan_error(
            &root,
            &contract,
            &run_id,
            vec!["echo".to_string(), format!("--token={SENTINEL}-secret")],
        )
        .await;
        let message = error.to_string();
        assert!(
            !message.contains(SENTINEL),
            "denied args leaked sentinel: {message}"
        );
        assert!(
            message.contains("command arguments are not allowed by permissions.commands"),
            "unexpected sanitized message: {message}"
        );
        assert!(!error.is_cancelled());
        assert!(matches!(error, StepError::Failed { .. }));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn command_plan_mapping_preserves_cancellation() {
        let cancelled = StepError::from_gateway("n", engine::GatewayError::Canceled);
        assert!(cancelled.is_cancelled());
        assert!(matches!(cancelled, StepError::Cancelled));
    }
}
