//! Sentinel redaction for `FsGateway` failures in LLM helpers.
//!
//! Every `FsGateway` resolve/open in `prompting`, `request`, `output` and
//! `agent_runtime` maps through `StepError::from_gateway` so workspace
//! paths never surface in step diagnostics; cancellation stays `Cancelled`.
#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use camino::Utf8PathBuf;
    use contract::{Contract, NodeDef};
    use engine::{JournalWriter, RunContext, StepContext, StepError};
    use serde_json::json;

    const SENTINEL: &str = "SENTINEL_LLM_GW_7f31a4";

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

    fn test_node(params: serde_json::Value) -> NodeDef {
        serde_json::from_value(json!({
            "id": "n",
            "type": "llm.generate",
            "params": params,
        }))
        .expect("node")
    }

    fn with_ctx<R>(
        root: &std::path::Path,
        contract: &Contract,
        run_id: &str,
        op: impl FnOnce(StepContext<'_>) -> R,
    ) -> R {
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
        let ctx = StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };
        op(ctx)
    }

    fn temp_root(name: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!(
            "llm-gw-sanitize-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        root
    }

    #[test]
    fn workspace_resolve_and_open_omit_sentinel_paths() {
        let root = temp_root("resolve-open");
        let contract = test_contract(&root);
        let run_id = format!("llm-gw-resolve-{}", std::process::id());
        let node = test_node(json!({"prompt": "p"}));

        // Escaping read: `resolve_read` denies before any open.
        let error = with_ctx(&root, &contract, &run_id, |ctx| {
            crate::prompting::resolve_workspace_read(&ctx, &node, &format!("../{SENTINEL}.txt"))
                .unwrap_err()
        });
        let message = error.to_string();
        assert!(
            !message.contains(SENTINEL),
            "resolve leaked sentinel: {message}"
        );
        assert!(
            message.contains("path is outside the allowed workspace"),
            "unexpected sanitized message: {message}"
        );
        assert!(!error.is_cancelled());

        // Missing file inside the workspace: handle-relative open fails
        // through the same sanitized gateway path.
        let error = with_ctx(&root, &contract, &run_id, |ctx| {
            crate::prompting::resolve_workspace_read(
                &ctx,
                &node,
                &format!("missing-{SENTINEL}.txt"),
            )
            .unwrap_err()
        });
        let message = error.to_string();
        assert!(
            !message.contains(SENTINEL),
            "open leaked sentinel: {message}"
        );
        assert!(!error.is_cancelled());

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn repair_source_open_omits_sentinel_paths() {
        let root = temp_root("repair-source");
        let contract = test_contract(&root);
        let run_id = format!("llm-gw-repair-{}", std::process::id());

        // Escaping source fails at resolve; a missing workspace file fails
        // at the handle-relative open. Both must stay sanitized.
        for source in [
            format!("../{SENTINEL}.txt"),
            format!("missing-{SENTINEL}.txt"),
        ] {
            let node = test_node(json!({"prompt": "p", "source": source}));
            let error =
                with_ctx(
                    &root,
                    &contract,
                    &run_id,
                    |ctx| match crate::prompting::read_repair_source(&ctx, &node) {
                        Err(error) => error,
                        Ok(_) => panic!("repair source should fail"),
                    },
                );
            let message = error.to_string();
            assert!(
                !message.contains(SENTINEL),
                "repair source leaked sentinel for {source}: {message}"
            );
            assert!(!error.is_cancelled());
        }

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn media_open_omits_sentinel_paths() {
        let root = temp_root("media-open");
        let contract = test_contract(&root);
        let run_id = format!("llm-gw-media-{}", std::process::id());
        let node = test_node(json!({
            "prompt": "hello",
            "media": [{
                "kind": "image",
                "path": format!("../{SENTINEL}.png"),
                "media_type": "image/png",
            }],
        }));
        let error = with_ctx(&root, &contract, &run_id, |ctx| {
            crate::request::build_user_message(&ctx, &node, "hello".into()).unwrap_err()
        });
        let message = error.to_string();
        assert!(
            !message.contains(SENTINEL),
            "media leaked sentinel: {message}"
        );
        assert!(
            message.contains("path is outside the allowed workspace"),
            "unexpected sanitized message: {message}"
        );
        assert!(!error.is_cancelled());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn output_and_agent_resolve_write_omit_sentinel_paths() {
        let root = temp_root("resolve-write");
        let contract = test_contract(&root);
        let run_id = format!("llm-gw-write-{}", std::process::id());
        let node = test_node(json!({"prompt": "p"}));

        let run = RunContext::for_tests(
            run_id.clone(),
            Utf8PathBuf::from_path_buf(root.join("workspace")).expect("utf8"),
            Utf8PathBuf::from_path_buf(root.join("meta")).expect("utf8"),
            contract.clone(),
            BTreeMap::new(),
            BTreeMap::new(),
        )
        .expect("run");
        let journal_path = Utf8PathBuf::from_path_buf(root.join("journal.jsonl")).expect("utf8");
        let journal = JournalWriter::create(&journal_path, &run_id, false, None).expect("journal");
        let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
        let mut ctx = StepContext {
            run: &run,
            journal: &journal,
            vars: &mut vars,
            llm: None,
        };

        let error = crate::output::write_output_file(
            &mut ctx,
            &node,
            Some(&format!("../{SENTINEL}.txt")),
            b"hi",
        )
        .await
        .unwrap_err();
        let message = error.to_string();
        assert!(
            !message.contains(SENTINEL),
            "output resolve leaked sentinel: {message}"
        );
        assert!(
            message.contains("path is outside the allowed workspace"),
            "unexpected sanitized message: {message}"
        );
        assert!(!error.is_cancelled());

        let mut writes = crate::agent_runtime::AgentWrites::default();
        let error = match crate::agent_runtime::execute_agent_fs_write(
            &mut ctx,
            &node,
            &format!("../{SENTINEL}.txt"),
            "content",
            "op-sentinel",
            &mut writes,
        )
        .await
        {
            Err(error) => error,
            Ok(_) => panic!("agent write should fail"),
        };
        let message = error.to_string();
        assert!(
            !message.contains(SENTINEL),
            "agent resolve leaked sentinel: {message}"
        );
        assert!(
            message.contains("path is outside the allowed workspace"),
            "unexpected sanitized message: {message}"
        );
        assert!(!error.is_cancelled());

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn gateway_cancellation_and_classification_are_preserved() {
        let cancelled = StepError::from_gateway("n", engine::GatewayError::Canceled);
        assert!(cancelled.is_cancelled());
        assert!(matches!(cancelled, StepError::Cancelled));

        let denied = StepError::from_gateway(
            "n",
            engine::GatewayError::PathDenied {
                path: Utf8PathBuf::from(format!("/tmp/{SENTINEL}/secret.txt")),
                workspace: Utf8PathBuf::from("/tmp/workspace"),
            },
        );
        assert!(!denied.is_cancelled());
        assert!(matches!(denied, StepError::Failed { .. }));
        assert!(
            !denied.to_string().contains(SENTINEL),
            "denied leaked sentinel: {denied}"
        );
    }
}
