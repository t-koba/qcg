//! Execution-context assembly, extracted from `run_inner`.
//!
//! The family covers turning the admitted run identity, the replayed journal
//! and the caller's options into the single `RunContext` that scheduling,
//! hooks and settlement all share.

use super::*;

impl Engine {
    /// Builds the run context from the admitted identity, replayed state and
    /// caller options. The context owns the contract and the options it
    /// carries, so callers hand both over.
    // One parameter per value the context owns or borrows; a carrier struct
    // would only restate the same fields.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn build_run_context(
        &self,
        contract: Contract,
        options: RunOptions,
        replay: &mut JournalReplay,
        run_id: &str,
        metadata_dir: &camino::Utf8Path,
        workspace: Utf8PathBuf,
        bounds: crate::RunReadBounds,
        elapsed_deadline: Option<crate::engine::ElapsedClock>,
        host_scope: &Option<policy::HostCgroupScope>,
    ) -> Result<RunContext, EngineError> {
        Ok(RunContext {
            run_id: run_id.to_owned(),
            read_bounds: bounds,
            elapsed_deadline,
            // Intentional per-gateway clones (C-4): each gateway owns its
            // config for its lifetime (`FsGateway` borrows only at
            // construction, `CmdGateway`/`HttpGateway` own `Permissions`),
            // so the clones are separate owners, not double counting. An
            // `Arc<Permissions>` redesign was evaluated and rejected: it
            // would touch every gateway constructor and call site for a
            // small config struct with zero behavioral gain.
            fs: FsGateway::new_with_operational_limits(
                workspace.clone(),
                &contract.manifest.permissions,
                contract.operational_limits,
            ),
            cmd: CmdGateway::new(contract.manifest.permissions.clone(), workspace.clone())
                .with_container_timeouts(self.container_timeouts)
                .with_bounds(CommandBounds {
                    timeout_seconds: contract.manifest.runtime.command_timeout_seconds,
                    input_limit_bytes: contract.manifest.runtime.command_input_limit_bytes,
                    output_limit_bytes: contract.manifest.runtime.command_output_limit(None),
                })
                // E13 snapshots live under the run metadata directory: allow
                // static wildcards to match those run-private absolutes while
                // all other absolutes still fail closed.
                .with_extra_allowed_root(metadata_dir.to_owned())
                .with_cancellation(options.cancellation.clone())
                .with_host_cgroup(host_scope.clone())
                .with_effects(Arc::new(crate::JournalEffects::new(
                    metadata_dir,
                    run_id,
                    bounds.journal,
                ))),
            http: HttpGateway::new(
                contract.manifest.permissions.clone(),
                std::time::Duration::from_secs(contract.manifest.runtime.http_timeout_seconds),
                contract.manifest.runtime.http_body_limit_bytes,
                contract.manifest.runtime.http_redirect_limit,
            )?
            .with_cancellation(options.cancellation.clone()),
            secrets: SecretStore::try_from_env(&contract.manifest.secrets)
                .map_err(EngineError::Failed)?,
            interactive: options.interactive,
            operation_completion_record_failed: Arc::clone(
                &options.operation_completion_record_failed,
            ),
            // A reply can commit after spawn captured the options but before
            // this replay retired the prompt. Consume that same revision's
            // decisions or we will charge another attempt to ask again.
            answers: {
                let mut answers = options.answers;
                answers.append(&mut replay.state.answers);
                answers
            },
            confirmations: {
                let mut confirmations = options.confirmations;
                confirmations.append(&mut replay.state.confirmations);
                confirmations
            },
            llm_provider: options.llm_provider,
            llm_seed_override: options.llm_seed_override,
            templates: TemplateService,
            cancellation: options.cancellation.clone(),
            terminal_cancellation: None,
            enclosing_can_retry: false,
            parallel_compatibility: options.parallel_compatibility,
            snapshot_source: self.snapshot_source.clone(),
            run_refs: Arc::new(options.run_refs),
            reuse: options.reuse,
            replay_through: replay.state.last_seq,
            replayed_steps: Arc::new(replay.steps.clone()),
            checkpoint_accounting: Arc::new(Mutex::new(CheckpointAccounting::default())),
            host_cgroup: host_scope.clone(),
            contract,
            workspace,
            metadata: metadata_dir.to_owned(),
        })
    }
}
