use crate::{
    CmdGateway, CommandBounds, ContinuationReadCoverage, ContinuationSafety, FsGateway,
    HttpGateway, JournalWriter, NodeOutcome, SecretStore, StepError, StepOutcome, StepRegistry,
    TemplateService, collect_outputs_with_limits, collect_resource_hashes, required_input_field,
    write_output_manifest_with_bounds,
};
use api::{FormSpec, RunNodeFailureEventData};
use camino::Utf8PathBuf;
use contract::FieldType;
use contract::{Contract, NodeState, ValueBag};
use contract::{ExhaustedAction, HookErrorPolicy, OnFail};
use model::{FailureCode, FailureDetail, NodePath, OutputManifest};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use uuid::Uuid;

use super::checkpoint::{
    CheckpointAccounting, default_metadata_dir, pin_attempt_files, verify_resource_pins,
};
use super::repair_support::{RepairCycleOutcome, exhausted_question, failure_from_findings};
use super::replay::{BudgetTracker, ExecutionEnv, JournalReplay};

/// Resolves the contract audit configuration into a writer policy. Invalid
/// class keys (durable records) fail before any record is written.
fn audit_policy(contract: &Contract) -> Result<policy::AuditPolicy, crate::EngineError> {
    policy::AuditPolicy::from_config_with_limits(
        &contract.manifest.audit,
        &contract.operational_limits,
    )
    .map_err(crate::EngineError::Failed)
}

fn validate_run_bounds(bounds: &crate::RunReadBounds) -> Result<(), EngineError> {
    let journal = bounds.journal;
    if [
        journal.max_event_bytes,
        journal.max_total_bytes,
        journal.max_event_count,
        journal.max_state_bytes,
        journal.scan_window_bytes,
    ]
    .into_iter()
    .any(|limit| !limit.is_some_and(|value| value > 0))
    {
        return Err(EngineError::Failed(
            "run identity has incomplete or zero journal bounds".into(),
        ));
    }
    let audit = bounds.audit_limits();
    if [
        audit.max_event_bytes,
        audit.max_total_bytes,
        audit.max_event_count,
    ]
    .into_iter()
    .any(|limit| !limit.is_some_and(|value| value > 0))
    {
        return Err(EngineError::Failed(
            "run identity has incomplete or zero audit bounds".into(),
        ));
    }
    Ok(())
}
use super::types::{
    Engine, EngineError, Progress, RunContext, RunFailure, RunOptions, RunSnapshotSource,
    canonical_file_inputs, failure_detail_for_error, with_failed_evidence,
};

/// Staging filename fragment reaped at startup (E13): the single current
/// `.part-` prefix. No current writer emits any other prefix.
pub(crate) const STARTUP_SWEEP_FRAGMENTS: [&str; 1] = [".part-"];

/// Refreshes only statuses and reasons from the journal fold. Live outputs,
/// inputs, and foreach item remain owned by the execution scope.
/// Publishes the output that settles a node on a handled failure and marks it
/// successful; returns the output name journaled with it. The single shared
/// output-name helper keeps the declared alias winning (E10).
fn settle_with_output<'a>(
    vars: &mut ValueBag,
    states: &mut BTreeMap<String, NodeState>,
    node: &'a contract::NodeDef,
    output: &Option<serde_json::Value>,
) -> &'a str {
    let output_name = super::types::output_name_for(node);
    vars.publish_step_output(&node.id, node.output.as_deref(), output, None);
    states.insert(node.id.clone(), NodeState::Success);
    output_name
}

pub(super) fn sync_live_outcomes(vars: &mut ValueBag, journal: &JournalWriter) {
    let folded = journal.state();
    vars.sync_outcome_metadata(&folded.vars);
}

fn startup_sweep(
    workspace: &camino::Utf8Path,
    metadata_dir: &camino::Utf8Path,
) -> Result<(), EngineError> {
    // Callers hold execution ownership. Sweep only stale staging files,
    // never external resources; this is not crash cleanup of run effects.
    for (directory, fragments) in [
        (workspace.to_owned(), STARTUP_SWEEP_FRAGMENTS.as_slice()),
        (
            metadata_dir.join("checkpoint-blobs"),
            &[".tmp-", ".part-"][..],
        ),
    ] {
        for fragment in fragments {
            crate::FsGateway::sweep_orphaned_staging_files(
                &directory,
                fragment,
                std::time::Duration::from_secs(3600),
            )
            .map_err(|error| {
                EngineError::Failed(format!(
                    "startup staging sweep for `{fragment}` failed: {error}"
                ))
            })?;
        }
    }
    Ok(())
}

impl Engine {
    pub fn new(registry: StepRegistry) -> Self {
        Self {
            container_timeouts: policy::ContainerTimeouts::default(),
            registry,
            snapshot_source: None,
            #[cfg(test)]
            test_hook: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_test_hook(
        mut self,
        hook: std::sync::Arc<super::types::FailFastTestHook>,
    ) -> Self {
        self.test_hook = Some(hook);
        self
    }

    /// Serve other runs' states to `await` nodes. The service sets this;
    /// direct runs leave it empty.
    pub fn with_container_timeouts(mut self, timeouts: policy::ContainerTimeouts) -> Self {
        self.container_timeouts = timeouts;
        self
    }

    pub fn with_snapshot_source(mut self, snapshot_source: Arc<dyn RunSnapshotSource>) -> Self {
        self.snapshot_source = Some(snapshot_source);
        self
    }

    pub async fn run(
        &self,
        contract: Contract,
        inputs: BTreeMap<String, serde_json::Value>,
        options: RunOptions,
    ) -> Result<OutputManifest, EngineError> {
        let run_id = Uuid::now_v7().to_string();
        let metadata_dir = default_metadata_dir(&options.output_dir, &run_id);
        let bounds = crate::RunReadBounds::from_manifest_with_operational_limits(
            &contract.manifest,
            &contract.operational_limits,
        )?;
        self.run_with_id_and_bounds(run_id, metadata_dir, contract, inputs, bounds, options)
            .await
    }

    pub async fn run_with_id(
        &self,
        run_id: String,
        metadata_dir: Utf8PathBuf,
        contract: Contract,
        inputs: BTreeMap<String, serde_json::Value>,
        options: RunOptions,
    ) -> Result<OutputManifest, EngineError> {
        let bounds = crate::RunReadBounds::from_manifest_with_operational_limits(
            &contract.manifest,
            &contract.operational_limits,
        )?;
        self.run_with_id_and_bounds(run_id, metadata_dir, contract, inputs, bounds, options)
            .await
    }

    /// Execute under the read and write bounds captured by run admission.
    /// Service callers use this when resuming an immutable run identity;
    /// direct engine callers derive fresh bounds through `run_with_id`.
    pub async fn run_with_id_and_bounds(
        &self,
        run_id: String,
        metadata_dir: Utf8PathBuf,
        contract: Contract,
        inputs: BTreeMap<String, serde_json::Value>,
        bounds: crate::RunReadBounds,
        options: RunOptions,
    ) -> Result<OutputManifest, EngineError> {
        validate_run_bounds(&bounds)?;
        let cancellation = options.cancellation.clone();
        let audit_policy = audit_policy(&contract)?;
        let audit_limits = bounds.audit_limits();
        let event_sender = options.event_sender.clone();
        let shutdown = options.shutdown.clone();
        let result = self
            .run_inner(
                contract,
                inputs,
                options,
                run_id.clone(),
                metadata_dir.clone(),
                bounds,
            )
            .await;
        if result.as_ref().is_err_and(|error| error.is_canceled()) {
            let journal = JournalWriter::create_with_policies(
                &metadata_dir.join("journal.jsonl"),
                &run_id,
                false,
                event_sender,
                bounds,
                audit_policy,
                audit_limits,
            )?;
            // Shutdown-aware settlement at settle time (E05): when the
            // service shutdown token is already cancelled, settle as
            // Interrupted, not Canceled. Direct runs (no shutdown token)
            // keep settling as Canceled.
            let shutting_down = shutdown.as_ref().is_some_and(|token| token.is_cancelled());
            if shutting_down {
                if journal.state().terminal.is_none() {
                    journal.event(
                        "run_interrupted",
                        json!({ "reason": FailureDetail::new(FailureCode::Interrupted, "service shutdown") }),
                    )?;
                }
            } else if !matches!(
                journal.state().terminal,
                Some(crate::TerminalState::Canceled)
            ) {
                journal.event(
                    "run_canceled",
                    json!({ "reason": FailureDetail::new(FailureCode::Canceled, "cancellation requested") }),
                )?;
            }
            cancellation.cancel();
            crate::release_terminal_reservations(&journal);
        }
        result
    }

    pub async fn advance_with_id(
        &self,
        run_id: String,
        metadata_dir: Utf8PathBuf,
        contract: Contract,
        inputs: BTreeMap<String, serde_json::Value>,
        options: RunOptions,
    ) -> Progress {
        Self::progress_from_result(
            self.run_with_id(run_id, metadata_dir, contract, inputs, options)
                .await,
        )
    }

    /// Advance a service-owned run under the limits recorded at admission.
    pub async fn advance_with_id_and_bounds(
        &self,
        run_id: String,
        metadata_dir: Utf8PathBuf,
        contract: Contract,
        inputs: BTreeMap<String, serde_json::Value>,
        bounds: crate::RunReadBounds,
        options: RunOptions,
    ) -> Progress {
        Self::progress_from_result(
            self.run_with_id_and_bounds(run_id, metadata_dir, contract, inputs, bounds, options)
                .await,
        )
    }

    fn progress_from_result(result: Result<OutputManifest, EngineError>) -> Progress {
        match result {
            Ok(manifest) => Progress::Done(manifest),
            Err(EngineError::Yielded) => Progress::Yielded,
            Err(EngineError::NeedsUser { question, .. }) => {
                Progress::Suspended(crate::Interaction::Question {
                    question: *question,
                })
            }
            Err(EngineError::NeedsConfirm { confirm, .. }) => {
                Progress::Suspended(crate::Interaction::Confirmation { confirm: *confirm })
            }
            Err(error) => Progress::Failed(RunFailure {
                kind: super::types::failure_kind_for_error(&error),
                detail: failure_detail_for_error(&error),
                // Variant-derived at completion time: the `Err` arm here only
                // receives completions (suspensions match above), so the
                // defensive fallback is unreachable. `Canceled` is a genuine
                // completion and keeps its own cause.
                cause: super::types::diagnostic_cause_for_error(&error)
                    .unwrap_or(api::RunDiagnosticCause::EngineFailed),
            }),
        }
    }

    /// Executes the contract-declared lifecycle hooks for one event, in
    /// declaration order. Hooks are ordinary bounded steps (budget,
    /// permissions, journal, replay), but they may not suspend: a
    /// suspension attempt is a hook failure under its `on_error` policy.
    async fn run_hooks(
        &self,
        context: &RunContext,
        journal: &JournalWriter,
        vars: &mut ValueBag,
        budget: &mut BudgetTracker,
        event: &str,
    ) -> Result<(), EngineError> {
        let hooks = context.contract.manifest.hooks.for_event(event).to_vec();
        for hook in hooks {
            sync_live_outcomes(vars, journal);
            let node = hook.to_node(event);
            if let Some(replayed) = context.replayed_steps.get(&node.id) {
                if let Some(output) = replayed.output.clone() {
                    vars.set_step_output(&node.id, output);
                }
                journal.event(
                    "step_replayed",
                    json!({ "node": node.id, "status": replayed.status }),
                )?;
                continue;
            }
            // Warn/skip-settled hooks from a previous execution (F07-02):
            // resume must not re-execute them. Journal a replay marker so
            // the skip stays observable instead of silent.
            if journal.state().hooks_settled.contains(&node.id) {
                journal.event("hook_replayed", json!({ "hook": node.id, "event": event }))?;
                continue;
            }
            // Failure hooks cannot extend an elapsed-budget overrun. Check
            // before recording a start or constructing the hook future so a
            // post-deadline hook cannot perform side effects during the
            // cooperative cancellation grace.
            if is_failure_settlement_event(event) {
                match context.run_checkpoint() {
                    Ok(()) => {}
                    Err(error) if is_elapsed_exhaustion(&error) => {
                        journal.event(
                            "hook_skipped",
                            json!({
                                "hook": node.id,
                                "event": event,
                                "reason": "budget",
                                "error": error.to_string(),
                            }),
                        )?;
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            }
            journal.event(
                "step_started",
                json!({ "node": node.id, "type": node.kind.to_string(), "attempt": 1 }),
            )?;
            let outcome = match self
                .execute_node_with_retry(context, journal, vars, budget, &node)
                .await
            {
                Ok(outcome) => outcome,
                // Cancellation always aborts the run: it is never a hook
                // outcome the contract can downgrade to a warning.
                Err(error) if error.is_canceled() => return Err(error),
                // The elapsed limit is hard outside failed settlement: do
                // not let `warn` downgrade it or commit a successful run.
                Err(error)
                    if is_elapsed_exhaustion(&error) && !is_failure_settlement_event(event) =>
                {
                    return Err(error);
                }
                // An exhausted run budget is not a hook failure the
                // contract can act on: the run already spent its allowance.
                // The skip is recorded durably instead of silently dropping
                // the hook or failing an otherwise successful run.
                Err(error)
                    if is_budget_exhaustion(&error)
                        || (is_failure_settlement_event(event)
                            && is_elapsed_exhaustion(&error)) =>
                {
                    journal.event(
                        "hook_skipped",
                        json!({
                            "hook": node.id,
                            "event": event,
                            "reason": "budget",
                            "error": error.to_string(),
                        }),
                    )?;
                    continue;
                }
                Err(error) => {
                    journal.event(
                        "hook_failed",
                        json!({
                            "hook": node.id,
                            "event": event,
                            "error": error.to_string(),
                            "policy": hook_policy_name(hook.on_error),
                        }),
                    )?;
                    match hook.on_error {
                        HookErrorPolicy::Warn => continue,
                        HookErrorPolicy::Fail => {
                            return Err(EngineError::Failed(format!(
                                "hook `{}` failed: {error}",
                                hook.id
                            )));
                        }
                    }
                }
            };
            let failure = match outcome {
                StepOutcome::Success { output, files } => {
                    let file_pins = pin_attempt_files(context, &files)?;
                    let output_name = super::types::output_name_for(&node);
                    journal.event(
                        "step_finished",
                        json!({
                            "node": node.id,
                            "status": "success",
                            "files": file_pins,
                            "output": output,
                            "output_name": output_name,
                        }),
                    )?;
                    vars.publish_step_output(&node.id, node.output.as_deref(), &output, None);
                    sync_live_outcomes(vars, journal);
                    None
                }
                StepOutcome::CheckFailed {
                    findings,
                    output,
                    files,
                } => {
                    let reason = failure_from_findings(&findings, FailureCode::CheckFailed);
                    let file_pins = pin_attempt_files(context, &files)?;
                    journal.event(
                        "step_finished",
                        with_failed_evidence(
                            json!({
                                "node": node.id,
                                "status": "check_failed",
                                "findings": findings,
                                "reason": reason,
                            }),
                            &output,
                            &file_pins,
                        )?,
                    )?;
                    sync_live_outcomes(vars, journal);
                    Some(reason.message)
                }
                StepOutcome::NeedsUser { .. } | StepOutcome::NeedsConfirm { .. } => {
                    Some("hook attempted to suspend the run; hooks must not suspend".to_string())
                }
            };
            if let Some(reason) = failure {
                journal.event(
                    "hook_failed",
                    json!({
                        "hook": node.id,
                        "event": event,
                        "error": reason,
                        "policy": hook_policy_name(hook.on_error),
                    }),
                )?;
                match hook.on_error {
                    HookErrorPolicy::Warn => continue,
                    HookErrorPolicy::Fail => {
                        return Err(EngineError::Failed(format!(
                            "hook `{}` failed: {reason}",
                            hook.id
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    async fn run_inner(
        &self,
        contract: Contract,
        inputs: BTreeMap<String, serde_json::Value>,
        options: RunOptions,
        requested_run_id: String,
        metadata_dir: Utf8PathBuf,
        bounds: crate::RunReadBounds,
    ) -> Result<OutputManifest, EngineError> {
        let audit_policy = audit_policy(&contract)?;
        let audit_limits = bounds.audit_limits();
        let mut validation_registry = self.registry.clone();
        if let Some(provider) = options.llm_provider.as_deref() {
            validation_registry.reserve_secret_env_names(provider.credential_env_names());
        }
        validation_registry.validate_contract(&contract)?;
        let inputs = contract
            .manifest
            .resolve_inputs_with_operational_limits(inputs, &contract.operational_limits)?;
        let inputs = canonical_file_inputs(&contract, inputs)?;
        std::fs::create_dir_all(&options.output_dir)?;
        let workspace = Utf8PathBuf::from_path_buf(dunce::canonicalize(&options.output_dir)?)
            .map_err(|path| {
                EngineError::Failed(format!(
                    "workspace path is not valid UTF-8: {}",
                    path.display()
                ))
            })?;
        std::fs::create_dir_all(&metadata_dir)?;
        // Host-cgroup crash recovery: read the optional delegation before any
        // host launch. Invalid configuration fails here, before journal use.
        // Reconciliation runs under the caller's execution lease before the
        // `Started` gate, using the persisted binding even when the current
        // configuration was removed (a changed nonempty parent is refused).
        let host_config = crate::host_cgroup::host_cgroup_config_from_env()
            .map_err(|error| EngineError::Failed(error.to_string()))?;
        crate::host_cgroup::reconcile_host_cgroup(&metadata_dir, &host_config, &requested_run_id)
            .map_err(|error| EngineError::Failed(error.to_string()))?;
        let journal = JournalWriter::create_with_policies(
            &metadata_dir.join("journal.jsonl"),
            &requested_run_id,
            options.json_events,
            options.event_sender,
            bounds,
            audit_policy,
            audit_limits,
        )?;
        let mut replay = JournalReplay::from_state(journal.state());
        // Revalidate private reset evidence against the registry used below for
        // execution, before hooks, resources or preserved outputs are consumed.
        // This point-in-time check is not a lease or TOCTOU closure.
        for (owner, expected) in &replay.state.reset_expected_attestations {
            let proven = contract.graph.nodes.get(owner).is_some_and(|node| {
                self.registry.get(&node.kind).is_some_and(|executor| {
                    StepRegistry::attest_executor(executor.as_ref(), node) == Some(*expected)
                        && matches!(
                            executor.continuation_safety(node),
                            ContinuationSafety::ReadOnly | ContinuationSafety::SettledMetered
                        )
                        && executor.continuation_read_coverage(node)
                            == ContinuationReadCoverage::Complete
                })
            });
            if !proven {
                return Err(EngineError::Failed(
                    "reset executor proof no longer matches the execution registry".into(),
                ));
            }
        }
        let inherited_steps = replay.state.entry_step_usage().map_err(|error| {
            EngineError::Failed(format!(
                "cannot safely resume run `{requested_run_id}`: {error}"
            ))
        })?;
        let step_budget_used = u64::try_from(inherited_steps).map_err(|_| {
            EngineError::Failed("step-budget usage is not representable in the journal".into())
        })?;
        let step_budget_charged =
            u64::try_from(replay.state.budget.budget_charged).map_err(|_| {
                EngineError::Failed(
                    "step-budget charge count is not representable in the journal".into(),
                )
            })?;
        let step_budget_baseline = api::StepBudgetBaseline {
            version: api::STEP_BUDGET_BASELINE_VERSION,
            used: step_budget_used,
            charged: step_budget_charged,
        };
        replay
            .state
            .ensure_resumable_operations(&metadata_dir)
            .map_err(EngineError::Failed)?;
        let run_id = match &replay.state.run_id {
            Some(existing) if existing != &requested_run_id => {
                return Err(EngineError::Failed(format!(
                    "run id mismatch: journal has `{existing}`, driver requested `{requested_run_id}`"
                )));
            }
            Some(existing) => existing.clone(),
            None => requested_run_id,
        };
        if let Some(expected) = &replay.state.contract_sha256
            && expected != &contract.sha256
        {
            return Err(EngineError::Failed(format!(
                "contract changed while resuming run `{run_id}`: expected {expected}, got {}",
                contract.sha256
            )));
        }
        // Durably bind one unique per-run-execution root before any host
        // command or MCP stdio startup. MCP connection can precede its
        // `operation_started` record, so the binding cannot wait for the
        // operation guard.
        let host_scope = crate::host_cgroup::bind_host_cgroup(&host_config, &metadata_dir, &run_id)
            .map_err(|error| EngineError::Failed(error.to_string()))?;
        let mode = if replay.state.budget.started_at.is_some() {
            replay.state.budget.elapsed_budget_mode
        } else {
            options.elapsed_budget_mode
        };
        if mode == policy::ElapsedBudgetMode::WallClock {
            startup_sweep(&workspace, &metadata_dir)?;
        }
        // Active direct execution needs durable identity before opening the episode.
        // Resource pins follow as individual records after resource validation.
        if mode == policy::ElapsedBudgetMode::ActiveExecution
            && replay.state.budget.started_at.is_none()
        {
            journal.event("run_started", json!({
                "generator": format!("{}@{}", contract.manifest.generator.id, contract.manifest.generator.version),
                "generator_path": replay.state.generator_path.as_deref().unwrap_or(contract.root.as_str()),
                "package_sha256": replay.state.package_sha256,
                "contract_sha256": contract.sha256,
                "inputs": inputs,
                "resource_hashes": [],
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": mode,
                "retention_days": contract.manifest.retention.days,
                "step_budget_baseline": &step_budget_baseline,
            }))?;
        }
        let mut episode = None;
        let elapsed_deadline = if mode == policy::ElapsedBudgetMode::ActiveExecution {
            let total = super::elapsed::recover(&journal, chrono::Utc::now())?;
            let remaining = contract
                .manifest
                .budget
                .max_elapsed_seconds
                .map(|limit| super::elapsed::remaining(limit, total))
                .transpose()?;
            let opened = super::elapsed::Episode::open(&journal, total)?;
            let deadline = remaining
                .map(|remaining| opened.deadline(remaining))
                .transpose();
            episode = Some(opened);
            deadline
        } else {
            contract
                .manifest
                .budget
                .max_elapsed_seconds
                .map(|limit_secs| {
                    let (remaining, used) = wall_elapsed(
                        limit_secs,
                        replay.state.budget.started_at.as_deref(),
                        replay.state.execution_started,
                        chrono::Utc::now(),
                    )?;
                    let measured_at = tokio::time::Instant::now();
                    Ok::<_, EngineError>(super::ElapsedClock {
                        deadline: measured_at + remaining,
                        measured_at,
                        used,
                    })
                })
                .transpose()
        };
        // Every ordinary return (including setup errors, HITL and cancellation)
        // closes here. Terminal/yield records close explicitly before publication.
        let result = async {
        let elapsed_deadline = elapsed_deadline?;
        if mode == policy::ElapsedBudgetMode::ActiveExecution {
            startup_sweep(&workspace, &metadata_dir)?;
        }
        let context = RunContext {
            run_id: run_id.clone(),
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
                .with_extra_allowed_root(metadata_dir.clone())
                .with_cancellation(options.cancellation.clone())
                .with_host_cgroup(host_scope.clone())
                .with_effects(Arc::new(crate::JournalEffects::new(
                    &metadata_dir,
                    &run_id,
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
            metadata: metadata_dir.clone(),
        };
        // Durable replay inputs win. Admission inputs are only a fallback
        // for fresh journals that recorded none; a resuming journal without
        // durable inputs is corrupt and fails closed instead of silently
        // substituting admission inputs (E06).
        let canonical_inputs = match replay.state.inputs.clone() {
            Some(inputs) => inputs,
            None => {
                if replay.state.execution_started || !replay.steps.is_empty() {
                    return Err(EngineError::Failed(format!(
                        "cannot safely resume run `{run_id}`: journal has no durable inputs"
                    )));
                }
                tracing::warn!(
                    diagnostic_code = "fresh_journal_inputs_missing",
                    operation = "restore_run_inputs",
                    failure_kind = "missing_durable_inputs",
                    run_id = %policy::sanitize_diagnostic_value(run_id.as_str()),
                    journal_path = %policy::sanitize_diagnostic_value(journal.journal_path.as_str()),
                    "fresh journal has no durable inputs; using admission inputs for a new run"
                );
                inputs
            }
        };
        let resource_hashes = collect_resource_hashes(&context).await?;
        if !replay.state.execution_started {
            if !journal.state().execution_started {
            journal.event(
                "run_started",
                json!({
                    "run_id": run_id,
                    "generator": format!("{}@{}", context.contract.manifest.generator.id, context.contract.manifest.generator.version),
                    "generator_path": replay.state.generator_path.as_deref().unwrap_or(context.contract.root.as_str()),
                    "package_sha256": replay.state.package_sha256,
                    "contract_sha256": context.contract.sha256,
                    "inputs": &canonical_inputs,
                    "resource_hashes": resource_hashes,
                    "schema_version": api::JOURNAL_SCHEMA_VERSION,
                    "elapsed_budget_mode": mode,
                    "retention_days": context.contract.manifest.retention.days,
                    "parallel_compatibility": context.parallel_compatibility,
                    "parallel_compatibility_origin": "deployment_policy",
                    "step_budget_baseline": &step_budget_baseline,
                }),
            )?;
            }
            for resource in &resource_hashes {
                journal.event("resource", resource)?;
            }
            journal.event(
                "graph_resolved",
                json!({ "nodes": context.contract.graph.order }),
            )?;
        }

        // E06: verify checkpoints and resources before materializing inputs, then
        // append the resume marker. Failed verification leaves no new writes or
        // repeated markers. Workspace digests come from one FD hash and are
        // reused for input materialization; foreign run_dirs stay outside this path.
        let preverified = replay.verify_files(
            &context.workspace,
            &context.metadata,
            context.read_bounds.output,
            &context.checkpoint_accounting,
        )?;
        verify_resource_pins(&replay.state, &resource_hashes)?;
        // E06: run_queued already sets run_id; execution_started decides resume.
        let resume = replay.state.execution_started;
        let materialized_inputs = super::types::materialize_file_inputs_with_preverified(
            &context.contract,
            &canonical_inputs,
            &context.fs,
            resume,
            &replay.state.latest_file_pins,
            &replay.state.historical_file_pins,
            &preverified,
        )
        .await?;
        if !replay.state.pending_interactions.is_empty() && context.cancellation.is_cancelled() {
            return Err(EngineError::Canceled);
        }
        // Surface saved reports in owner order before re-entry; supplied answers keep direct-run behavior.
        for interaction in replay.state.pending_interactions.values() {
            match interaction {
                crate::Interaction::Question { question } if crate::is_private_mcp_question(&replay.state, &question.id) || !context.answers.contains_key(&question.id) => {
                    let question = crate::hydrate_private_mcp_question(&context.metadata, &replay.state, question)
                        .map_err(|error| crate::JournalError::InvalidEvent(error.into()))?;
                    return Err(EngineError::NeedsUser { question_id: question.id.clone(), question: Box::new(question) });
                }
                crate::Interaction::Confirmation { confirm } if !context.confirmations.contains_key(&confirm.id) => {
                    return Err(EngineError::NeedsConfirm { confirm_id: confirm.id.clone(), confirm: Box::new(confirm.clone()) });
                }
                _ => {}
            }
        }
        if resume {
            journal.event(
                "run_resumed",
                json!({
                    "run_id": run_id,
                    "step_budget_baseline": &step_budget_baseline,
                }),
            )?;
        }

        let mut vars = if resume {
            let mut vars = replay.state.vars.clone();
            vars.set_inputs(materialized_inputs);
            vars
        } else {
            ValueBag::with_inputs(materialized_inputs)
        };
        vars.read_recorder().set_byte_limit(
            context.contract.manifest.runtime.journal_event_limit_bytes
                .unwrap_or(policy::DEFAULT_MAX_JOURNAL_EVENT_BYTES),
        );
        let journal = journal.with_read_recorder(vars.read_recorder())?;
        let mut budget = BudgetTracker::new(
            options
                .max_total_steps
                .min(context.contract.manifest.budget.max_steps),
            inherited_steps,
        );
        let max_parallel_steps = options.max_parallel_steps.max(1);
        let mut states: BTreeMap<String, NodeState> = context
            .contract
            .graph
            .nodes
            .keys()
            .map(|id| (id.clone(), NodeState::Pending))
            .collect();
        for (path, outcome) in &replay.state.nodes {
            if !context.contract.graph.nodes.contains_key(path.as_str()) {
                continue;
            }
            let state = match outcome {
                NodeOutcome::Success { .. } => continue,
                NodeOutcome::Skipped { reason } => NodeState::Skipped(reason.clone()),
                NodeOutcome::Failed { reason } => NodeState::Failed(reason.clone()),
            };
            states.insert(path.as_str().to_string(), state);
        }
        // Re-enter only an explicitly answered foreach owner, never retry its settled siblings.
        for fact in replay.state.foreach_reports.values() {
            let answered = fact["question_id"].as_str().is_some_and(|id| context.answers.contains_key(id))
                || fact["confirm_id"].as_str().is_some_and(|id| context.confirmations.contains_key(id));
            if answered && let Some(parent) = fact["node"].as_str() {
                for (id, state) in &mut states {
                    if parent == id || parent.starts_with(&format!("{id}[")) { *state = NodeState::Pending; }
                }
            }
        }
        // Only direct node owners are authorizable; foreach facts identify the parent, not its child.
        let mut authorized = Vec::new();
        for (owner, fact) in &replay.state.unresolved_tasks {
            let node = fact["node"]
                .as_str()
                .filter(|id| *id == owner.as_str())
                .and_then(|id| context.contract.graph.nodes.get(id));
            let executor = node.and_then(|node| self.registry.get(&node.kind));
            if !executor.as_ref().is_some_and(|executor| executor.replay_safe_after_interruption()) {
                return Err(StepError::Refused {
                    node: owner.clone(),
                    message: format!("unreported task `{owner}` has unknown effects; guarded replay is not attributable to this owner"),
                }.into());
            }
            authorized.push((owner, fact, executor.unwrap()));
        }
        for (owner, fact, executor) in authorized {
            journal.event("parallel_replay_authorized", json!({
                "node": fact["node"], "owner": owner, "scope": "interrupted_task",
                "authorization": "StepExecutor.replay_safe_after_interruption",
                "executor": executor.type_id(), "unresolved_seq": fact["seq"],
            }))?;
        }
        self.run_hooks(&context, &journal, &mut vars, &mut budget, "run_started")
            .await?;

        // F07-01/E11: settle failures through hooks without losing the caller's
        // first distinct timeout/elapsed/budget classification.
        let mut first_distinct_error: Option<EngineError> = None;
        loop {
            if context.cancellation.is_cancelled() {
                return Err(EngineError::Canceled);
            }
            // Only yield between nodes or complete parallel waves. All started
            // work has checkpointed before re-entry; this is not cancellation
            // and must bypass terminal settlement and failure hooks.
            if options.scheduler_yield.is_cancelled() {
                context.run_checkpoint()?;
                super::elapsed::close(&mut episode, &journal)?;
                journal.event("run_yielded", json!({}))?;
                return Err(EngineError::Yielded);
            }
            let mut progressed = false;
            let mut ready = Vec::new();
            for id in context.contract.graph.order.clone() {
                if !matches!(states.get(&id), Some(NodeState::Pending)) {
                    continue;
                }
                let node = context.contract.graph.nodes.get(&id).ok_or_else(|| {
                    StepError::failed("scheduler", format!("node `{id}` disappeared"))
                })?;
                if !crate::journal::traces::overlay::settled(&replay.state.reset_gates, &id, &states) {
                    continue;
                }
                if let Some(reason) = context
                    .contract
                    .graph
                    .should_skip_by_dependencies(node, &states)
                {
                    replay.state.reset_gates.remove(&id);
                    states.insert(id.clone(), NodeState::Skipped(reason.clone()));
                    journal.event("step_skipped", json!({ "node": id, "reason": reason }))?;
                    progressed = true;
                    continue;
                }
                if !context.contract.graph.needs_satisfied(node, &states) {
                    continue;
                }
                sync_live_outcomes(&mut vars, &journal);
                let when =
                    vars.eval_bool_scoped(contract::ReadOwner::Node(node.id.clone()), node.when.as_ref())
                        .map_err(|message| EngineError::Expr {
                            node: id.clone(),
                            message,
                        })?;
                if !when {
                    replay.state.reset_gates.remove(&id);
                    let reason = FailureDetail::new(
                        FailureCode::WhenFalse,
                        format!("when expression evaluated false: {:?}", node.when),
                    );
                    states.insert(id.clone(), NodeState::Skipped(reason.clone()));
                    journal.event("step_skipped", json!({ "node": id, "reason": reason }))?;
                    progressed = true;
                    continue;
                }
                // The captured predecessor set has served its only purpose once
                // this node is ready to replay or execute.
                replay.state.reset_gates.remove(&id);
                if let Some(replayed) = replay.steps.get(&id) {
                    // Single shared output-name helper (E10): declared
                    // `output` alias wins, otherwise the node id.
                    vars.publish_step_output(
                        &node.id,
                        node.output.as_deref(),
                        &replayed.output,
                        None,
                    );
                    states.insert(id.clone(), NodeState::Success);
                    journal.event(
                        "step_replayed",
                        json!({ "node": id, "status": replayed.status }),
                    )?;
                    progressed = true;
                    continue;
                }
                ready.push(node.clone());
            }

            if ready.len() > 1
                && ready.len() <= max_parallel_steps
                && ready.iter().all(|node| self.is_parallel_safe_node(node))
            {
                // Like the sequential path (F07-01): ordinary wave errors
                // are already journaled per node inside the wave, so the
                // run continues to shared failure settlement for hooks.
                // HITL suspensions and cancellations still propagate.
                sync_live_outcomes(&mut vars, &journal);
                if let Err(error) = self
                    .execute_parallel_wave(
                        &context,
                        &journal,
                        &mut vars,
                        &mut states,
                        &mut budget,
                        ready,
                    )
                    .await
                {
                    // Do not loop back into unreported executions in this invocation either.
                    if !journal.state().unresolved_tasks.is_empty()
                        || error.is_canceled()
                        || error.is_resumable_agent()
                        || matches!(
                            error,
                            EngineError::NeedsUser { .. } | EngineError::NeedsConfirm { .. }
                        )
                    {
                        return Err(error);
                    }
                    // Per-node failures are already in `states`/journal;
                    // continue scheduling (dependents skip) toward
                    // settlement instead of bypassing failure hooks.
                    // Distinct classifications survive settlement (F07+E11).
                    if is_budget_exhaustion(&error) || is_elapsed_exhaustion(&error) {
                        if first_distinct_error.is_none() {
                            first_distinct_error = Some(error);
                        }
                        break;
                    }
                    if is_distinct_execution_error(&error) && first_distinct_error.is_none() {
                        first_distinct_error = Some(error);
                    }
                }
                progressed = true;
            } else if let Some(node) = ready.first() {
                let id = node.id.clone();
                // E11: check the deadline before recording work that cannot commit.
                // E10: the retry wrapper charges each attempt; start is recorded once.
                context.run_checkpoint()?;
                sync_live_outcomes(&mut vars, &journal);
                states.insert(id.clone(), NodeState::Running);
                // Record start before execution for observability, like parallel waves.
                journal.event(
                    "step_started",
                    json!({ "node": id, "type": node.kind.to_string(), "attempt": 1 }),
                )?;
                tracing::debug!(run_id = %context.run_id, node = %id, "step started");
                // F07-01: ordinary execution errors become node failures so hooks
                // settle them. Cancellation, HITL and explicit continuation
                // errors propagate: only a durable typed interaction can decide
                // replay safety for its continuation; checkpoints alone never
                // authorize replay, so generic errors settle here.
                let outcome = match self
                    .execute_node_with_retry(&context, &journal, &mut vars, &mut budget, node)
                    .await
                {
                    Ok(outcome) => outcome,
                    Err(error)
                        if error.is_canceled()
                            || error.is_resumable_agent()
                            || matches!(
                                error,
                                EngineError::NeedsUser { .. } | EngineError::NeedsConfirm { .. }
                            ) =>
                    {
                        return Err(error);
                    }
                    Err(error) => {
                        let reason = failure_detail_for_error(&error);
                        states.insert(id.clone(), NodeState::Failed(reason.clone()));
                        journal.event(
                            "step_finished",
                            json!({ "node": id, "status": "failed", "reason": reason }),
                        )?;
                        // Budget exhaustion cannot progress further: break
                        // to settlement instead of failing every remaining
                        // node identically.
                        if is_budget_exhaustion(&error) || is_elapsed_exhaustion(&error) {
                            if first_distinct_error.is_none() {
                                first_distinct_error = Some(error);
                            }
                            break;
                        }
                        if is_distinct_execution_error(&error) && first_distinct_error.is_none() {
                            first_distinct_error = Some(error);
                        }
                        // Continue scheduling: the failure is recorded and
                        // dependents skip on the next pass toward shared
                        // settlement. No `progressed` flag is needed here:
                        // `continue` restarts the loop (which recomputes
                        // readiness) instead of falling to the stall check.
                        continue;
                    }
                };
                if matches!(&outcome, StepOutcome::NeedsConfirm { .. }) {
                    // Confirmation suspends before real work; the start
                    // above overstates slightly but keeps seq monotonic.
                    // Keep it: removing would reintroduce the post-hoc gap.
                }
                match outcome {
                    StepOutcome::Success { output, files } => {
                        let file_pins = pin_attempt_files(&context, &files)?;
                        let output_name = super::types::output_name_for(node);
                        states.insert(id.clone(), NodeState::Success);
                        journal.event("step_finished", json!({ "node": id, "status": "success", "files": file_pins, "output": output, "output_name": output_name }))?;
                        vars.publish_step_output(&node.id, node.output.as_deref(), &output, None);
                        sync_live_outcomes(&mut vars, &journal);
                    }
                    StepOutcome::CheckFailed {
                        findings,
                        output,
                        files,
                    } => {
                        let reason = failure_from_findings(&findings, FailureCode::CheckFailed);
                        let failure_file_pins = pin_attempt_files(&context, &files)?;
                        let failure_output = output.clone();
                        match &node.on_fail {
                            Some(OnFail::Repair { .. }) => {
                                let env = ExecutionEnv {
                                    context: &context,
                                    journal: &journal,
                                };
                                match self
                                    .execute_repair_cycle(
                                        env,
                                        &mut vars,
                                        &mut states,
                                        &mut budget,
                                        node,
                                        findings,
                                    )
                                    .await?
                                {
                                    RepairCycleOutcome::Repaired { output } => {
                                        // Single shared output-name helper
                                        // (E10): declared alias wins.
                                        let output_name = settle_with_output(&mut vars, &mut states, node, &output);
                                        journal.event(
                                            "step_finished",
                                            with_failed_evidence(json!({ "node": id, "status": "repaired", "output": output, "output_name": output_name }), &failure_output, &failure_file_pins)?,
                                        )?;
                                    }
                                    RepairCycleOutcome::Routed { to, output } => {
                                        let output_name = settle_with_output(&mut vars, &mut states, node, &Some(output.clone()));
                                        journal.event(
                                            "step_finished",
                                            with_failed_evidence(json!({ "node": id, "status": "routed", "to": to, "output": output, "output_name": output_name }), &failure_output, &failure_file_pins)?,
                                        )?;
                                    }
                                    RepairCycleOutcome::Answered { output } => {
                                        let output_name = settle_with_output(&mut vars, &mut states, node, &Some(output.clone()));
                                        journal.event(
                                            "step_finished",
                                            with_failed_evidence(json!({ "node": id, "status": "answered_on_fail", "output": output, "output_name": output_name }), &failure_output, &failure_file_pins)?,
                                        )?;
                                    }
                                    RepairCycleOutcome::Failed { reason } => {
                                        states
                                            .insert(id.clone(), NodeState::Failed(reason.clone()));
                                        journal.event(
                                            "step_finished",
                                            with_failed_evidence(json!({ "node": id, "status": "repair_exhausted", "reason": reason }), &failure_output, &failure_file_pins)?,
                                        )?;
                                    }
                                }
                            }
                            Some(OnFail::Route { to }) => {
                                let output = json!({ "routed_to": to, "findings": findings, "failed_output": failure_output, "failed_files": failure_file_pins });
                                let output_name = settle_with_output(&mut vars, &mut states, node, &Some(output.clone()));
                                journal.event(
                                    "step_finished",
                                    with_failed_evidence(json!({ "node": id, "status": "routed", "to": to, "findings": findings, "output": output, "output_name": output_name }), &failure_output, &failure_file_pins)?,
                                )?;
                            }
                            Some(OnFail::AskUser) => {
                                // One failure-escalation question per node by
                                // construction; the node-scoped id is stable
                                // across resume like single-shot ask_user
                                // (E08).
                                let question_id = format!("{}:on_fail", node.id);
                                if let Some(answer) = context.answers.get(&question_id) {
                                    let output = json!({ "answer": answer, "findings": findings });
                                    let output_name = settle_with_output(&mut vars, &mut states, node, &Some(output.clone()));
                                    journal.event(
                                        "step_finished",
                                        with_failed_evidence(json!({ "node": id, "status": "answered_on_fail", "answer": answer, "output": output, "output_name": output_name }), &failure_output, &failure_file_pins)?,
                                    )?;
                                } else {
                                    let question = FormSpec {
                                        id: question_id,
                                        title: format!(
                                            "Resolve check failure for node `{}`",
                                            node.id
                                        ),
                                        mcp_urls: None,
                                        title_i18n: Default::default(),
                                        fields: vec![required_input_field(
                                            "answer",
                                            FieldType::String,
                                            None,
                                            None,
                                            None,
                                        )],
                                    };
                                    journal.event(
                                        "step_finished",
                                        with_failed_evidence(json!({ "node": id, "status": "needs_user", "question": crate::journal_question(&question), "findings": findings }), &failure_output, &failure_file_pins)?,
                                    )?;
                                    return Err(EngineError::NeedsUser {
                                        question_id: question.id.clone(),
                                        question: Box::new(question),
                                    });
                                }
                            }
                            Some(OnFail::Regenerate {
                                max_attempts,
                                on_exhausted,
                            }) => {
                                let env = ExecutionEnv {
                                    context: &context,
                                    journal: &journal,
                                };
                                match self
                                    .execute_regenerate(
                                        env,
                                        &mut vars,
                                        &mut budget,
                                        node,
                                        *max_attempts,
                                        findings,
                                    )
                                    .await?
                                {
                                    StepOutcome::Success { output, files } => {
                                        let file_pins = pin_attempt_files(&context, &files)?;
                                        let output_name = super::types::output_name_for(node);
                                        // Single shared helper (E10): no
                                        // manual output-name branch.
                                        vars.publish_step_output(
                                            &node.id,
                                            node.output.as_deref(),
                                            &output,
                                            None,
                                        );
                                        states.insert(id.clone(), NodeState::Success);
                                        journal.event(
                                            "step_finished",
                                            json!({ "node": id, "status": "regenerated", "files": file_pins, "output": output, "output_name": output_name }),
                                        )?;
                                    }
                                    StepOutcome::CheckFailed {
                                        findings,
                                        output: regen_output,
                                        files: regen_files,
                                    } => {
                                        // Pin the final failed revision so
                                        // exhaustion carries the same failed
                                        // evidence as the initial check
                                        // failure (E06): all exhaustion
                                        // paths include failed files via the
                                        // shared helper below.
                                        let regen_failed_pins = pin_attempt_files(&context, &regen_files)?;
                                        match on_exhausted {
                                            ExhaustedAction::Fail => {
                                                let reason = failure_from_findings(
                                                    &findings,
                                                    FailureCode::CheckFailed,
                                                );
                                                states.insert(
                                                    id.clone(),
                                                    NodeState::Failed(reason.clone()),
                                                );
                                                journal.event(
                                                    "step_finished",
                                                    with_failed_evidence(json!({ "node": id, "status": "regenerate_exhausted", "findings": findings, "reason": reason }), &regen_output, &regen_failed_pins)?,
                                                )?;
                                            }
                                            ExhaustedAction::Route { to } => {
                                                let output = json!({
                                                    "status": "regenerate_exhausted",
                                                    "routed_to": to,
                                                    "findings": findings,
                                                });
                                                let output_name =
                                                    super::types::output_name_for(node);
                                                vars.publish_step_output(
                                                    &node.id,
                                                    node.output.as_deref(),
                                                    &Some(output.clone()),
                                                    None,
                                                );
                                                states.insert(id.clone(), NodeState::Success);
                                                journal.event(
                                                    "step_finished",
                                                    with_failed_evidence(json!({ "node": id, "status": "routed", "to": to, "output": output, "output_name": output_name }), &regen_output, &regen_failed_pins)?,
                                                )?;
                                            }
                                            ExhaustedAction::AskUser { title, fields } => {
                                                let question = exhausted_question(
                                                    node,
                                                    "regenerate",
                                                    title.as_deref(),
                                                    fields,
                                                );
                                                if let Some(answer) =
                                                    context.answers.get(&question.id)
                                                {
                                                    let output = json!({
                                                        "status": "regenerate_exhausted_answered",
                                                        "answer": answer,
                                                        "findings": findings,
                                                    });
                                                    let output_name =
                                                        super::types::output_name_for(node);
                                                    vars.publish_step_output(
                                                        &node.id,
                                                        node.output.as_deref(),
                                                        &Some(output.clone()),
                                                        None,
                                                    );
                                                    states.insert(id.clone(), NodeState::Success);
                                                    journal.event(
                                                        "step_finished",
                                                        with_failed_evidence(json!({ "node": id, "status": "answered_on_fail", "answer": answer, "output": output, "output_name": output_name }), &regen_output, &regen_failed_pins)?,
                                                    )?;
                                                } else {
                                                    journal.event(
                                                        "step_finished",
                                                        with_failed_evidence(json!({ "node": id, "status": "needs_user", "question": crate::journal_question(&question), "findings": findings }), &regen_output, &regen_failed_pins)?,
                                                    )?;
                                                    return Err(EngineError::NeedsUser {
                                                        question_id: question.id.clone(),
                                                        question: Box::new(question),
                                                    });
                                                }
                                            }
                                        }
                                    }
                                    StepOutcome::NeedsUser { question, files } => {
                                        // The suspended attempt's own files are
                                        // pinned and journaled under `files`,
                                        // like the success path (E06): it
                                        // produced them before it asked, so a
                                        // resume restores them.
                                        const NO_OUTPUT: Option<serde_json::Value> = None;
                                        let file_pins = pin_attempt_files(&context, &files)?;
                                        journal.event(
                                            "step_finished",
                                            with_failed_evidence(json!({ "node": id, "status": "needs_user", "question": crate::journal_question(&question), "files": file_pins }), &NO_OUTPUT, &[])?,
                                        )?;
                                        return Err(EngineError::NeedsUser {
                                            question_id: question.id.clone(),
                                            question: Box::new(question),
                                        });
                                    }
                                    StepOutcome::NeedsConfirm { confirm, files } => {
                                        // The suspended attempt's own files are
                                        // pinned and journaled under `files`,
                                        // like the success path (E06).
                                        let file_pins = pin_attempt_files(&context, &files)?;
                                        journal.event(
                                            "confirm_request",
                                            json!({ "node": id, "confirm": confirm, "files": file_pins }),
                                        )?;
                                        return Err(EngineError::NeedsConfirm {
                                            confirm_id: confirm.id.clone(),
                                            confirm: Box::new(confirm),
                                        });
                                    }
                                }
                            }
                            Some(OnFail::Fail) | None => {
                                states.insert(id.clone(), NodeState::Failed(reason.clone()));
                                journal.event(
                                    "step_finished",
                                with_failed_evidence(json!({ "node": id, "status": "check_failed", "findings": findings, "reason": reason }), &failure_output, &failure_file_pins)?,
                                )?;
                            }
                        }
                    }
                    StepOutcome::NeedsUser { question, files } => {
                        // E06: direct suspensions use null/empty failed evidence,
                        // while `files` pins writes produced before the question.
                        const NO_OUTPUT: Option<serde_json::Value> = None;
                        let file_pins = pin_attempt_files(&context, &files)?;
                        journal.event(
                            "step_finished",
                            with_failed_evidence(
                                json!({ "node": id, "status": "needs_user", "question": crate::journal_question(&question), "files": file_pins }),
                                &NO_OUTPUT,
                                &[],
                            )?,
                        )?;
                        return Err(EngineError::NeedsUser {
                            question_id: question.id.clone(),
                            question: Box::new(question),
                        });
                    }
                    StepOutcome::NeedsConfirm { confirm, files } => {
                        // E06: the strict confirm_request schema carries produced
                        // file pins, but excludes failed-evidence keys.
                        let file_pins = pin_attempt_files(&context, &files)?;
                        journal.event(
                            "confirm_request",
                            json!({ "node": id, "confirm": confirm, "files": file_pins }),
                        )?;
                        return Err(EngineError::NeedsConfirm {
                            confirm_id: confirm.id.clone(),
                            confirm: Box::new(confirm),
                        });
                    }
                }
                progressed = true;
            }
            if states
                .values()
                .all(|state| !matches!(state, NodeState::Pending | NodeState::Running))
            {
                break;
            }
            if !progressed {
                return Err(StepError::failed("scheduler", "no runnable node remains").into());
            }
        }

        let mut failed: Vec<_> = states
            .iter()
            .filter_map(|(id, state)| match state {
                NodeState::Failed(reason) => Some(RunNodeFailureEventData {
                    path: NodePath::root(id),
                    failure: reason.clone(),
                }),
                _ => None,
            })
            .collect();
        // The elapsed gate also precedes failure finalization: settling a
        // failure after the deadline must record the overrun instead of
        // journaling an on-budget failure. The proximate causes are kept;
        // the elapsed breach is appended so settlement shows both (E11).
        // Only append when the terminal outcome isn't already determined:
        // a canceled checkpoint never appends an elapsed breach (E11), and
        // only an elapsed checkpoint appends, in either scope (a `Canceled`
        // checkpoint means the run already settled as canceled).
        if !failed.is_empty() {
            match context.run_checkpoint() {
                Ok(()) => {}
                Err(error @ EngineError::Step(
                    crate::StepError::ElapsedExceeded { limit_secs, .. }
                    | crate::StepError::ElapsedExpiredBeforeStart { limit_secs, .. },
                )) => {
                    failed.push(RunNodeFailureEventData {
                        path: NodePath::root("runtime"),
                        failure: FailureDetail {
                            message: format!("run elapsed budget exceeded before finalization (limit {limit_secs}s)"),
                            ..failure_detail_for_error(&error)
                        },
                    });
                }
                Err(EngineError::Canceled)
                | Err(EngineError::Step(crate::StepError::Cancelled)) => {
                    // The run already settled as canceled; do not append an
                    // elapsed breach on top of it (E11).
                }
                Err(_) => {
                    // Any other checkpoint failure (for example a poisoned
                    // lock) does not prove an elapsed overrun; keep the
                    // proximate failures without appending.
                }
            }
        }
        if !failed.is_empty() {
            // step_failed hooks observe the failures once during failed
            // settlement, before the final run_failed report. The failure
            // list is published under the reserved `hook_failures` step so a
            // hook template can render it.
            vars.set_step_output("hook_failures", json!({ "failures": &failed }));
            // Hook failures append without replacing the original cause; both
            // hooks observe the same original hook_failures output, in order.
            for event in ["step_failed", "run_failed"] {
                if let Err(error) = self
                    .run_hooks(&context, &journal, &mut vars, &mut budget, event)
                    .await
                {
                    let mut failure = failure_detail_for_error(&error);
                    failure.code = FailureCode::ExecutionFailed;
                    failed.push(RunNodeFailureEventData {
                        path: NodePath::root(format!("hook.{event}")),
                        failure,
                    });
                }
            }
            super::elapsed::close(&mut episode, &journal)?;
            journal.event(
                "run_finished",
                json!({ "status": "failed", "failures": failed }),
            )?;
            crate::release_terminal_reservations(&journal);
            // Distinct execution errors keep their classification (E11)
            // after hooks observed the failure (F07-01): hooks ran, the
            // journal shows the failure, but the caller still sees the
            // timeout/elapsed/budget error, not a joined generic failure.
            if let Some(error) = first_distinct_error {
                return Err(error);
            }
            return Err(EngineError::Failed(
                failed
                    .iter()
                    .map(|failure| format!("{}: {}", failure.path, failure.failure))
                    .collect::<Vec<_>>()
                    .join("; "),
            ));
        }

        // Final deadline gate: a long last step that overran the elapsed
        // budget without hitting a checkpoint must not settle success.
        // Elapsed is hard (Instant-based); token/cost are checkpoint-only
        // by design and enforced at attempt entry (E11). The original
        // error propagates (not folded into a generic failure) so the
        // run keeps its ElapsedExceeded/Canceled code for settlement and
        // observability (E11).
        context.run_checkpoint()?;
        self.run_hooks(&context, &journal, &mut vars, &mut budget, "run_succeeded")
            .await?;
        sync_live_outcomes(&mut vars, &journal);
        let collection_limits = context.read_bounds.output.with_scan_limit(
            &context.contract.manifest.runtime,
            &context.contract.operational_limits,
        )?;
        let outputs = collect_outputs_with_limits(
            &context.workspace,
            &context.contract.manifest,
            &vars,
            &context.templates,
            collection_limits,
        )?;
        write_output_manifest_with_bounds(
            &metadata_dir,
            &outputs,
            context.read_bounds.output,
        )?;
        for artifact in &outputs.artifacts {
            journal.event("artifact", artifact)?;
        }
        super::elapsed::close(&mut episode, &journal)?;
        #[cfg(feature = "test-support")]
        crate::test_support::pause_before_success_commit(&metadata_dir).await;
        journal.event("run_finished", json!({ "status": "success" }))?;
        crate::release_terminal_reservations(&journal);
        Ok(outputs)
        }.await;
        // Bounded normal retirement: clean only this run's tree. Failures
        // preserve the binding for the next reconciliation and are returned
        // visibly rather than treating a generated artifact as cleanup proof.
        if let Some(scope) = host_scope.as_ref() {
            crate::host_cgroup::retire_host_scope(&metadata_dir, scope).map_err(|error| {
                EngineError::Failed(format!(
                    "host-cgroup retirement failed; binding retained: {error}"
                ))
            })?;
        }
        super::elapsed::close(&mut episode, &journal)?;
        result
    }
}

fn is_budget_exhaustion(error: &EngineError) -> bool {
    matches!(
        error,
        EngineError::Step(
            StepError::BudgetExceeded { .. } | StepError::GlobalStepBudgetExceeded { .. }
        )
    )
}

fn is_elapsed_exhaustion(error: &EngineError) -> bool {
    matches!(
        error,
        EngineError::Step(
            StepError::ElapsedExceeded { .. } | StepError::ElapsedExpiredBeforeStart { .. }
        )
    )
}

fn is_failure_settlement_event(event: &str) -> bool {
    matches!(event, "step_failed" | "run_failed")
}

/// Keep typed classification/resource facts through failure hooks and settlement
/// instead of joining them into a generic failure (F07+E11).
fn is_distinct_execution_error(error: &EngineError) -> bool {
    is_budget_exhaustion(error)
        || is_elapsed_exhaustion(error)
        || matches!(
            error,
            EngineError::Step(
                StepError::TimedOut { .. }
                    | StepError::ProviderContextExhausted { .. }
                    | StepError::LocalResourceExhausted { .. }
                    | StepError::Refused { .. }
            )
        )
}

fn hook_policy_name(policy: HookErrorPolicy) -> &'static str {
    match policy {
        HookErrorPolicy::Fail => "fail",
        HookErrorPolicy::Warn => "warn",
    }
}

#[cfg(test)]
pub(crate) fn remaining_elapsed_secs(
    limit_secs: u64,
    started_at: Option<&str>,
    execution_started: bool,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<u64, EngineError> {
    wall_elapsed(limit_secs, started_at, execution_started, now)
        .map(|(_, used)| limit_secs.saturating_sub(used.as_secs()))
}
// Queue/HITL time counts. Tolerated future skew clamps to zero; larger skew or
// missing execution identity refuses resume. Live enforcement is monotonic only.
fn wall_elapsed(
    limit_secs: u64,
    started_at: Option<&str>,
    execution_started: bool,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<(std::time::Duration, std::time::Duration), EngineError> {
    const FUTURE_TOLERANCE_SECS: i64 = 5;
    let elapsed = match started_at {
        Some(started) => {
            let started = chrono::DateTime::parse_from_rfc3339(started).map_err(|error| {
                EngineError::Failed(format!(
                    "cannot parse durable budget start `{started}`: {error}"
                ))
            })?;
            let delta_ms = now.signed_duration_since(started).num_milliseconds();
            if delta_ms < -FUTURE_TOLERANCE_SECS * 1000 {
                return Err(EngineError::Failed(format!(
                    "durable budget start `{started}` is more than {FUTURE_TOLERANCE_SECS}s in the future; refusing resume"
                )));
            }
            now.signed_duration_since(started)
                .to_std()
                .unwrap_or_default()
        }
        None => {
            if execution_started {
                return Err(EngineError::Failed(
                    "cannot safely resume: journal started execution without a durable budget start"
                        .into(),
                ));
            }
            std::time::Duration::ZERO
        }
    };
    Ok((
        std::time::Duration::from_secs(limit_secs).saturating_sub(elapsed),
        elapsed,
    ))
}

#[cfg(test)]
mod elapsed_tests {
    use super::remaining_elapsed_secs;

    fn now() -> chrono::DateTime<chrono::Utc> {
        chrono::Utc::now()
    }

    #[tokio::test(start_paused = true)]
    async fn wall_elapsed_preserves_fractional_deadline_and_queue_overrun() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:02:05.123456789Z")
            .unwrap()
            .to_utc();
        let (remaining, used) =
            super::wall_elapsed(60, Some("2026-01-01T00:00:00Z"), false, now).unwrap();
        assert_eq!(remaining, std::time::Duration::ZERO);
        assert_eq!(used, std::time::Duration::new(125, 123456789));
        let measured_at = tokio::time::Instant::now();
        let clock = crate::ElapsedClock {
            deadline: measured_at,
            measured_at,
            used,
        };
        tokio::time::advance(std::time::Duration::from_nanos(1)).await;
        let error = crate::engine::checkpoint_scope(
            &tokio_util::sync::CancellationToken::new(),
            Some((clock, 60)),
            crate::engine::CheckpointScope::Run,
        )
        .unwrap_err();
        let detail =
            crate::engine::types::failure_detail_for_error(&crate::EngineError::Step(error));
        assert_eq!(
            detail.exhaustion.unwrap(),
            model::BudgetExhaustion::elapsed(std::time::Duration::new(125, 123456790), 60)
        );
        let (remaining, used) =
            super::wall_elapsed(126, Some("2026-01-01T00:00:00Z"), false, now).unwrap();
        assert_eq!(remaining, std::time::Duration::new(0, 876_543_211));
        let measured_at = tokio::time::Instant::now();
        let clock = crate::ElapsedClock {
            deadline: measured_at + remaining,
            measured_at,
            used,
        };
        let checkpoint = || {
            crate::engine::checkpoint_scope(
                &tokio_util::sync::CancellationToken::new(),
                Some((clock, 126)),
                crate::engine::CheckpointScope::Run,
            )
        };
        tokio::time::advance(remaining).await;
        assert!(checkpoint().is_ok());
        tokio::time::advance(std::time::Duration::from_nanos(1)).await;
        assert!(matches!(
            checkpoint(),
            Err(crate::StepError::ElapsedExpiredBeforeStart { limit_secs: 126, used })
                if used == std::time::Duration::new(126, 1)
        ));
    }

    #[test]
    fn fresh_run_gets_the_full_budget() {
        assert_eq!(
            remaining_elapsed_secs(60, None, false, now()).expect("fresh run"),
            60
        );
    }

    #[test]
    fn resumed_run_subtracts_durable_elapsed_time() {
        let started = (now() - chrono::Duration::seconds(25)).to_rfc3339();
        assert_eq!(
            remaining_elapsed_secs(60, Some(&started), true, now()).expect("resumed run"),
            35
        );
    }

    #[test]
    fn future_start_beyond_tolerance_is_refused_not_widened() {
        // E11: a durable start beyond the 5 s clock-skew tolerance must not
        // widen the deadline via `max(0)`.
        let started = (now() + chrono::Duration::seconds(3600)).to_rfc3339();
        assert!(
            remaining_elapsed_secs(60, Some(&started), true, now()).is_err(),
            "a future durable start must refuse resume"
        );
        let just_over = (now() + chrono::Duration::seconds(10)).to_rfc3339();
        assert!(
            remaining_elapsed_secs(60, Some(&just_over), true, now()).is_err(),
            "10 s in the future exceeds the 5 s tolerance and must refuse resume"
        );
    }

    #[test]
    fn small_future_skew_clamps_to_zero_elapsed() {
        // E11: clock skew within the 5 s tolerance clamps to zero elapsed
        // (full budget), never negative.
        let skewed = (now() + chrono::Duration::seconds(5)).to_rfc3339();
        assert_eq!(
            remaining_elapsed_secs(60, Some(&skewed), true, now()).expect("tolerated skew"),
            60
        );
    }

    #[test]
    fn queue_time_and_hitl_suspension_consume_the_elapsed_budget() {
        // E11: the durable start is queue-inclusive and suspension time is
        // not deducted. A run queued 50 s ago with a 60 s budget resumes
        // with 10 s left even if execution only just began and a HITL
        // prompt is still pending: neither queueing nor waiting pauses the
        // clock.
        let started = (now() - chrono::Duration::seconds(50)).to_rfc3339();
        assert_eq!(
            remaining_elapsed_secs(60, Some(&started), true, now()).expect("resumed run"),
            10
        );
        let queued_long_ago = (now() - chrono::Duration::seconds(3600)).to_rfc3339();
        assert_eq!(
            remaining_elapsed_secs(60, Some(&queued_long_ago), true, now())
                .expect("exhausted budget saturates"),
            0
        );
    }

    #[test]
    fn started_execution_without_a_start_is_refused() {
        // E11: resuming execution history with no durable start must not
        // restart with a fresh full budget.
        assert!(
            remaining_elapsed_secs(60, None, true, now()).is_err(),
            "execution history without a start must refuse resume"
        );
    }

    #[test]
    fn unparseable_start_is_refused() {
        assert!(remaining_elapsed_secs(60, Some("not-a-time"), true, now()).is_err());
    }
}
