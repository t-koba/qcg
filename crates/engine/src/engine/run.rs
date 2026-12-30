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
        mut options: RunOptions,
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
            options.event_sender.take(),
            bounds,
            audit_policy,
            audit_limits,
        )?;
        let mut replay = JournalReplay::from_state(journal.state());
        let (run_id, step_budget_baseline, inherited_steps) =
            self.admit_replayed_run(&contract, &replay, requested_run_id, &metadata_dir)?;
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
        let elapsed_deadline =
            Self::open_elapsed_budget(&contract, &journal, &replay, mode, &mut episode)?;
        // Every ordinary return (including setup errors, HITL and cancellation)
        // closes here. Terminal/yield records close explicitly before publication.
        let result = async {
            if mode == policy::ElapsedBudgetMode::ActiveExecution {
                startup_sweep(&workspace, &metadata_dir)?;
            }
            // The context owns the caller's options and contract, so the
            // option values still read below are captured before the hand-off.
            let max_total_steps = options.max_total_steps;
            let max_parallel_steps = options.max_parallel_steps.max(1);
            let scheduler_yield = options.scheduler_yield.clone();
            let context = self.build_run_context(
                contract,
                options,
                &mut replay,
                &run_id,
                &metadata_dir,
                workspace,
                bounds,
                elapsed_deadline,
                &host_scope,
            )?;
            let (materialized_inputs, resume) = Self::prepare_reentry(
                &context,
                &journal,
                &replay,
                inputs,
                &run_id,
                mode,
                &step_budget_baseline,
            )
            .await?;

            let mut vars = if resume {
                let mut vars = replay.state.vars.clone();
                vars.set_inputs(materialized_inputs);
                vars
            } else {
                ValueBag::with_inputs(materialized_inputs)
            };
            vars.set_expression_expansion_limit_bytes(
                context
                    .contract
                    .operational_limits
                    .max_expression_expansion_bytes,
            )
            .map_err(EngineError::Failed)?;
            vars.read_recorder().set_byte_limit(
                context
                    .contract
                    .manifest
                    .runtime
                    .journal_event_limit_bytes
                    .unwrap_or(policy::DEFAULT_MAX_JOURNAL_EVENT_BYTES),
            );
            let journal = journal.with_read_recorder(vars.read_recorder())?;
            let mut budget = BudgetTracker::new(
                max_total_steps.min(context.contract.manifest.budget.max_steps),
                inherited_steps,
            );
            let mut states = self.restore_replayed_state(&context, &journal, &replay)?;
            self.run_hooks(&context, &journal, &mut vars, &mut budget, "run_started")
                .await?;

            let first_distinct_error = self
                .schedule_nodes(
                    &context,
                    &journal,
                    &mut vars,
                    &mut budget,
                    &mut states,
                    &mut replay,
                    &scheduler_yield,
                    max_parallel_steps,
                    &mut episode,
                )
                .await?;

            self.settle_failed_run(
                &context,
                &journal,
                &mut vars,
                &mut budget,
                &states,
                &mut episode,
                first_distinct_error,
            )
            .await?;

            self.finish_successful_run(
                &context,
                &journal,
                &mut vars,
                &mut budget,
                &metadata_dir,
                &mut episode,
            )
            .await
        }
        .await;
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

    #[test]
    fn wall_elapsed_reports_subsecond_queue_overrun() {
        // E11: a run queued past its wall-clock budget overruns immediately,
        // and its exact elapsed duration (subseconds included) stays visible.
        let now = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:02:05.123456789Z")
            .unwrap()
            .to_utc();
        let (remaining, used) =
            super::wall_elapsed(60, Some("2026-01-01T00:00:00Z"), false, now).unwrap();
        assert_eq!(remaining, std::time::Duration::ZERO);
        assert_eq!(used, std::time::Duration::new(125, 123456789));
    }

    #[tokio::test(start_paused = true)]
    async fn wall_elapsed_fractional_deadline_expires_after_the_remaining_nanoseconds() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:02:05.123456789Z")
            .unwrap()
            .to_utc();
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
        assert!(
            checkpoint().is_ok(),
            "the deadline expires strictly after the exact remaining duration"
        );
        tokio::time::advance(std::time::Duration::from_nanos(1)).await;
        assert!(matches!(
            checkpoint(),
            Err(crate::StepError::ElapsedExpiredBeforeStart { limit_secs: 126, used })
                if used == std::time::Duration::new(126, 1)
        ));
    }

    #[test]
    fn fresh_run_gets_the_full_budget() {
        let at = now();
        assert_eq!(
            remaining_elapsed_secs(60, None, false, at).expect("fresh run"),
            60
        );
    }

    #[test]
    fn resumed_run_subtracts_durable_elapsed_time() {
        let at = now();
        let started = (at - chrono::Duration::seconds(25)).to_rfc3339();
        assert_eq!(
            remaining_elapsed_secs(60, Some(&started), true, at).expect("resumed run"),
            35
        );
    }

    #[test]
    fn future_start_beyond_tolerance_is_refused_not_widened() {
        // E11: a durable start beyond the 5 s clock-skew tolerance must not
        // widen the deadline via `max(0)`.
        let at = now();
        for (case, ahead_secs) in [("far future", 3600), ("just over tolerance", 10)] {
            let started = (at + chrono::Duration::seconds(ahead_secs)).to_rfc3339();
            let error = remaining_elapsed_secs(60, Some(&started), true, at).expect_err(case);
            let parsed = chrono::DateTime::parse_from_rfc3339(&started).unwrap();
            let expected = format!(
                "durable budget start `{parsed}` is more than 5s in the future; refusing resume"
            );
            assert!(
                matches!(&error, crate::EngineError::Failed(message) if *message == expected),
                "{case}: expected refusal, got {error:?}"
            );
        }
    }

    #[test]
    fn small_future_skew_clamps_to_zero_elapsed() {
        // E11: clock skew within the 5 s tolerance clamps to zero elapsed
        // (full budget), never negative.
        let at = now();
        let skewed = (at + chrono::Duration::seconds(5)).to_rfc3339();
        assert_eq!(
            remaining_elapsed_secs(60, Some(&skewed), true, at).expect("tolerated skew"),
            60
        );
    }

    #[test]
    fn durable_start_charges_queue_and_suspension_time_until_saturated() {
        // E11: the durable start is queue-inclusive and suspension time is
        // not deducted; elapsed time never yields a negative budget.
        let at = now();
        for (case, elapsed_secs, expected) in [
            ("queued or suspended", 50, 10),
            ("long overrun saturates", 3600, 0),
        ] {
            let started = (at - chrono::Duration::seconds(elapsed_secs)).to_rfc3339();
            assert_eq!(
                remaining_elapsed_secs(60, Some(&started), true, at).expect(case),
                expected,
                "{case}"
            );
        }
    }

    #[test]
    fn started_execution_without_a_start_is_refused() {
        // E11: resuming execution history with no durable start must not
        // restart with a fresh full budget.
        let error = remaining_elapsed_secs(60, None, true, now())
            .expect_err("execution history without a start must refuse resume");
        assert!(
            matches!(
                &error,
                crate::EngineError::Failed(message)
                    if message == "cannot safely resume: journal started execution without a durable budget start"
            ),
            "execution history without a start must refuse resume: {error:?}"
        );
    }

    #[test]
    fn unparseable_start_is_refused() {
        let error = remaining_elapsed_secs(60, Some("not-a-time"), true, now())
            .expect_err("an unparseable durable start must refuse resume");
        assert!(
            matches!(
                &error,
                crate::EngineError::Failed(message)
                    if message.starts_with("cannot parse durable budget start `not-a-time`: ")
            ),
            "an unparseable durable start must report its parse refusal: {error:?}"
        );
    }
}

mod admission;
mod completion;
mod context;
mod elapsed_budget;
mod reentry;
mod replay_state;
mod scheduler;
mod settlement;
