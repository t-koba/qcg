use super::*;

impl RunState {
    pub(super) fn apply_run_admission(
        &mut self,
        event: &Value,
        kind: &str,
    ) -> Result<(), crate::JournalError> {
        let mode = event
            .get("elapsed_budget_mode")
            .ok_or_else(|| crate::JournalError::InvalidEvent("missing elapsed_budget_mode".into()))
            .and_then(|value| {
                serde_json::from_value::<policy::ElapsedBudgetMode>(value.clone())
                    .map_err(crate::JournalError::from)
            })?;
        if self.budget.started_at.is_some() && self.budget.elapsed_budget_mode != mode {
            return Err(crate::JournalError::InvalidEvent(
                "elapsed budget mode changed within lineage".into(),
            ));
        }
        // The first identity is also the atomic zero/closed ledger. Never
        // reconstruct a missing ledger once identity/execution exists:
        // a requeue or fork must preserve the inherited consumption.
        if mode == policy::ElapsedBudgetMode::ActiveExecution && self.budget.elapsed.is_none() {
            if self.contract_sha256.is_some()
                || self.budget.started_at.is_some()
                || self.execution_started
            {
                return Err(crate::JournalError::InvalidEvent(
                    "missing active ledger after identity".into(),
                ));
            }
            self.budget.elapsed = Some(api::ElapsedAccountedEventData {
                active_nanoseconds: 0,
                active_started_at: None,
            });
        }
        self.budget.elapsed_budget_mode = mode;
        // A different run id in the same journal is only a fork, and
        // only when the admission names the run it forked from.
        if let (Some(previous), Some(next)) = (
            self.run_id.as_deref(),
            event.get("run_id").and_then(Value::as_str),
        ) && previous != next
            && event.get("parent_run_id").and_then(Value::as_str) != Some(previous)
        {
            return Err(crate::JournalError::InvalidEvent(format!(
                "admission for `{next}` does not name `{previous}` as its parent"
            )));
        }
        self.run_id = event
            .get("run_id")
            .and_then(Value::as_str)
            .map(str::to_string);
        let package = event.get("package_sha256").and_then(Value::as_str);
        if self.package_sha256.is_some() && self.package_sha256.as_deref() != package {
            return Err(crate::JournalError::InvalidEvent(
                "generator package identity changed within lineage".into(),
            ));
        }
        self.package_sha256 = package.map(str::to_string);
        self.generator_path = event
            .get("generator_path")
            .and_then(Value::as_str)
            .map(str::to_string);
        self.contract_sha256 = event
            .get("contract_sha256")
            .and_then(Value::as_str)
            .map(str::to_string);
        if self.generator_id.is_none() {
            self.generator_id = event
                .get("generator")
                .and_then(Value::as_str)
                .map(|generator| {
                    generator
                        .split_once('@')
                        .map(|(id, _)| id.to_string())
                        .unwrap_or_else(|| generator.to_string())
                });
        }
        if let Some(inputs) = event.get("inputs").and_then(Value::as_object) {
            let inputs = inputs
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<BTreeMap<_, _>>();
            self.inputs = Some(inputs.clone());
            self.vars = ValueBag::with_inputs(inputs);
        }
        self.terminal = None;
        // Wall-clock elapsed start (E11): the first queued or started
        // event stamps this clock. WallClock mode charges queue and
        // HITL wait time; ActiveExecution mode instead enforces from
        // its durable episode ledger. Later identity events never
        // move this stamp, and WallClock enforcement uses a monotonic
        // deadline seeded from it.
        if self.budget.started_at.is_none() {
            self.budget.started_at = event.get("ts").and_then(Value::as_str).map(str::to_string);
        }
        // Pre-provided answers and confirmations ride on run_queued
        // for unattended runs; later events win on the same key.
        if kind == "run_queued" {
            if let Some(priority) = event.get("priority").and_then(Value::as_i64) {
                self.priority =
                    i32::try_from(priority.clamp(i64::from(i32::MIN), i64::from(i32::MAX)))
                        .unwrap_or_default();
            }
            self.parent_run_id = event
                .get("parent_run_id")
                .and_then(Value::as_str)
                .map(str::to_string);
            if event.get("step_budget_baseline").is_some() {
                return Err(crate::JournalError::InvalidEvent(
                    "run_queued cannot establish a step-budget baseline".into(),
                ));
            }
            // Requeue order survives restarts. Preemption may
            // carry a preserved `queued_at` key; otherwise the actual
            // event timestamp becomes the new key (C04).
            self.queued_at = event
                .get("queued_at")
                .and_then(Value::as_str)
                .or_else(|| event.get("ts").and_then(Value::as_str))
                .map(str::to_string);
            if let Some(map) = event.get("answers").and_then(Value::as_object) {
                for (key, value) in map {
                    self.answers.insert(key.clone(), value.clone());
                }
            }
            if let Some(map) = event.get("confirmations").and_then(Value::as_object) {
                for (key, value) in map {
                    if let Some(approved) = value.as_bool() {
                        self.confirmations.insert(key.clone(), approved);
                    }
                }
            }
        }
        if kind == "run_started" {
            self.apply_step_budget_baseline(event)?;
            self.execution_started = true;
        }
        if let Some(labels) = event.get("labels").and_then(Value::as_object) {
            self.labels = labels
                .iter()
                .filter_map(|(key, value)| {
                    value.as_str().map(|value| (key.clone(), value.to_string()))
                })
                .collect();
        }
        Ok(())
    }

    pub(super) fn apply_run_resumed(&mut self, event: &Value) -> Result<(), crate::JournalError> {
        self.apply_step_budget_baseline(event)?;
        self.terminal = None;
        Ok(())
    }

    pub(super) fn apply_step_retry(&mut self, kind: &str) -> Result<(), crate::JournalError> {
        Err(crate::JournalError::InvalidEvent(format!(
            "{kind} without step_budget_baseline"
        )))
    }

    pub(super) fn apply_step_started(&mut self) -> Result<(), crate::JournalError> {
        // Budget counters overflow fail closed: saturating would
        // silently undercount durable stats, and wrapping would fork
        // budget enforcement (E13).
        self.budget.steps_executed =
            self.budget.steps_executed.checked_add(1).ok_or_else(|| {
                crate::JournalError::InvalidEvent("executed step count overflowed".into())
            })?;
        Ok(())
    }

    pub(super) fn apply_elapsed_accounted(
        &mut self,
        event: &Value,
    ) -> Result<(), crate::JournalError> {
        if self.budget.elapsed_budget_mode != policy::ElapsedBudgetMode::ActiveExecution
            || self.run_id.is_none()
        {
            return Err(crate::JournalError::InvalidEvent(
                "active ledger without active identity".into(),
            ));
        }
        let next: api::ElapsedAccountedEventData = serde_json::from_value(serde_json::json!({
            "active_nanoseconds": event.get("active_nanoseconds").ok_or_else(|| crate::JournalError::InvalidEvent("missing active total".into()))?,
            "active_started_at": event.get("active_started_at").ok_or_else(|| crate::JournalError::InvalidEvent("missing active anchor".into()))?,
        }))?;
        if let Some(anchor) = &next.active_started_at {
            chrono::DateTime::parse_from_rfc3339(anchor)
                .map_err(|_| crate::JournalError::InvalidEvent("invalid active anchor".into()))?;
        }
        let legal = match &self.budget.elapsed {
            None => false,
            Some(previous) => match (&previous.active_started_at, &next.active_started_at) {
                (None, Some(_)) => next.active_nanoseconds == previous.active_nanoseconds,
                (Some(_), None) => next.active_nanoseconds >= previous.active_nanoseconds,
                _ => false,
            },
        };
        if !legal {
            return Err(crate::JournalError::InvalidEvent(
                "illegal active ledger transition".into(),
            ));
        }
        self.budget.elapsed = Some(next);
        Ok(())
    }

    pub(super) fn apply_budget_charged(
        &mut self,
        event: &Value,
    ) -> Result<(), crate::JournalError> {
        // Durable budget delta (F13): live and recovery share this
        // counter. Observational `steps_executed` stays separate.
        // A present-but-mistyped amount fails closed instead of
        // silently charging a default: the journal is the budget.
        let amount = match event.get("amount") {
            None => 1_usize,
            Some(value) => value
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| {
                    crate::JournalError::InvalidEvent(
                        "budget_charged amount must be a non-negative integer".into(),
                    )
                })?,
        };
        self.budget.has_budget_charges = true;
        self.budget.budget_charged =
            self.budget
                .budget_charged
                .checked_add(amount)
                .ok_or_else(|| {
                    crate::JournalError::InvalidEvent("budget charge count overflowed".into())
                })?;
        Ok(())
    }

    pub(super) fn apply_llm_call(&mut self, event: &Value) -> Result<(), crate::JournalError> {
        self.fold_llm_usage(event, false)?;
        if let Some(tokens) = event.get("failed_retry_tokens") {
            self.fold_llm_token_usage(tokens, "llm_call")?;
        }
        let cost = event
            .get("cost_microusd")
            .ok_or_else(|| {
                crate::JournalError::InvalidEvent(
                    "llm_call event is missing `cost_microusd`".into(),
                )
            })?
            .as_u64()
            .ok_or_else(|| crate::JournalError::InvalidEvent("invalid cost counter".into()))?;
        if event.get("failed_retry_cost_microusd").is_some()
            && event.get("failed_retry_tokens").is_none()
        {
            return Err(crate::JournalError::InvalidEvent(
                "failed retry cost requires known failed retry tokens".into(),
            ));
        }
        let failed_retry_cost = event
            .get("failed_retry_cost_microusd")
            .map(|value| {
                value.as_u64().ok_or_else(|| {
                    crate::JournalError::InvalidEvent("invalid failed retry cost counter".into())
                })
            })
            .transpose()?
            .unwrap_or(0);
        self.budget.cost_microusd = self
            .budget
            .cost_microusd
            .checked_add(cost)
            .and_then(|total| total.checked_add(failed_retry_cost))
            .ok_or_else(|| crate::JournalError::InvalidEvent("cost counter overflowed".into()))?;
        Ok(())
    }

    pub(super) fn apply_llm_route_failed(
        &mut self,
        event: &Value,
    ) -> Result<(), crate::JournalError> {
        // Settle usage-bearing failed attempts exactly once: their
        // tokens and journaled charge join the run budget alongside
        // successful calls. Token-less failures stay budget-neutral,
        // and a missing charge stays unpriced (flagged by `runs
        // costs`) rather than failing the original route error.
        // On `llm_call`, known `failed_retry_tokens` and their optional
        // per-attempt-priced charge fold alongside the successful response.
        if event.get("tokens").is_some() {
            let calls_before = self.budget.llm_calls;
            self.fold_llm_usage(event, false).map_err(|error| {
                // Attribute token-shape failures to the failed route so
                // a corrupt `llm_route_failed` cannot masquerade as a
                // corrupt `llm_call` in diagnostics.
                crate::JournalError::InvalidEvent(
                    error.to_string().replace("llm_call", "llm_route_failed"),
                )
            })?;
            // `fold_llm_usage` counted this usage-bearing failure as a
            // call; keep that accounting (it proves provider billing).
            debug_assert_eq!(self.budget.llm_calls, calls_before.saturating_add(1));
            if let Some(cost) = event.get("cost_microusd") {
                let cost = cost.as_u64().ok_or_else(|| {
                    crate::JournalError::InvalidEvent(
                        "invalid cost counter in llm_route_failed".into(),
                    )
                })?;
                self.budget.cost_microusd =
                    self.budget.cost_microusd.checked_add(cost).ok_or_else(|| {
                        crate::JournalError::InvalidEvent("cost counter overflowed".into())
                    })?;
            }
        }
        Ok(())
    }

    pub(super) fn apply_llm_cost_unresolved(
        &mut self,
        event: &Value,
    ) -> Result<(), crate::JournalError> {
        for field in ["node", "provider", "model"] {
            if event
                .get(field)
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
            {
                return Err(crate::JournalError::InvalidEvent(format!(
                    "unresolved LLM cost event requires `{field}`"
                )));
            }
        }
        if !matches!(
            event.get("liability").and_then(Value::as_str),
            Some("actual_cost_unrepresentable" | "retry_usage_unrepresentable")
        ) {
            return Err(crate::JournalError::InvalidEvent(
                "unresolved LLM cost event has an invalid liability marker".into(),
            ));
        }
        self.fold_llm_usage(event, true)?;
        self.budget.unresolved_llm_cost = true;
        Ok(())
    }

    pub(super) fn apply_agent_file_changes(
        &mut self,
        event: &Value,
    ) -> Result<(), crate::JournalError> {
        let parsed = api::RunEvent::from_flat(event).map_err(crate::JournalError::InvalidEvent)?;
        parsed.path.ok_or_else(|| {
            crate::JournalError::InvalidEvent("agent file changes require a node".into())
        })?;
        let api::RunEventData::AgentFileChanges(changes) = parsed.data else {
            return Err(crate::JournalError::InvalidEvent(
                "invalid agent file changes".into(),
            ));
        };
        if changes
            .removed_files
            .iter()
            .chain(&changes.written_files)
            .any(|path| !policy::is_safe_relative_path(path))
        {
            return Err(crate::JournalError::InvalidEvent(
                "unsafe agent file-change path".into(),
            ));
        }
        for path in changes.removed_files {
            self.latest_file_pins.remove(&path);
            self.removed_files.insert(path);
        }
        for path in changes.written_files {
            self.removed_files.remove(&path);
        }
        Ok(())
    }

    pub(super) fn apply_agent_checkpoint(&mut self, event: &Value) {
        if let (Some(path), Some(checkpoint)) = (
            event.get("node").and_then(Value::as_str),
            event.get("checkpoint").cloned(),
        ) {
            // Checkpoints carry continuation data, not workspace truth.
            // Only file-change events and new pins supersede removals.
            self.checkpoints.insert(NodePath::root(path), checkpoint);
        }
    }

    pub(super) fn apply_state_patched(&mut self, event: &Value) -> Result<(), crate::JournalError> {
        if let Some(values) = event.get("inputs").and_then(Value::as_object) {
            let values = values
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<BTreeMap<_, _>>();
            if let Some(inputs) = self.inputs.as_mut() {
                inputs.extend(values.clone());
            }
            self.vars.patch_inputs(values);
        }
        if let Some(values) = event.get("step_outputs").and_then(Value::as_object) {
            self.vars.patch_step_outputs(
                values
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            );
        }
        if let Some(values) = event.get("step_statuses").and_then(Value::as_object) {
            let values = values
                .iter()
                .map(|(key, value)| value.as_str().map(|value| (key.clone(), value.to_string())))
                .collect::<Option<BTreeMap<_, _>>>()
                .ok_or_else(|| {
                    crate::JournalError::InvalidEvent("state patch statuses must be strings".into())
                })?;
            self.vars.patch_step_statuses(values);
        }
        Ok(())
    }

    pub(super) fn apply_parallel_join(
        &mut self,
        event: &Value,
        kind: &str,
    ) -> Result<(), crate::JournalError> {
        let class = event["classification"].as_str().unwrap_or("");
        let unreported = !matches!(
            class,
            "completed_success"
                | "completed_terminal"
                | "interaction_pending"
                | "task_error"
                | "agent_continuation"
        );
        if !unreported && kind != "parallel_task_joined" {
            let owner = event["iteration"].as_str().ok_or_else(|| {
                crate::JournalError::InvalidEvent("foreach iteration is required".into())
            })?;
            let mut fact = event.clone();
            for key in ["t", "ts", "run_id", "trace_id", "span_id", "parent_span_id"] {
                fact.as_object_mut().expect("journal object").remove(key);
            }
            self.foreach_reports.insert(owner.to_string(), fact);
            let resumable = matches!(event["outcome"].as_str(), Some("needs_user") if event["question_id"].is_string()) // legacy terminal without reusable `result` refuses replay
                || matches!(event["outcome"].as_str(), Some("needs_confirm") if event["confirm_id"].is_string());
            if event.get("result").is_none()
                && (class == "task_error" || class == "completed_terminal" && !resumable)
            {
                self.unresolved_tasks
                    .insert(owner.to_string(), event.clone());
            }
        }
        if unreported {
            let owner = if kind != "parallel_task_joined" {
                &event["iteration"]
            } else {
                &event["node"]
            };
            let owner = owner
                .as_str()
                .filter(|_| event["node"].is_string())
                .ok_or_else(|| {
                    crate::JournalError::InvalidEvent("unreported task owner is required".into())
                })?;
            self.unresolved_tasks
                .insert(owner.to_string(), event.clone());
        }
        Ok(())
    }

    pub(super) fn apply_step_skipped(&mut self, event: &Value) -> Result<(), crate::JournalError> {
        self.budget.steps_skipped = self.budget.steps_skipped.checked_add(1).ok_or_else(|| {
            crate::JournalError::InvalidEvent("skipped step count overflowed".into())
        })?;
        if let Some(path) = event.get("node").and_then(Value::as_str) {
            let reason = failure_detail(event, FailureCode::ExecutionFailed, "step was skipped")?;
            self.nodes.insert(
                NodePath::root(path),
                NodeOutcome::Skipped {
                    reason: reason.clone(),
                },
            );
            self.retire_interaction(path);
            let serialized_reason = failure_value(&reason)?;
            self.vars
                .set_step_outcome(path, "skipped", Some(serialized_reason));
        }
        Ok(())
    }

    pub(super) fn apply_repair_attempt_started(&mut self) -> Result<(), crate::JournalError> {
        self.budget.repair_attempts =
            self.budget.repair_attempts.checked_add(1).ok_or_else(|| {
                crate::JournalError::InvalidEvent("repair attempt count overflowed".into())
            })?;
        Ok(())
    }

    pub(super) fn apply_regenerate_attempt_started(&mut self) -> Result<(), crate::JournalError> {
        self.budget.regenerate_attempts = self
            .budget
            .regenerate_attempts
            .checked_add(1)
            .ok_or_else(|| {
                crate::JournalError::InvalidEvent("regenerate attempt count overflowed".into())
            })?;
        Ok(())
    }

    pub(super) fn apply_resource(&mut self, event: &Value) {
        if let (Some(name), Some(digest)) = (
            event.get("name").and_then(Value::as_str),
            event.get("sha256").and_then(Value::as_str),
        ) {
            self.resource_pins
                .insert(name.to_string(), digest.to_string());
        }
    }

    pub(super) fn apply_interaction_pending(
        &mut self,
        event: &Value,
        kind: &str,
    ) -> Result<(), crate::JournalError> {
        // A confirmation's pins fold like a suspended step's.
        if kind == "confirm_request" && event.get("files").is_some() && event.get("node").is_some()
        {
            let mut suspended_step = event.clone();
            suspended_step["status"] = Value::String("needs_confirm".into());
            self.apply_step_finished(&suspended_step)?;
        }
        self.install_interaction(event, kind == "confirm_request")?;
        Ok(())
    }

    pub(super) fn apply_interaction_answered(
        &mut self,
        event: &Value,
        kind: &str,
    ) -> Result<(), crate::JournalError> {
        self.queued_at = event
            .get("queued_at")
            .and_then(Value::as_str)
            .or_else(|| event.get("ts").and_then(Value::as_str))
            .map(str::to_string);
        // Accepted responses remove only their own typed interaction.
        let id_key = if kind == "user_answered" {
            "question_id"
        } else {
            "confirmation_id"
        };
        let id = event.get(id_key).and_then(Value::as_str).ok_or_else(|| {
            crate::JournalError::InvalidEvent(format!("{kind} {id_key} is required"))
        })?;
        if kind == "user_answered" {
            let values = event.get("values").cloned().ok_or_else(|| {
                crate::JournalError::InvalidEvent("user_answered values are required".into())
            })?;
            use crate::mcp_url_pending::{ANSWER_COMMITMENT, active_descriptor};
            let private = active_descriptor(self, id);
            let url_consent =
                private.is_some_and(|(_, descriptor)| descriptor["url_consent"] == true);
            if let Some(commitment) = event.get(ANSWER_COMMITMENT) {
                let invalid = || {
                    crate::JournalError::InvalidEvent(
                        "invalid private MCP answer commitment".into(),
                    )
                };
                if private.is_none() || self.answers.contains_key(id) {
                    return Err(invalid());
                }
                self.private_mcp_answer_commitments.insert(
                    id.to_owned(),
                    serde_json::from_value(commitment.clone()).map_err(|_| invalid())?,
                );
            } else if self.private_mcp_answer_commitments.contains_key(id) {
                return Err(crate::JournalError::InvalidEvent(
                    "cannot replace private MCP answer".into(),
                ));
            }
            if url_consent
                || matches!(self.pending.as_ref(), Some(Interaction::Question { question })
                if question.id == id && question.mcp_urls.is_some())
            {
                self.mcp_url_answers.insert(id.to_string(), values.clone());
            }
            self.answers.insert(id.to_string(), values);
        } else {
            let approved = event
                .get("approved")
                .and_then(Value::as_bool)
                .ok_or_else(|| {
                    crate::JournalError::InvalidEvent(
                        "user_confirmed approved must be boolean".into(),
                    )
                })?;
            self.confirmations.insert(id.to_string(), approved);
        }
        let matches = |interaction: &Interaction| {
            let (expected, key, id) = interaction.response_identity();
            kind == expected && event.get(key).and_then(Value::as_str) == Some(id)
        };
        self.pending_interactions
            .retain(|_, interaction| !matches(interaction));
        self.interaction_seqs
            .retain(|owner, _| self.pending_interactions.contains_key(owner));
        if self.pending.as_ref().is_some_and(matches) {
            self.project_interaction();
        }
        self.terminal = None;
        Ok(())
    }

    pub(super) fn apply_cancel_requested(&mut self, event: &Value) {
        self.cancel_requested = true;
        // Only operation-bound cancels join the mailbox dedup set.
        // Pre-mailbox events carry no operation id and are observed
        // through cancel_requested instead.
        if let Some(operation_id) = event.get("operation_id").and_then(Value::as_str) {
            self.cancel_operations.insert(operation_id.to_string());
        }
    }

    pub(super) fn apply_hook_failed(&mut self, event: &Value) -> Result<(), crate::JournalError> {
        if let Some(hook) = event.get("hook").and_then(Value::as_str) {
            // A check-failed hook already has a structured outcome
            // from its `step_finished` event. Execution errors only
            // have `hook_failed`, so project that completed failure
            // here without replacing a more specific existing reason.
            let status_path = format!("steps.{hook}.status");
            if self.vars.get_path(&status_path).is_none() {
                let message = event
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("hook execution failed");
                let reason = FailureDetail::new(FailureCode::ExecutionFailed, message);
                let serialized_reason = failure_value(&reason)?;
                self.vars
                    .set_step_outcome(hook, "failed", Some(serialized_reason));
            }
            // Warn-policy hook settlement (F07-02): the hook ran and
            // was accepted as a warning, so resume must not re-execute.
            // Fail-policy hooks return Err immediately and never settle.
            if event.get("policy").and_then(Value::as_str) == Some("warn") {
                self.hooks_settled.insert(hook.to_string());
            }
        }
        Ok(())
    }

    pub(super) fn apply_hook_skipped(&mut self, event: &Value) -> Result<(), crate::JournalError> {
        // Budget-skipped hooks are settled too: the budget cannot
        // grow on resume, so re-running would skip identically while
        // risking an undeclared duplicate side effect.
        if let Some(hook) = event.get("hook").and_then(Value::as_str) {
            let message = event
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("hook skipped because the run budget was exhausted");
            let reason = FailureDetail::new(FailureCode::BudgetExceeded, message);
            let serialized_reason = failure_value(&reason)?;
            self.vars
                .set_step_outcome(hook, "skipped", Some(serialized_reason));
            self.hooks_settled.insert(hook.to_string());
        }
        Ok(())
    }

    pub(super) fn apply_mcp_input_pending(
        &mut self,
        event: &Value,
    ) -> Result<(), crate::JournalError> {
        // Same filtered shape as the service-side pending reader so
        // both paths observe identical descriptors.
        let pending_key = event.get("pending_key").and_then(Value::as_str);
        let url_consent = event.get("url_consent").and_then(Value::as_bool) == Some(true);
        if url_consent && pending_key.is_none() {
            return Err(crate::JournalError::InvalidEvent(
                "MCP URL pending event has no continuation key".into(),
            ));
        }
        let mut previous_pending = None;
        if let Some(key) = pending_key {
            let mut pending = serde_json::Map::new();
            for field in [
                "node",
                "question_id",
                "server",
                "tool",
                "alias",
                "call_id",
                "arguments",
                "request_state",
                "input_requests",
                "url_consent",
                "operation_id",
                "task",
                crate::mcp_url_pending::PIN,
            ] {
                if let Some(value) = event.get(field).cloned() {
                    pending.insert(field.to_string(), value);
                }
            }
            previous_pending = self
                .mcp_pending
                .insert(key.to_string(), Value::Object(pending));
            if let Some(previous) = &previous_pending
                && let Some(id) = previous.get("question_id").and_then(Value::as_str)
                && event.get("question_id").and_then(Value::as_str) != Some(id)
            {
                self.mcp_url_answers.remove(id);
            }
        }
        let mut validated_question_id = None;
        if url_consent || crate::mcp_url_pending::descriptor_pin(event).is_some() {
            let question_id = event
                .get("question_id")
                .and_then(Value::as_str)
                .filter(|id| crate::is_private_mcp_question_id(id));
            let node = event.get("node").and_then(Value::as_str);
            if question_id.is_none()
                || node.is_none_or(str::is_empty)
                || crate::mcp_url_pending::descriptor_pin(event).is_none()
            {
                return Err(crate::JournalError::InvalidEvent(
                    "MCP pending event has an invalid private question reference".into(),
                ));
            }
            // This private-data reference is durable before the later
            // suspension event. Publish only a placeholder so a crash
            // can recover the authorized question from its sidecar.
            let question = api::FormSpec {
                id: question_id.expect("validated question id").to_string(),
                title: if url_consent {
                    "Private MCP URL interaction".into()
                } else {
                    "Private MCP input interaction".into()
                },
                mcp_urls: url_consent.then(Vec::new),
                ..Default::default()
            };
            self.install_interaction(
                &serde_json::json!({
                    "node": node.expect("validated owner"),
                    "question": question,
                    "seq": event.get("seq"),
                }),
                false,
            )?;
            validated_question_id = question_id;
        }
        // A committed receiver response asking for another input
        // proves the previous answer was consumed. Retire its
        // one-shot resume marker only when this is the same exact
        // continuation and the new private question has been
        // validated and installed. Before this event commits, the
        // old marker still makes crash recovery fail closed.
        if let (Some(key), Some(previous), Some(next_id)) = (
            pending_key,
            previous_pending.as_ref(),
            validated_question_id,
        ) && let Some(previous_id) = previous.get("question_id").and_then(Value::as_str)
            && previous_id != next_id
            && self.mcp_resumed.get(key).map(String::as_str) == Some(previous_id)
            && self
                .mcp_pending
                .get(key)
                .is_some_and(|current| same_mcp_continuation(previous, current))
        {
            self.mcp_resumed.remove(key);
        }
        Ok(())
    }

    pub(super) fn apply_mcp_continuation_consumed(&mut self, event: &Value) {
        if let Some(key) = event.get("pending_key").and_then(Value::as_str) {
            self.retire_mcp_pending(key);
            self.operation_records.insert(
                format!("mcp:{key}"),
                OperationRecord {
                    digest: String::new(),
                    status: OperationStatus::Succeeded,
                    result: None,
                    result_ref: None,
                    // MCP continuation records key outside the
                    // operation-id namespace and carry no invocation.
                    invocation: String::new(),
                    on_indeterminate: contract::RetryOnIndeterminate::Fail,
                    mcp_task: false,
                },
            );
        }
    }

    pub(super) fn apply_mcp_continuation_resumed(&mut self, event: &Value) {
        if let (Some(key), Some(question_id)) = (
            event.get("pending_key").and_then(Value::as_str),
            event.get("question_id").and_then(Value::as_str),
        ) {
            self.mcp_resumed
                .insert(key.to_string(), question_id.to_string());
        }
    }

    pub(super) fn apply_run_terminal(&mut self, event: &Value, kind: &str) {
        self.finished_at = event.get("ts").and_then(Value::as_str).map(str::to_string);
        self.pending = None;
        self.pending_seq = None;
        self.terminal = Some(match (kind, event.get("status").and_then(Value::as_str)) {
            ("run_finished", Some("success")) => TerminalState::Succeeded,
            ("run_canceled", _) => TerminalState::Canceled,
            ("run_interrupted", _) => TerminalState::Interrupted,
            _ => TerminalState::Failed,
        });
    }

    pub(super) fn apply_run_forked(&mut self, event: &Value) {
        // The fork marker rebinds the copied journal to the fork's
        // identity; everything after it must carry that run id.
        self.run_id = event
            .get("run_id")
            .and_then(Value::as_str)
            .map(str::to_string);
    }

    pub(super) fn apply_operation_started(
        &mut self,
        event: &Value,
    ) -> Result<(), crate::JournalError> {
        if let Some(id) = event.get("operation_id").and_then(Value::as_str) {
            // Both fields are required journal identity: a missing
            // digest or invocation cannot key guard decisions, and
            // no pre-split journal is honored anymore.
            let digest = event
                .get("operation_digest")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    crate::JournalError::InvalidEvent(
                        "operation_started operation_digest is required".into(),
                    )
                })?
                .to_string();
            let invocation = event
                .get("invocation_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    crate::JournalError::InvalidEvent(
                        "operation_started invocation_id is required".into(),
                    )
                })?
                .to_string();
            // Recovery policy is part of the current durable record;
            // never infer it from qcg's earlier event shape.
            let policy = event
                .get("on_indeterminate")
                .ok_or_else(|| {
                    crate::JournalError::InvalidEvent(
                        "operation_started on_indeterminate is required".into(),
                    )
                })?
                .as_str();
            let on_indeterminate = match policy {
                Some("fail") => contract::RetryOnIndeterminate::Fail,
                Some("repeat") => contract::RetryOnIndeterminate::Repeat,
                _ => {
                    return Err(crate::JournalError::InvalidEvent(
                        "operation_started on_indeterminate must be `fail` or `repeat`".into(),
                    ));
                }
            };
            let mcp_task = event
                .get("kind")
                .and_then(Value::as_str)
                .is_some_and(|kind| kind.starts_with("mcp-task:"));
            let record = self
                .operation_records
                .entry(id.to_string())
                .or_insert_with(|| OperationRecord {
                    digest: digest.clone(),
                    status: OperationStatus::Started,
                    result: None,
                    result_ref: None,
                    invocation: invocation.clone(),
                    on_indeterminate,
                    mcp_task,
                });
            // A restarted attempt reuses its record; only the status
            // motion matters, never a digest rewrite. Generation
            // overflow fails closed instead of reusing generations.
            record.status = OperationStatus::Started;
            record.on_indeterminate = on_indeterminate;
            record.mcp_task = mcp_task;
            let attempts = self.operation_attempts.entry(id.to_string()).or_default();
            *attempts = attempts.checked_add(1).ok_or_else(|| {
                crate::JournalError::InvalidEvent("operation attempt generation overflowed".into())
            })?;
        }
        Ok(())
    }

    pub(super) fn apply_operation_finished(&mut self, event: &Value) {
        if let Some(id) = event.get("operation_id").and_then(Value::as_str) {
            // Current writers emit the split statuses; an unknown
            // status fails toward explicit handling because unknown
            // effects must never read as safely retryable.
            let (status, result, result_ref) = match event.get("status").and_then(Value::as_str) {
                Some("success") => (
                    OperationStatus::Succeeded,
                    event.get("result").cloned(),
                    event
                        .get("result_ref")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                ),
                Some("clean") => (OperationStatus::FailedClean, None, None),
                Some("failed_no_replay") => (OperationStatus::FailedNoReplay, None, None),
                Some("indeterminate") => (OperationStatus::FailedIndeterminate, None, None),
                _ => (OperationStatus::FailedIndeterminate, None, None),
            };
            let record = self
                .operation_records
                .entry(id.to_string())
                .or_insert_with(|| OperationRecord {
                    digest: String::new(),
                    status,
                    result: None,
                    result_ref: None,
                    invocation: String::new(),
                    on_indeterminate: contract::RetryOnIndeterminate::Fail,
                    mcp_task: false,
                });
            // The started record carries the authoritative digest;
            // finished events repeat it, but an absent one must not
            // blank the check that refuses changed-content resends.
            if let Some(digest) = event.get("operation_digest").and_then(Value::as_str) {
                record.digest = digest.to_string();
            }
            record.status = status;
            record.result = result;
            // A spilled large result is referenced, never inlined:
            // the dir-backed guard loads and integrity-checks the
            // sidecar on resend (E07).
            record.result_ref = result_ref;
        }
    }

    pub(super) fn apply_effect_intent(&mut self, event: &Value) {
        if let (Some(name), Some(backend)) = (
            event.get("effect").and_then(Value::as_str),
            event.get("backend"),
        ) {
            self.effects.insert(name.to_string(), backend.clone());
        }
    }

    pub(super) fn apply_effect_closed(&mut self, event: &Value) {
        if let Some(name) = event.get("effect").and_then(Value::as_str) {
            self.effects.remove(name);
        }
    }

    pub(super) fn apply_effect_unresolved(&mut self) {
        self.effect_unresolved_diagnosed = true;
    }
}
