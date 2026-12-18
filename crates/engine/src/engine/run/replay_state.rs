//! Replayed-state restoration, extracted from `run_inner`.
//!
//! The family covers rebuilding the scheduler's node states from the durable
//! journal, re-entering explicitly answered foreach owners and authorizing
//! interrupted tasks whose executor proves replay safety.

use super::*;

impl Engine {
    /// Restores the scheduler's node states from the replayed journal:
    /// settles recorded outcomes, re-enters explicitly answered foreach
    /// owners and authorizes interrupted tasks whose executor proves replay
    /// safety.
    pub(super) fn restore_replayed_state(
        &self,
        context: &RunContext,
        journal: &JournalWriter,
        replay: &JournalReplay,
    ) -> Result<BTreeMap<String, NodeState>, EngineError> {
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
            let answered = fact["question_id"]
                .as_str()
                .is_some_and(|id| context.answers.contains_key(id))
                || fact["confirm_id"]
                    .as_str()
                    .is_some_and(|id| context.confirmations.contains_key(id));
            if answered && let Some(parent) = fact["node"].as_str() {
                for (id, state) in &mut states {
                    if parent == id || parent.starts_with(&format!("{id}[")) {
                        *state = NodeState::Pending;
                    }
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
            if !executor
                .as_ref()
                .is_some_and(|executor| executor.replay_safe_after_interruption())
            {
                return Err(StepError::Refused {
                    node: owner.clone(),
                    message: format!("unreported task `{owner}` has unknown effects; guarded replay is not attributable to this owner"),
                }.into());
            }
            authorized.push((owner, fact, executor.unwrap()));
        }
        for (owner, fact, executor) in authorized {
            journal.event(
                "parallel_replay_authorized",
                json!({
                    "node": fact["node"], "owner": owner, "scope": "interrupted_task",
                    "authorization": "StepExecutor.replay_safe_after_interruption",
                    "executor": executor.type_id(), "unresolved_seq": fact["seq"],
                }),
            )?;
        }
        Ok(states)
    }
}
