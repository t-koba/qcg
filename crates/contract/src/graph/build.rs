use crate::LoadRule;
use crate::manifest::{Manifest, NodeDef, OnDeps};
use model::{FailureCode, FailureDetail};
use std::collections::BTreeMap;

use super::refs::{
    dependency_failure, flow_with_implicit_dependencies, topo_sort, validate_on_fail_refs,
};
use super::types::{Graph, NodeState};

impl Graph {
    pub fn build(manifest: &Manifest) -> Result<Self, String> {
        Self::build_classified(manifest).map_err(|(error, _)| error)
    }

    pub(crate) fn build_classified(manifest: &Manifest) -> Result<Self, (String, LoadRule)> {
        let flow = flow_with_implicit_dependencies(manifest)
            .map_err(|e| (e, LoadRule::ImplicitDependencies))?;
        let mut nodes = BTreeMap::<String, NodeDef>::new();
        for node in flow {
            if nodes.insert(node.id.clone(), node.clone()).is_some() {
                return Err((
                    format!("duplicate node `{}`", node.id),
                    LoadRule::DuplicateNode,
                ));
            }
        }
        for node in nodes.values() {
            for need in &node.needs {
                if !nodes.contains_key(need) {
                    return Err((
                        format!("node `{}` depends on unknown node `{need}`", node.id),
                        LoadRule::UnknownDependency,
                    ));
                }
            }
            validate_on_fail_refs(node, &nodes).map_err(|e| (e, LoadRule::OnFailReference))?;
            if node.kind.as_str() == "foreach" {
                let subflow = node.param_str("subflow").ok_or_else(|| {
                    (
                        format!("foreach node `{}` must declare subflow", node.id),
                        LoadRule::MissingSubflow,
                    )
                })?;
                let Some(block) = manifest.blocks.get(subflow) else {
                    return Err((
                        format!(
                            "foreach node `{}` references unknown block `{subflow}`",
                            node.id
                        ),
                        LoadRule::UnknownBlock,
                    ));
                };
                // Block children run in declared order; dependency edges
                // (`needs`) have no meaning inside a block and would be
                // silently ignored, so refuse them fail-closed instead of
                // running a different order than the manifest states.
                for child in block {
                    if !child.needs.is_empty() {
                        return Err((
                            format!(
                                "foreach block `{subflow}` child `{}` must not declare `needs`; block children run in declared order",
                                child.id
                            ),
                            LoadRule::BlockChildDependencies,
                        ));
                    }
                }
            }
        }
        let order = topo_sort(&nodes).map_err(|e| (e, LoadRule::DependencyCycle))?;
        Ok(Self { nodes, order })
    }

    pub fn roots(&self) -> Vec<&NodeDef> {
        self.nodes
            .values()
            .filter(|node| node.needs.is_empty())
            .collect()
    }

    pub fn needs_satisfied(&self, node: &NodeDef, states: &BTreeMap<String, NodeState>) -> bool {
        if node.needs.is_empty() {
            return true;
        }
        match node.on_deps {
            OnDeps::AllSucceeded => node
                .needs
                .iter()
                .all(|need| matches!(states.get(need), Some(NodeState::Success))),
            OnDeps::AnySucceeded => node
                .needs
                .iter()
                .any(|need| matches!(states.get(need), Some(NodeState::Success))),
            OnDeps::NoneFailed => node.needs.iter().all(|need| {
                matches!(
                    states.get(need),
                    Some(NodeState::Success | NodeState::Skipped(_))
                )
            }),
        }
    }

    pub fn should_skip_by_dependencies(
        &self,
        node: &NodeDef,
        states: &BTreeMap<String, NodeState>,
    ) -> Option<FailureDetail> {
        if node.needs.is_empty() {
            return None;
        }
        match node.on_deps {
            OnDeps::AllSucceeded => {
                dependency_failure(node, states, FailureCode::DependencyUnsatisfied)
            }
            OnDeps::AnySucceeded => {
                let all_terminal = node.needs.iter().all(|need| {
                    matches!(
                        states.get(need),
                        Some(NodeState::Success | NodeState::Skipped(_) | NodeState::Failed(_))
                    )
                });
                let any_success = node
                    .needs
                    .iter()
                    .any(|need| matches!(states.get(need), Some(NodeState::Success)));
                if all_terminal && !any_success {
                    dependency_failure(node, states, FailureCode::NoDependencySucceeded)
                } else {
                    None
                }
            }
            OnDeps::NoneFailed => {
                let all_terminal = node.needs.iter().all(|need| {
                    matches!(
                        states.get(need),
                        Some(NodeState::Success | NodeState::Skipped(_) | NodeState::Failed(_))
                    )
                });
                let any_failed = node
                    .needs
                    .iter()
                    .any(|need| matches!(states.get(need), Some(NodeState::Failed(_))));
                if all_terminal && any_failed {
                    dependency_failure(node, states, FailureCode::DependencyUnsatisfied)
                } else {
                    None
                }
            }
        }
    }
}
