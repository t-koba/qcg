use async_trait::async_trait;
use contract::NodeDef;
use engine::{StepContext, StepControlFlow, StepError, StepExecutor, StepOutcome, StepTraits};
use policy::{OperationalLimits, params_schema, string_schema};
use serde::Deserialize;
use serde_json::{Value, json};

use super::common::require;
use contract::Contract;
pub(crate) struct ForeachStep {
    pub(crate) operational_limits: OperationalLimits,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ForeachParams {
    items: String,
    subflow: String,
    max_iterations: usize,
    // No wire-compat default (Q1): `parallel` is required like the engine
    // params; omission fails closed.
    parallel: usize,
}

#[async_trait]
impl StepExecutor for ForeachStep {
    engine::step_type_id!("foreach");

    fn params_schema(&self) -> Option<Value> {
        Some(foreach_params_schema(&self.operational_limits))
    }

    fn traits(&self) -> StepTraits {
        StepTraits {
            control_flow: StepControlFlow::Foreach,
            ..StepTraits::default()
        }
    }

    fn validate(&self, node: &NodeDef, contract: &Contract) -> Result<(), StepError> {
        foreach_params(node, &contract.operational_limits).map(|_| ())
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        _node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        Err(StepError::failed(
            "foreach",
            "foreach must be executed by the engine scheduler",
        ))
    }
}

fn foreach_params_schema(limits: &OperationalLimits) -> Value {
    params_schema(
        &["items", "subflow", "max_iterations", "parallel"],
        json!({
            "items": string_schema(),
            "subflow": string_schema(),
            "max_iterations": { "type": "integer", "minimum": 1, "maximum": limits.foreach_iterations },
            "parallel": { "type": "integer", "minimum": 1, "maximum": limits.foreach_parallelism },
        }),
    )
}

fn foreach_params(node: &NodeDef, limits: &OperationalLimits) -> Result<ForeachParams, StepError> {
    let params: ForeachParams = engine::step_params(node, "foreach")?;
    require(node, Some(&params.items), "items")?;
    require(node, Some(&params.subflow), "subflow")?;
    if !(1..=limits.foreach_iterations).contains(&params.max_iterations) {
        return Err(StepError::failed(
            &node.id,
            format!(
                "max_iterations must be from 1 through {}",
                limits.foreach_iterations
            ),
        ));
    }
    if !(1..=limits.foreach_parallelism).contains(&params.parallel) {
        return Err(StepError::failed(
            &node.id,
            format!(
                "parallel must be from 1 through {}",
                limits.foreach_parallelism
            ),
        ));
    }
    Ok(params)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::test_helpers::*;

    #[test]
    fn foreach_schema_and_validation_follow_deployment_ceilings() {
        let defaults = OperationalLimits::default();
        let schema = foreach_params_schema(&defaults);
        assert_eq!(
            schema["properties"]["max_iterations"]["maximum"],
            policy::DEFAULT_FOREACH_ITERATIONS
        );
        assert_eq!(
            schema["properties"]["parallel"]["maximum"],
            policy::DEFAULT_FOREACH_PARALLELISM
        );
        for (iterations, parallel, field) in [
            (defaults.foreach_iterations + 1, 1, "max_iterations"),
            (1, defaults.foreach_parallelism + 1, "parallel"),
        ] {
            let node = package_node(
                "foreach-default-over-limit",
                "foreach",
                &format!(
                    "items = \"inputs.items\"\nsubflow = \"item\"\nmax_iterations = {iterations}\nparallel = {parallel}"
                ),
            );
            let error = foreach_params(&node, &defaults)
                .expect_err("values above shipped defaults must fail");
            assert!(error.to_string().contains(field), "{error}");
        }

        let lowered = OperationalLimits {
            foreach_iterations: 3,
            foreach_parallelism: 2,
            ..defaults
        };
        let schema = foreach_params_schema(&lowered);
        assert_eq!(schema["properties"]["max_iterations"]["maximum"], 3);
        assert_eq!(schema["properties"]["parallel"]["maximum"], 2);
        let at_limit = package_node(
            "foreach-at-limit",
            "foreach",
            "items = \"inputs.items\"\nsubflow = \"item\"\nmax_iterations = 3\nparallel = 2",
        );
        foreach_params(&at_limit, &lowered).expect("values at deployment ceiling must validate");
        let above_limit = package_node(
            "foreach-above-limit",
            "foreach",
            "items = \"inputs.items\"\nsubflow = \"item\"\nmax_iterations = 4\nparallel = 2",
        );
        let error = foreach_params(&above_limit, &lowered)
            .expect_err("values above a lowered ceiling must fail");
        assert!(error.to_string().contains("max_iterations"), "{error}");

        let raised = OperationalLimits {
            foreach_iterations: policy::DEFAULT_FOREACH_ITERATIONS + 1,
            foreach_parallelism: policy::DEFAULT_FOREACH_PARALLELISM + 1,
            ..defaults
        };
        let schema = foreach_params_schema(&raised);
        assert_eq!(
            schema["properties"]["max_iterations"]["maximum"],
            raised.foreach_iterations
        );
        assert_eq!(
            schema["properties"]["parallel"]["maximum"],
            raised.foreach_parallelism
        );
        let above_old_default = package_node(
            "foreach-raised",
            "foreach",
            &format!(
                "items = \"inputs.items\"\nsubflow = \"item\"\nmax_iterations = {}\nparallel = {}",
                raised.foreach_iterations, raised.foreach_parallelism
            ),
        );
        foreach_params(&above_old_default, &raised)
            .expect("values above shipped defaults validate when deployment raises ceilings");
    }
}
