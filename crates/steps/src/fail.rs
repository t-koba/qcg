use async_trait::async_trait;
use contract::NodeDef;
use engine::{StepContext, StepError, StepExecutor, StepOutcome};
use policy::{params_schema, string_schema};
use serde::Deserialize;
use serde_json::{Value, json};
pub(crate) struct FailStep;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FailParams {
    // Keep accepting the optional field, but never echo generator-controlled
    // text into failure events, errors, or logs.
    #[serde(default, rename = "content")]
    _content: Option<String>,
}

#[async_trait]
impl StepExecutor for FailStep {
    engine::step_type_id!("fail");

    fn params_schema(&self) -> Option<Value> {
        Some(params_schema(&[], json!({ "content": string_schema() })))
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let _params = fail_params(node)?;
        Err(StepError::failed(&node.id, "fail step reached"))
    }
}

fn fail_params(node: &NodeDef) -> Result<FailParams, StepError> {
    engine::step_params(node, "fail")
}
