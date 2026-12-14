use async_trait::async_trait;
use contract::{Contract, NodeDef};
use engine::{StepContext, StepError, StepExecutor, StepOutcome};
use llm::LlmRuntime;
use policy::{params_schema, string_array_schema};
use serde_json::{Value, json};
use std::sync::Arc;

use crate::completion::{
    checked_usage_total, complete_llm, complete_text_with_prompt, local_exhaustion,
    validate_retry_budget,
};
use crate::context::{record_llm_validation_failure, retry_prompt};
use crate::output::write_output_file;
use crate::prompting::{render_prompt, response_text};
use crate::request::build_request;
use crate::request_policy::{llm_params, require_prompt};
use crate::schemas::llm_common_properties;
use crate::validation::validate_llm_node;

pub(crate) struct LlmChooseStep {
    pub(crate) runtime: Arc<LlmRuntime>,
}
#[async_trait]
impl StepExecutor for LlmChooseStep {
    engine::step_type_id!("llm.choose");
    engine::parallel_step_traits!(Default);
    fn params_schema(&self) -> Option<Value> {
        Some(params_schema(
            &["prompt", "options", "max_iterations", "max_tokens_total"],
            llm_common_properties(json!({
                "options": string_array_schema(),
                "max_iterations": { "type": "integer", "minimum": 1 },
                "max_tokens_total": { "type": "integer", "minimum": 1 },
            })),
        ))
    }

    fn validate(&self, node: &NodeDef, contract: &Contract) -> Result<(), StepError> {
        let params = llm_params(node)?;
        validate_llm_node(node, contract, &self.runtime, false, false)?;
        require_prompt(node, &params)?;
        if params.options.is_empty() {
            return Err(StepError::failed(&node.id, "options is required"));
        }
        validate_retry_budget(node, &params)?;
        Ok(())
    }
    async fn execute(
        &self,
        ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let rendered = render_prompt(ctx, node)?;
        let mut base_text = rendered.text;
        let mut pending_opt = Some(rendered.pending);
        base_text.push_str("\nOPTIONS: ");
        let params = llm_params(node)?;
        base_text.push_str(&serde_json::to_string(&params.options)?);
        let Some(max_attempts) = params.max_iterations else {
            return Err(StepError::failed(
                &node.id,
                "validated max_iterations is missing",
            ));
        };
        let Some(max_tokens_total) = params.max_tokens_total else {
            return Err(StepError::failed(
                &node.id,
                "validated max_tokens_total is missing",
            ));
        };
        let mut tokens_total = 0_u64;
        let mut last_error = None;
        for attempt in 0..max_attempts {
            let prompt = if attempt == 0 {
                base_text.clone()
            } else {
                retry_prompt(ctx, node, &base_text, attempt, last_error.as_deref())?
            };
            let request = build_request(ctx, node, &self.runtime, prompt.clone(), None)?;
            // The first attempt carries the pending reads into `complete_llm`;
            // later retries carry an empty vec so the occurrence is journaled
            // exactly once. A locally refused first request — failed build or
            // request-level overflow — aborts before emission.
            let pending = crate::completion::PendingPromptReads {
                reads: pending_opt.take().unwrap_or_default(),
                prompt: &prompt,
            };
            let (response, failed_usage) = complete_llm(
                ctx,
                node,
                request,
                pending,
                |_| json!({ "attempt": attempt }),
            )
            .await?;
            tokens_total = checked_usage_total(node, tokens_total, &response.usage)?;
            // Failed-attempt usage the gateway settled while reaching this
            // response is provider spend too: count it before enforcing the
            // ceiling so a fallback success cannot silently exceed it.
            // `None` means a replayed memo predates the field: fail closed
            // without inventing zero.
            let Some(failed_usage) = failed_usage.as_ref() else {
                return Err(crate::completion::unknown_failed_usage_exhaustion(
                    node,
                    max_tokens_total,
                    "llm.choose token budget exceeded: replayed memo lacks failed-attempt usage",
                ));
            };
            tokens_total = checked_usage_total(node, tokens_total, failed_usage)?;
            if tokens_total > max_tokens_total {
                return Err(local_exhaustion(
                    &node.id,
                    "llm.choose token budget exceeded",
                    ("tokens_total", tokens_total, max_tokens_total),
                ));
            }
            let choice = response_text(response.content)?;
            if params.options.iter().any(|option| option == &choice) {
                let files =
                    write_output_file(ctx, node, params.output_file.as_deref(), choice.as_bytes())
                        .await?;
                return Ok(StepOutcome::Success {
                    output: Some(Value::String(choice)),
                    files,
                });
            }
            let message = format!("LLM chose `{choice}`, which is outside declared options");
            record_llm_validation_failure(ctx, node, attempt, &message)?;
            last_error = Some(message);
        }
        Err(local_exhaustion(
            &node.id,
            &format!("LLM did not choose one of declared options after {max_attempts} attempt(s)"),
            ("iterations", max_attempts as u64, max_attempts as u64),
        ))
    }
}

pub(crate) async fn complete_text(
    ctx: &mut StepContext<'_>,
    node: &NodeDef,
    runtime: &LlmRuntime,
    response_schema: Option<Value>,
) -> Result<String, StepError> {
    let rendered = render_prompt(ctx, node)?;
    complete_text_with_prompt(
        ctx,
        node,
        runtime,
        response_schema,
        rendered.text,
        rendered.pending,
        0,
    )
    .await
    .map(|completion| completion.text)
}
