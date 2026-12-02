use api::FormSpec;
use contract::{FailureAction, FailureKind, NodeDef};
use contract::{FieldType, InputField};
use engine::{ResultExt, StepContext, StepError};
use serde_json::{Value, json};

pub(crate) enum OutOfContractDecision {
    Continue(Value),
    NeedsUser { question: FormSpec },
}

pub(crate) fn enforce_out_of_contract_policy(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    mut value: Value,
) -> Result<OutOfContractDecision, StepError> {
    let Some(object) = value.as_object_mut() else {
        return Ok(OutOfContractDecision::Continue(value));
    };
    if object.get("out_of_contract").and_then(Value::as_bool) != Some(true) {
        return Ok(OutOfContractDecision::Continue(value));
    }
    let reason = object
        .get("reason")
        .and_then(Value::as_str)
        .unwrap_or("LLM response was marked out of contract")
        .to_string();
    let policy = node
        .failure
        .as_ref()
        .unwrap_or(&ctx.run.contract.manifest.failure)
        .action(FailureKind::OutOfContract);
    ctx.journal
        .event(
            "out_of_contract",
            json!({ "node": node.id, "policy": format!("{policy:?}").to_lowercase(), "reason": reason }),
        )
        .step_err(&node.id)?;
    match policy {
        FailureAction::Reject => Err(StepError::failed(
            &node.id,
            format!("LLM response was rejected as out of contract: {reason}"),
        )),
        FailureAction::Fail => Err(StepError::failed(
            &node.id,
            format!("LLM response was out of contract: {reason}"),
        )),
        FailureAction::Clarify => Ok(OutOfContractDecision::NeedsUser {
            question: FormSpec {
                // Namespaced question id: a bare node id would alias
                // AskUser answers across tools (E08).
                id: format!("{}:out_of_contract", node.id),
                title: "Clarify out-of-contract LLM response".into(),
                mcp_urls: None,
                title_i18n: Default::default(),
                fields: vec![InputField {
                    id: "answer".into(),
                    label: None,
                    label_i18n: Default::default(),
                    description: None,
                    description_i18n: Default::default(),
                    placeholder: None,
                    placeholder_i18n: Default::default(),
                    kind: FieldType::Text,
                    required: true,
                    default: Some(Value::String(reason)),
                    pattern: None,
                    options: vec![],
                    option_labels_i18n: Default::default(),
                    min_items: None,
                    item_type: None,
                    schema: None,
                    options_from: None,
                    ui: Default::default(),
                }],
            },
        }),
        FailureAction::Clamp => {
            object.remove("out_of_contract");
            object.remove("reason");
            Ok(OutOfContractDecision::Continue(value))
        }
    }
}
