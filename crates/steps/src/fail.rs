use async_trait::async_trait;
use contract::NodeDef;
use engine::{StepContext, StepError, StepExecutor, StepOutcome};
use policy::{params_schema, string_schema};
use serde::Deserialize;
use serde_json::{Value, json};
pub(crate) struct FailStep;

/// Intentional-failure category. Each variant maps to one static failure
/// message, so runs that fail on purpose stay distinguishable without ever
/// carrying generator-controlled text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FailReason {
    /// A guard condition or invariant did not hold.
    Assertion,
    /// The request or outcome was refused by policy.
    Rejected,
    /// A dependency or resource was unavailable.
    Unavailable,
}

impl FailReason {
    fn message(self) -> &'static str {
        match self {
            FailReason::Assertion => "fail step reached: assertion failed",
            FailReason::Rejected => "fail step reached: input rejected",
            FailReason::Unavailable => "fail step reached: dependency or resource unavailable",
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FailParams {
    // Keep accepting the optional field, but never echo generator-controlled
    // text into failure events, errors, or logs.
    #[serde(default, rename = "content")]
    _content: Option<String>,
    #[serde(default)]
    reason: Option<FailReason>,
}

#[async_trait]
impl StepExecutor for FailStep {
    engine::step_type_id!("fail");

    fn params_schema(&self) -> Option<Value> {
        Some(params_schema(
            &[],
            json!({
                "content": string_schema(),
                "reason": {
                    "type": "string",
                    "enum": ["assertion", "rejected", "unavailable"],
                },
            }),
        ))
    }

    async fn execute(
        &self,
        _ctx: &mut StepContext<'_>,
        node: &NodeDef,
    ) -> Result<StepOutcome, StepError> {
        let params = fail_params(node)?;
        let message = params
            .reason
            .map(FailReason::message)
            .unwrap_or("fail step reached");
        Err(StepError::failed(&node.id, message))
    }
}

fn fail_params(node: &NodeDef) -> Result<FailParams, StepError> {
    // Report a static diagnostic: the shared parser interpolates the serde
    // detail, which would echo an arbitrary `reason` label or other
    // generator-controlled text into the journaled failure.
    node.deserialize_params()
        .map_err(|_| StepError::failed(&node.id, "invalid fail params"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{json_test_helpers::Harness, test_helpers::package_node};

    const SECRET: &str = "fail-secret-9f3c-should-never-appear";

    fn failed_message(error: &StepError) -> &str {
        match error {
            StepError::Failed { message, .. } => message,
            other => panic!("fail step must settle as Failed, got: {other:?}"),
        }
    }

    async fn run_fail(harness: &mut Harness, params: &str) -> StepError {
        let node = package_node("boom", "fail", params);
        let mut ctx = harness.context();
        FailStep
            .execute(&mut ctx, &node)
            .await
            .expect_err("fail step must fail")
    }

    #[tokio::test]
    async fn fail_reasons_produce_distinct_static_evidence_without_echo() {
        let mut harness = Harness::new("fail-reason-evidence");
        let cases = [
            ("", "fail step reached"),
            (
                "reason = \"assertion\"",
                "fail step reached: assertion failed",
            ),
            ("reason = \"rejected\"", "fail step reached: input rejected"),
            (
                "reason = \"unavailable\"",
                "fail step reached: dependency or resource unavailable",
            ),
        ];
        let mut seen = Vec::new();
        for (params, expected) in cases {
            // A planted secret in the ignored field must not change the
            // evidence or leak into it.
            let params = format!("{params}\ncontent = \"{SECRET}\"");
            let error = run_fail(&mut harness, &params).await;
            let message = failed_message(&error).to_owned();
            assert_eq!(
                message, expected,
                "reason `{params}` must map to its static message"
            );
            assert!(
                !message.contains(SECRET),
                "failure evidence must not echo generator content: {message}"
            );
            assert!(
                !error.to_string().contains(SECRET),
                "failure display must not echo generator content: {error}"
            );
            assert!(
                message.starts_with("fail step reached"),
                "categorized evidence keeps the default prefix: {message}"
            );
            seen.push(message);
        }
        let mut distinct = seen.clone();
        distinct.sort();
        distinct.dedup();
        assert_eq!(
            distinct.len(),
            seen.len(),
            "each reason category must be diagnosably distinct: {seen:?}"
        );
    }

    #[tokio::test]
    async fn fail_rejects_arbitrary_labels_without_echo() {
        let mut harness = Harness::new("fail-reason-redaction");
        for params in [
            format!("reason = \"{SECRET}\""),
            "reason = \"\"".to_owned(),
            format!("content = \"{SECRET}\"\nlabel = \"{SECRET}\""),
        ] {
            let error = run_fail(&mut harness, &params).await;
            let message = failed_message(&error).to_owned();
            assert_eq!(message, "invalid fail params");
            assert!(
                !message.contains(SECRET),
                "param errors must not echo arbitrary labels: {message}"
            );
            assert!(
                !error.to_string().contains(SECRET),
                "param error display must not echo arbitrary labels: {error}"
            );
        }
    }

    #[test]
    fn fail_params_schema_is_closed_with_optional_reason_enum() {
        let schema = FailStep
            .params_schema()
            .expect("fail must publish a params schema");
        assert_eq!(schema["additionalProperties"], json!(false));
        assert_eq!(schema["required"], json!([]));
        let properties = schema["properties"]
            .as_object()
            .expect("fail schema must describe properties");
        assert_eq!(
            properties.len(),
            2,
            "fail schema must stay closed: {schema}"
        );
        assert_eq!(properties["content"], json!({ "type": "string" }));
        assert_eq!(
            properties["reason"],
            json!({
                "type": "string",
                "enum": ["assertion", "rejected", "unavailable"],
            })
        );
    }
}
