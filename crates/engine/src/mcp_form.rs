use std::collections::{BTreeMap, BTreeSet};

use api::{FormSpec, McpUrlAction, McpUrlRequest};
use contract::FieldType;
use serde_json::{Value, json};

use crate::{RunState, StepError, required_input_field};

/// Builds a fresh empty form for resuming an MCP authorization prerequisite.
pub fn mcp_authorization_form_spec(title: String) -> FormSpec {
    FormSpec {
        id: format!("mcp-auth:{}", uuid::Uuid::now_v7()),
        title: format!(
            "Authorize {title} in Connections, then resume; authorization is rechecked."
        ),
        ..Default::default()
    }
}

/// The order binds form fields and URL choices to MCP request IDs on resume.
/// URL-mode bindings are kept with the private question.
#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum McpInputMode {
    Form,
    Url,
}

pub struct McpElicitation {
    pub question: FormSpec,
    pub requests: Vec<(String, McpInputMode)>,
    pub(crate) private_urls: BTreeSet<String>,
}

impl McpElicitation {
    pub fn new(requester: &str, requests: &[(&String, &Value)]) -> Result<Self, StepError> {
        let mut question = FormSpec {
            id: format!("{INPUT_QUESTION_PREFIX}{}", uuid::Uuid::now_v7()),
            title: format!("MCP tool `{requester}` requires input"),
            ..Default::default()
        };
        let mut private_urls = BTreeSet::new();
        let mut bindings = Vec::with_capacity(requests.len());
        for (index, (request_id, request)) in requests.iter().copied().enumerate() {
            let mode = mcp_input_mode(requester, request_id, request)?;
            let params = request.get("params").unwrap_or(request);
            let id = format!("response_{index}");
            let message = params.get("message").and_then(Value::as_str);
            match mode {
                McpInputMode::Form => {
                    let message = message.unwrap_or("MCP tool requested structured input");
                    question.fields.push(required_input_field(
                        id,
                        FieldType::Json,
                        Some(message.to_string()),
                        Some(message.to_string()),
                        params.get("requestedSchema").cloned(),
                    ));
                }
                McpInputMode::Url => {
                    let message = message
                        .filter(|value| !value.trim().is_empty())
                        .ok_or_else(|| {
                            StepError::failed(
                                "mcp.elicitation",
                                "MCP URL elicitation requires a message",
                            )
                        })?;
                    let raw = params.get("url").and_then(Value::as_str);
                    let url = raw.and_then(navigation_url).ok_or_else(|| {
                        StepError::failed(
                            "mcp.elicitation",
                            "MCP URL elicitation requires a valid HTTPS URL without credentials",
                        )
                    })?;
                    // Retain the exact server spelling as well as the validated UI URL.
                    private_urls.insert(raw.expect("validated URL").to_owned());
                    private_urls.insert(url.to_string());
                    question
                        .mcp_urls
                        .get_or_insert_with(Vec::new)
                        .push(McpUrlRequest {
                            id,
                            requester: requester.to_string(),
                            message: message.to_string(),
                            host: url.host_str().expect("validated host").to_string(),
                            url: url.into(),
                        });
                }
            }
            bindings.push((request_id.clone(), mode));
        }
        if question.mcp_urls.is_some() {
            // Each round requires its own explicit response, including when the
            // server repeats the exact same request because it is still pending.
            question.id = url_question_id();
        }
        Ok(Self {
            question,
            requests: bindings,
            private_urls,
        })
    }

    pub fn retry(requester: &str, private_urls: &BTreeSet<String>) -> Self {
        // A still-pending URL flow may resume without requestState. The empty
        // question still requires an explicit user submission, so consent is
        // neither duplicated nor bypassed.
        Self {
            question: FormSpec {
                id: url_question_id(),
                title: format!(
                    "MCP tool `{requester}` is still waiting for the external interaction"
                ),
                mcp_urls: Some(Vec::new()),
                ..Default::default()
            },
            requests: Vec::new(),
            private_urls: private_urls.clone(),
        }
    }

    pub fn with_private_urls(mut self, prior: &BTreeSet<String>) -> Result<Self, StepError> {
        self.private_urls.extend(prior.iter().cloned());
        if !prior.is_empty() {
            // Prior links are display data to redact, but a requested schema is
            // executable validation policy. Refuse a form rather than silently
            // changing that policy. A repeated current target is restored only
            // in its consent entry; known prior-link echoes are redacted elsewhere.
            let unsafe_form = || StepError::failed("mcp.elicitation", MCP_URL_CONTINUATION_FAILED);
            let original_schemas = self
                .question
                .fields
                .iter()
                .map(|field| field.schema.clone())
                .collect::<Vec<_>>();
            let current_urls = self.question.mcp_urls.clone();
            let form = serde_json::to_value(&self.question).map_err(|_| unsafe_form())?;
            let form = redact_mcp_urls(form, prior).map_err(|_| unsafe_form())?;
            let mut question: FormSpec = serde_json::from_value(form).map_err(|_| unsafe_form())?;
            if question.fields.len() != original_schemas.len()
                || question
                    .fields
                    .iter()
                    .zip(original_schemas)
                    .any(|(field, schema)| field.schema != schema)
            {
                return Err(unsafe_form());
            }
            match (current_urls, question.mcp_urls.as_mut()) {
                (Some(original), Some(redacted)) if original.len() == redacted.len() => {
                    for (original, redacted) in original.iter().zip(redacted) {
                        // This target is deliberately shown for the current
                        // explicit consent question, even if the same link was
                        // requested in an earlier round.
                        redacted.url.clone_from(&original.url);
                    }
                }
                (None, None) => {}
                _ => return Err(unsafe_form()),
            }
            self.question = question;
        }
        Ok(self)
    }

    pub fn supplied_answer<'a>(&self, answers: &'a BTreeMap<String, Value>) -> Option<&'a Value> {
        if self.question.mcp_urls.is_some() {
            return None;
        }
        answers.get(&self.question.id)
    }

    pub fn responses(
        &self,
        answer: &Value,
        node: &str,
    ) -> Result<BTreeMap<String, Value>, StepError> {
        input_responses(&self.requests, answer).map_err(|message| StepError::failed(node, message))
    }
}

const URL_QUESTION_PREFIX: &str = "mcp-url:";
const INPUT_QUESTION_PREFIX: &str = "mcp-input:";

pub fn is_mcp_url_question_id(id: &str) -> bool {
    id.starts_with(URL_QUESTION_PREFIX)
}

pub fn is_private_mcp_question_id(id: &str) -> bool {
    is_mcp_url_question_id(id) || id.starts_with(INPUT_QUESTION_PREFIX)
}

fn url_question_id() -> String {
    format!("{URL_QUESTION_PREFIX}{}", uuid::Uuid::now_v7())
}

fn navigation_url(raw: &str) -> Option<url::Url> {
    // Only accept an explicit authority, with no user-info (including an empty
    // user name). Reject browser-normalized separators instead of hiding them.
    let (scheme, rest) = raw.split_once("://")?;
    let authority = rest.split(['/', '?', '#']).next()?;
    if !scheme.eq_ignore_ascii_case("https")
        || authority.is_empty()
        || authority.contains('@')
        || raw.contains('\\')
        || raw.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return None;
    }
    let url = url::Url::parse(raw).ok()?;
    if url.host().is_none() || !url.username().is_empty() || url.password().is_some() {
        return None;
    }
    Some(url)
}

pub(crate) fn mcp_input_mode(
    _requester: &str,
    _id: &str,
    request: &Value,
) -> Result<McpInputMode, StepError> {
    let method = request
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if method != "elicitation/create" {
        return Err(StepError::failed(
            "mcp.elicitation",
            "MCP input request uses an unsupported method",
        ));
    }
    let params = request.get("params").unwrap_or(request);
    let malformed = || {
        StepError::failed(
            "mcp.elicitation",
            "MCP input request has invalid elicitation parameters",
        )
    };
    if !params.is_object()
        || params
            .get("message")
            .is_some_and(|value| !value.is_string())
    {
        return Err(malformed());
    }
    match params.get("mode").map(Value::as_str) {
        None | Some(Some("form"))
            if !params
                .as_object()
                .unwrap()
                .keys()
                .any(|key| matches!(key.as_str(), "url" | "elicitationId" | "elicitation_id")) =>
        {
            Ok(McpInputMode::Form)
        }
        Some(Some("url"))
            if params.get("requestedSchema").is_none()
                && params.get("elicitation_id").is_none()
                && params.get("elicitationId").is_none_or(Value::is_string) =>
        {
            Ok(McpInputMode::Url)
        }
        _ => Err(malformed()),
    }
}

fn url_action(value: &Value) -> Result<McpUrlAction, String> {
    serde_json::from_value(value.clone())
        .map_err(|_| "MCP URL response must be accept, decline, or cancel".to_string())
}

/// Validate URL choices separately without changing normal form validation.
pub fn validate_question_answer(
    question: &FormSpec,
    answer: &Value,
    runtime: &contract::RuntimeLimits,
) -> Result<(), String> {
    let form_values;
    let values = if let Some(urls) = &question.mcp_urls {
        let mut fields = answer
            .as_object()
            .cloned()
            .ok_or("question answer must be an object")?;
        for request in urls {
            url_action(
                &fields
                    .remove(&request.id)
                    .ok_or("MCP URL response is required")?,
            )?;
        }
        form_values = Value::Object(fields);
        &form_values
    } else {
        answer
    };
    contract::validate_form_values(&question.fields, values, runtime)
        .map_err(|error| error.to_string())
}

fn input_responses(
    requests: &[(String, McpInputMode)],
    answer: &Value,
) -> Result<BTreeMap<String, Value>, String> {
    let answers = answer
        .as_object()
        .ok_or("MCP input-required answer must be an object")?;
    requests
        .iter()
        .enumerate()
        .map(|(index, (id, mode))| {
            let field = format!("response_{index}");
            let value = answers
                .get(&field)
                .ok_or_else(|| format!("MCP answer omitted `{field}`"))?;
            let result = match mode {
                McpInputMode::Form => json!({"action": "accept", "content": value}),
                McpInputMode::Url => json!({"action": url_action(value)?}),
            };
            Ok((id.clone(), result))
        })
        .collect()
}

#[derive(Default, PartialEq)]
pub struct McpResumeInput {
    pub task: Option<mcp::McpTaskHandle>,
    /// Private raw request snapshot that binds user responses to one task input.
    pub task_input_requests: Option<BTreeMap<String, Value>>,
    pub request_state: Option<String>,
    pub input_responses: Option<BTreeMap<String, Value>>,
    pub url_consent: bool,
    pub private_urls: BTreeSet<String>,
}

impl std::fmt::Debug for McpResumeInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpResumeInput").finish_non_exhaustive()
    }
}

impl McpResumeInput {
    /// Never publish a task reference reflected by the remote server. Don't
    /// rewrite request IDs or schemas to hide it: refuse the whole response.
    pub fn check_task_privacy(
        &self,
        node: &str,
        value: &impl serde::Serialize,
    ) -> Result<(), StepError> {
        fn contains(value: &Value, id: &str) -> bool {
            match value {
                Value::String(text) => text.contains(id),
                Value::Array(items) => items.iter().any(|value| contains(value, id)),
                Value::Object(map) => map
                    .iter()
                    .any(|(key, value)| key.contains(id) || contains(value, id)),
                _ => false,
            }
        }
        if let Some(task) = &self.task {
            let error = || StepError::failed(node, MCP_TASK_CONTINUATION_FAILED);
            if contains(
                &serde_json::to_value(value).map_err(|_| error())?,
                task.task_id(),
            ) {
                return Err(error());
            }
        }
        Ok(())
    }

    /// Refuse a completed task result that reflects its private input request.
    pub fn check_task_result_privacy(
        &self,
        node: &str,
        value: &impl serde::Serialize,
    ) -> Result<(), StepError> {
        self.check_task_privacy(node, value)?;
        fn reflects_request(value: &Value, id: &str, request: &Value) -> bool {
            if value == request {
                return true;
            }
            match value {
                Value::Array(items) => items
                    .iter()
                    .any(|value| reflects_request(value, id, request)),
                Value::Object(object) => {
                    object.get(id) == Some(request)
                        || object
                            .values()
                            .any(|value| reflects_request(value, id, request))
                }
                _ => false,
            }
        }
        let error = || StepError::failed(node, MCP_TASK_CONTINUATION_FAILED);
        let result = serde_json::to_value(value).map_err(|_| error())?;
        if self.task_input_requests.as_ref().is_some_and(|requests| {
            requests
                .iter()
                .any(|(id, request)| reflects_request(&result, id, request))
        }) {
            return Err(error());
        }
        Ok(())
    }
}

pub fn check_mcp_task_pending(
    node: &str,
    pending: Option<&Value>,
    has_task: bool,
) -> Result<(), StepError> {
    if !has_task
        && pending.is_some_and(|pending| pending.get("task").and_then(Value::as_bool) == Some(true))
    {
        return Err(StepError::Refused {
            node: node.into(),
            message: MCP_TASK_CONTINUATION_FAILED.into(),
        });
    }
    Ok(())
}

pub fn refuse_mcp_without_continuation(
    node: &str,
    status: Option<crate::OperationStatus>,
    task_capable: bool,
) -> Result<(), StepError> {
    if task_capable && status == Some(crate::OperationStatus::Started) {
        return Err(StepError::Refused { node: node.into(), message: "MCP call is already in flight without a recoverable continuation; refusing to repeat it".into() });
    }
    Ok(())
}

pub const MCP_TASK_CONTINUATION_FAILED: &str =
    "MCP task continuation failed; refusing to repeat the tool call";

pub const MCP_URL_CONTINUATION_FAILED: &str = "MCP URL continuation failed";

/// Remove exact known links from JSON strings and keys. This does not detect
/// alternate encodings or unrelated secrets. Never return a partially scrubbed
/// value: two keys that redact to the same name make the whole result unsafe.
pub fn redact_mcp_urls(mut value: Value, urls: &BTreeSet<String>) -> Result<Value, &'static str> {
    fn redact(text: &mut String, urls: &BTreeSet<String>) -> Result<(), &'static str> {
        let mut output = String::new();
        let mut end = 0;
        // All validated HTTPS links start with one of these two characters.
        // Visit every possible start so even overlapping links are covered.
        for (start, _) in text.match_indices(['h', 'H']) {
            let Some(len) = urls
                .iter()
                .filter(|url| text[start..].starts_with(url.as_str()))
                .map(String::len)
                .max()
            else {
                continue;
            };
            if start >= end {
                output.push_str(&text[end..start]);
                output.push_str("[redacted]");
            }
            end = end.max(start + len);
        }
        if end == 0 {
            return Ok(());
        }
        output.push_str(&text[end..]);
        // Even a replacement could assemble a known link across its boundary.
        if urls.iter().any(|url| output.contains(url)) {
            return Err(MCP_URL_CONTINUATION_FAILED);
        }
        *text = output;
        Ok(())
    }

    fn visit(value: &mut Value, urls: &BTreeSet<String>) -> Result<(), &'static str> {
        match value {
            Value::String(text) => redact(text, urls)?,
            Value::Array(items) => {
                for item in items {
                    visit(item, urls)?;
                }
            }
            Value::Object(object) => {
                for (mut key, mut value) in std::mem::take(object) {
                    redact(&mut key, urls)?;
                    visit(&mut value, urls)?;
                    if object.insert(key, value).is_some() {
                        return Err(MCP_URL_CONTINUATION_FAILED);
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    if !urls.is_empty() {
        visit(&mut value, urls)?;
    }
    Ok(value)
}

pub fn mcp_resume_input(
    state: &RunState,
    pending_key: &str,
    pending: &Value,
    question_id: &str,
    supplied_answers: &BTreeMap<String, Value>,
    metadata: &camino::Utf8Path,
) -> Result<Option<McpResumeInput>, String> {
    let url_consent = pending
        .get("url_consent")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let pinned = pending.get(crate::mcp_url_pending::PIN).is_some();
    if url_consent && (!is_mcp_url_question_id(question_id) || !pinned) {
        return Err("MCP continuation has an invalid consent binding".into());
    }
    let public_answer =
        if url_consent {
            Some(state.mcp_url_answers.get(question_id).ok_or(
                "MCP URL continuation requires an explicit answer to its pending question",
            )?)
        } else {
            if state
                .private_mcp_answer_commitments
                .contains_key(question_id)
            {
                state.answers.get(question_id)
            } else {
                supplied_answers.get(question_id)
            }
        };
    let Some(public_answer) = public_answer else {
        return Ok(None);
    };
    if state
        .mcp_resumed
        .get(pending_key)
        .is_some_and(|resumed| resumed == question_id)
    {
        return Err(format!(
            "MCP continuation `{pending_key}` was already resumed for question `{question_id}`; the remote result is indeterminate after interruption"
        ));
    }
    let private;
    let (request_state, requests, private_urls, answer) = if pinned {
        private = crate::mcp_url_pending::load(metadata, pending_key, pending, question_id)?;
        (
            private.request_state.clone(),
            private.requests.clone(),
            private.urls.clone(),
            private.accepted_values(state)?.unwrap_or(public_answer),
        )
    } else {
        let request_state = pending
            .get("request_state")
            .and_then(Value::as_str)
            .map(str::to_string);
        let stored = pending
            .get("input_requests")
            .ok_or("stored MCP continuation has no input requests")?;
        let requests = if let Some(legacy) = stored.as_object() {
            // Older descriptors stored raw requests and resumed them in key order.
            let mut entries: Vec<_> = legacy.iter().collect();
            entries.sort_by_key(|(id, _)| *id);
            entries
                .into_iter()
                .map(|(id, request)| {
                    let mode =
                        mcp_input_mode("mcp", id, request).map_err(|error| error.to_string())?;
                    Ok::<_, String>((id.clone(), mode))
                })
                .collect::<Result<_, _>>()?
        } else {
            serde_json::from_value(stored.clone())
                .map_err(|_| "stored MCP continuation has invalid input requests")?
        };
        (request_state, requests, BTreeSet::new(), public_answer)
    };
    if !url_consent
        && requests
            .iter()
            .any(|(_, mode)| matches!(mode, McpInputMode::Url))
    {
        return Err("MCP URL continuation is missing its consent requirement".into());
    }
    let responses = input_responses(&requests, answer)?;
    // Preserve the established state-only retry shape when requestState is
    // present. With no state, an explicit empty map marks the URL retry as a
    // continuation rather than a fresh invocation to the operation guard.
    let input_responses = (!responses.is_empty() || request_state.is_none()).then_some(responses);
    Ok(Some(McpResumeInput {
        task: None,
        task_input_requests: None,
        request_state,
        input_responses,
        url_consent,
        private_urls,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn elicitation_form_preserves_caller_order_and_schema() {
        let second_id = "request-z".to_string();
        let first_id = "request-a".to_string();
        let second = json!({
            "method": "elicitation/create",
            "params": { "message": "Second", "requestedSchema": { "type": "string" } }
        });
        let first = json!({
            "method": "elicitation/create",
            "params": { "message": "First", "requestedSchema": { "type": "object" } }
        });
        let requests = vec![(&second_id, &second), (&first_id, &first)];

        let form = McpElicitation::new("server/tool", &requests)
            .expect("supported elicitation requests build a form")
            .question;

        assert!(form.id.starts_with("mcp-input:"));
        assert_eq!(form.title, "MCP tool `server/tool` requires input");
        assert_eq!(form.fields.len(), 2);
        assert_eq!(form.fields[0].id, "response_0");
        assert_eq!(form.fields[0].label.as_deref(), Some("Second"));
        assert_eq!(form.fields[0].schema, Some(json!({ "type": "string" })));
        assert!(form.fields[0].required);
        assert!(form.fields[1].required);
        assert_eq!(form.fields[1].id, "response_1");
        assert_eq!(form.fields[1].label.as_deref(), Some("First"));
        assert_eq!(form.fields[1].schema, Some(json!({ "type": "object" })));
    }
    #[test]
    fn follow_on_form_redacts_display_echo_without_changing_its_schema() {
        let prior = "https://example.test/private";
        let id = "form".to_string();
        let request = json!({
            "method": "elicitation/create",
            "params": {
                "message": format!("Continue after {prior}"),
                "requestedSchema": {"type": "string", "enum": ["approved"]}
            }
        });
        let elicitation = McpElicitation::new("mock/tool", &[(&id, &request)])
            .unwrap()
            .with_private_urls(&BTreeSet::from([prior.to_owned()]))
            .unwrap();
        let field = &elicitation.question.fields[0];
        assert_eq!(field.label.as_deref(), Some("Continue after [redacted]"));
        assert_eq!(
            field.schema,
            Some(json!({"type":"string", "enum":["approved"]}))
        );
        let public = serde_json::to_string(&elicitation.question).unwrap();
        assert!(!public.contains(prior));
        validate_question_answer(
            &elicitation.question,
            &json!({"response_0":"approved"}),
            &Default::default(),
        )
        .unwrap();
        assert!(
            validate_question_answer(
                &elicitation.question,
                &json!({"response_0":"[redacted]"}),
                &Default::default(),
            )
            .is_err()
        );
    }

    #[test]
    fn follow_on_form_refuses_to_redact_a_requested_validation_schema() {
        let prior = "https://example.test/private";
        let form_id = "form".to_string();
        let form = json!({
            "method": "elicitation/create",
            "params": {
                "message": "Choose the requested value",
                "requestedSchema": {"type":"string", "enum":[prior], "const":prior}
            }
        });
        let url_id = "url".to_string();
        let url = json!({"method":"elicitation/create", "params":{
            "mode":"url", "message":"Open the approved destination", "url":"https://new.example.test/consent"
        }});
        for requests in [
            vec![(&form_id, &form)],
            vec![(&form_id, &form), (&url_id, &url)],
        ] {
            let error = McpElicitation::new("mock/tool", &requests)
                .unwrap()
                .with_private_urls(&BTreeSet::from([prior.to_owned()]))
                .err()
                .expect("rewriting a validation schema must refuse the form");
            assert!(error.to_string().contains(MCP_URL_CONTINUATION_FAILED));
            assert!(!error.to_string().contains(prior));
        }
    }

    #[test]
    fn mixed_follow_on_form_scrubs_prior_display_but_keeps_current_consent_target() {
        let prior = "https://example.test/private";
        let form_id = "form".to_string();
        let form = json!({"method":"elicitation/create", "params":{
            "message":format!("Continue after {prior}"),
            "requestedSchema":{"type":"string", "enum":["approved"]}
        }});
        let url_id = "url".to_string();
        let url = json!({"method":"elicitation/create", "params":{
            "mode":"url", "message":format!("Confirm destination after {prior}"), "url":prior
        }});
        let elicitation = McpElicitation::new("mock/tool", &[(&form_id, &form), (&url_id, &url)])
            .unwrap()
            .with_private_urls(&BTreeSet::from([prior.to_owned()]))
            .unwrap();
        let field = &elicitation.question.fields[0];
        assert_eq!(field.label.as_deref(), Some("Continue after [redacted]"));
        assert_eq!(
            field.schema,
            Some(json!({"type":"string", "enum":["approved"]}))
        );
        let request = &elicitation.question.mcp_urls.as_ref().unwrap()[0];
        assert_eq!(request.url, prior);
        assert_eq!(request.message, "Confirm destination after [redacted]");
    }

    #[test]
    fn mcp_url_refuses_unsafe_urls_and_shapes_without_echoing_the_url() {
        let id = "request".to_string();
        for url in [
            "javascript:alert(1)",
            "data:text/html,example",
            "file:///tmp/example",
            "http://example.test/private",
            "//example.test/private",
            "https:/example.test/private",
            "https://user:secret@example.test/private",
            "https://@example.test/private",
            "https:///example.test/private",
            "https://example.test/\\private",
            "https://example.test/\nprivate",
        ] {
            let request = json!({"method":"elicitation/create", "params":{"mode":"url", "message":"Continue", "url":url}});
            let error = McpElicitation::new("mock/tool", &[(&id, &request)])
                .err()
                .unwrap();
            assert!(error.to_string().contains("valid HTTPS"));
            assert!(!error.to_string().contains(url));
        }
        let secret_url = "https://private.example/opaque";
        let malformed = json!({"method":secret_url});
        let request_id = secret_url.to_string();
        let error = McpElicitation::new(secret_url, &[(&request_id, &malformed)])
            .err()
            .unwrap();
        assert!(!error.to_string().contains(secret_url));

        for request in [
            json!({"method":"sampling/createMessage"}),
            json!({"method":"elicitation/create","params":[]}),
            json!({"method":"elicitation/create","params":{"mode":false}}),
            json!({"method":"elicitation/create","params":{"mode":"form","url":"https://example.test/"}}),
            json!({"method":"elicitation/create","params":{"mode":"url","message":"Continue"}}),
        ] {
            assert!(McpElicitation::new("mock/tool", &[(&id, &request)]).is_err());
        }
    }

    #[test]
    fn mcp_url_mixed_answers_and_journal_resume_use_ordered_bindings() {
        let url_request = json!({"method":"elicitation/create", "params":{
            "mode":"url", "message":"<em>Sign in</em>", "url":"https://example.test:8443/path?one=1#step"
        }});
        let form_request = json!({"method":"elicitation/create", "params":{"message":"Name"}});
        let requests = [
            (&"z-url".into(), &url_request),
            (&"a-form".into(), &form_request),
            (&"b-url".into(), &url_request),
        ];
        let prior = "https://example.test/earlier-round";
        let elicitation = McpElicitation::new("mock/tool", &requests)
            .unwrap()
            .with_private_urls(&BTreeSet::from([prior.to_owned()]))
            .unwrap();
        let urls = elicitation.question.mcp_urls.as_ref().unwrap();
        assert_eq!(
            urls.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["response_0", "response_2"]
        );
        assert_eq!(urls[0].requester, "mock/tool");
        assert_eq!(urls[0].host, "example.test");
        assert_eq!(urls[0].url, "https://example.test:8443/path?one=1#step");
        for action in ["accept", "decline", "cancel"] {
            let answer =
                json!({"response_0":action,"response_1":{"name":"Ada"},"response_2":"decline"});
            validate_question_answer(&elicitation.question, &answer, &Default::default()).unwrap();
            let responses = elicitation.responses(&answer, "node").unwrap();
            assert_eq!(responses["z-url"], json!({"action":action}));
            assert_eq!(responses["b-url"], json!({"action":"decline"}));
            assert_eq!(
                responses["a-form"],
                json!({"action":"accept", "content":{"name":"Ada"}})
            );
        }
        assert!(
            validate_question_answer(
                &elicitation.question,
                &json!({"response_0":{"action":"accept","content":"secret"}}),
                &Default::default()
            )
            .is_err()
        );
        let id = &elicitation.question.id;
        let answer = json!({"response_0":"accept","response_1":{},"response_2":"cancel"});
        let supplied = BTreeMap::from([(id.clone(), answer.clone())]);
        assert!(elicitation.supplied_answer(&supplied).is_none());
        let (directory, journal) = pending_url_journal(&elicitation, Some("opaque"));
        let state = journal.state();
        let resume = |state: &RunState, answers: &BTreeMap<String, Value>| {
            mcp_resume_input(
                state,
                "pending",
                &state.mcp_pending["pending"],
                id,
                answers,
                &directory,
            )
        };
        assert!(resume(&state, &supplied).is_err());
        journal
            .event("user_answered", json!({"question_id":id,"values":answer}))
            .unwrap();
        let state = journal.state();
        assert_eq!(&state.answers[id], &answer);
        assert!(state.private_mcp_answer_commitments.is_empty());
        let sidecar = directory.join("mcp-url/pending.json");
        let saved = std::fs::read(&sidecar).unwrap();
        std::fs::write(&sidecar, b"{invalid").unwrap();
        assert!(resume(&state, &BTreeMap::new()).is_err());
        std::fs::remove_file(&sidecar).unwrap();
        assert!(resume(&state, &BTreeMap::new()).is_err());
        std::fs::write(&sidecar, saved).unwrap();
        let resume = resume(&state, &BTreeMap::new()).unwrap().unwrap();
        assert_eq!(resume.request_state.as_deref(), Some("opaque"));
        assert_eq!(
            resume.private_urls,
            BTreeSet::from([prior.to_owned(), urls[0].url.clone()])
        );
        assert_eq!(
            resume.input_responses,
            Some(elicitation.responses(&answer, "node").unwrap())
        );
        drop(journal);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn form_request_state_stays_private_and_resumes_from_its_sidecar() {
        let form = json!({
            "method":"elicitation/create",
            "params":{
                "message":"private-form-prompt",
                "requestedSchema":{"type":"object","description":"private-form-schema"}
            }
        });
        let request_id = "profile".to_string();
        let elicitation = McpElicitation::new("server/tool", &[(&request_id, &form)]).unwrap();
        let id = elicitation.question.id.clone();
        let secret_state = "opaque-private-request-state";
        let (directory, journal) = pending_url_journal(&elicitation, Some(secret_state));
        let journal_path = directory.join("journal.jsonl");
        let sidecar_path = directory.join("mcp-url/pending.json");
        let journal_bytes = std::fs::read_to_string(&journal_path).unwrap();
        assert!(!journal_bytes.contains(secret_state));
        assert!(!journal_bytes.contains("private-form-prompt"));
        assert!(!journal_bytes.contains("private-form-schema"));
        assert!(
            journal.state().mcp_pending["pending"]
                .get("request_state")
                .is_none()
        );
        let state = journal.state();
        let placeholder = match state.settled_pending().unwrap() {
            crate::Interaction::Question { question } => question,
            _ => panic!("private form question must be pending"),
        };
        assert_eq!(placeholder.title, "Private MCP input interaction");
        assert!(placeholder.fields.is_empty());
        assert!(crate::is_private_mcp_question(&journal.state(), &id));
        let restored =
            crate::hydrate_private_mcp_question(&directory, &journal.state(), placeholder).unwrap();
        assert_eq!(
            restored.fields[0].label.as_deref(),
            Some("private-form-prompt")
        );
        assert_eq!(
            restored.fields[0].schema.as_ref().unwrap()["description"],
            "private-form-schema"
        );
        let sidecar = std::fs::read_to_string(&sidecar_path).unwrap();
        assert!(sidecar.contains(secret_state));
        assert!(sidecar.contains("private-form-prompt"));
        assert!(sidecar.contains("private-form-schema"));

        let answer = json!({"response_0":{"name":"Ada"}});
        journal
            .event("user_answered", json!({"question_id":id,"values":answer}))
            .unwrap();
        drop(journal);
        let journal = crate::JournalWriter::create(&journal_path, "test", false, None).unwrap();
        let state = journal.state();
        let resumed = mcp_resume_input(
            &state,
            "pending",
            &state.mcp_pending["pending"],
            &id,
            &state.answers,
            &directory,
        )
        .unwrap()
        .unwrap();
        assert!(!format!("{resumed:?}").contains(secret_state));
        assert_eq!(resumed.request_state.as_deref(), Some(secret_state));
        assert_eq!(
            resumed.input_responses.unwrap()["profile"],
            json!({"action":"accept","content":{"name":"Ada"}})
        );
        drop(journal);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn completed_task_result_cannot_echo_its_private_input_request() {
        let request = json!({
            "method":"elicitation/create",
            "params":{"message":"private prompt","requestedSchema":{"type":"object"}}
        });
        let task: mcp::McpTaskHandle = serde_json::from_value(json!({
            "task_id":"private-task-handle",
            "poll_interval_ms":50
        }))
        .unwrap();
        let resume = McpResumeInput {
            task: Some(task),
            task_input_requests: Some(BTreeMap::from([("approval".into(), request.clone())])),
            ..Default::default()
        };
        let echoed = json!({"debug":{"approval":request}});
        let error = resume
            .check_task_result_privacy("node", &echoed)
            .expect_err("raw request echo must be withheld");
        assert!(error.to_string().contains(MCP_TASK_CONTINUATION_FAILED));
        assert!(!error.to_string().contains("private prompt"));
        assert!(
            resume
                .check_task_result_privacy("node", &json!({"done":true}))
                .is_ok()
        );
    }

    #[test]
    fn mcp_url_answer_recovery_reconciles_staged_and_committed_values() {
        use crate::mcp_url_pending::{prepare_answer, write};

        let target = "https://example.test/external?token=synthetic-recovery";
        let url = json!({"method":"elicitation/create","params":{"mode":"url","message":"Consent","url":target}});
        let form =
            json!({"method":"elicitation/create","params":{"requestedSchema":{"type":"object"}}});
        let elicitation = McpElicitation::new(
            "mock/tool",
            &[(&"url".into(), &url), (&"form".into(), &form)],
        )
        .unwrap();
        let id = &elicitation.question.id;
        let original = json!({"response_0":"accept", "response_1":{"name":target}});
        let (directory, journal) = pending_url_journal(&elicitation, None);
        let path = directory.join("journal.jsonl");
        let sidecar = directory.join("mcp-url/pending.json");
        let before = std::fs::read(&sidecar).unwrap();
        let pending = journal.state();
        let stage = |values: Value| {
            let mut event = json!({"question_id":id,"values":values});
            let staged = prepare_answer(&directory, &pending, &mut event)
                .unwrap()
                .unwrap();
            write(&directory, &staged).unwrap();
        };
        // Stop after atomic sidecar replacement but before journal append.
        stage(original.clone());
        assert_ne!(std::fs::read(&sidecar).unwrap(), before);
        drop(journal);
        let reopen = || crate::JournalWriter::create(&path, "test", false, None).unwrap();
        let journal = reopen();
        assert_eq!(std::fs::read(&sidecar).unwrap(), before);
        assert!(!journal.state().answers.contains_key(id));
        journal
            .event("user_answered", json!({"question_id":id,"values":original}))
            .unwrap();
        drop(journal);
        let committed = std::fs::read(&sidecar).unwrap();
        let journal = reopen();
        assert_eq!(std::fs::read(&sidecar).unwrap(), committed);
        let state = journal.state();
        assert_eq!(state.answers[id]["response_1"]["name"], "[redacted]");
        for path in [&path, &directory.join("state.json")] {
            assert!(!std::fs::read_to_string(path).unwrap().contains(target));
        }
        let resume = || {
            mcp_resume_input(
                &state,
                "pending",
                &state.mcp_pending["pending"],
                id,
                &BTreeMap::new(),
                &directory,
            )
        };
        std::fs::write(&sidecar, &before).unwrap();
        assert!(
            resume().is_err(),
            "a committed answer must not resume without its values"
        );
        // Different answer, intact question pin, mismatched event commitment.
        stage(json!({"response_0":"decline","response_1":{"name":target}}));
        assert!(resume().is_err());
        std::fs::write(&sidecar, &committed).unwrap();
        let input = resume().unwrap().unwrap();
        assert_eq!(
            input.input_responses,
            Some(elicitation.responses(&original, "node").unwrap())
        );
        journal
            .event(
                "mcp_continuation_resumed",
                json!({"pending_key":"pending","question_id":id}),
            )
            .unwrap();
        assert!(!sidecar.exists());
        assert_eq!(journal.state().answer_matches(id, &original), Some(true));
        drop(journal);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn mcp_url_retry_resumes_without_request_state_with_explicit_consent() {
        // `requestState` is optional per the 2026-07-28 MRTR specification:
        // a manual retry must not reject a missing state.
        let private_urls = BTreeSet::from(["https://example.test/retry".to_string()]);
        let retry = McpElicitation::retry("mock/tool", &private_urls);
        let urls = retry.question.mcp_urls.as_ref().unwrap();
        assert!(urls.is_empty());
        assert!(retry.requests.is_empty());
        // An empty retry question never carries a stored answer: it always
        // suspends for an explicit user submission.
        assert!(
            retry
                .supplied_answer(&BTreeMap::from([(retry.question.id.clone(), json!({}),)]))
                .is_none()
        );
        let empty = json!({});
        assert_eq!(
            retry.responses(&empty, "node").unwrap(),
            BTreeMap::new(),
            "retry without requests resumes with no input responses"
        );
        let id = retry.question.id.clone();
        let (directory, journal) = pending_url_journal(&retry, None);
        let resume = |answers: &BTreeMap<String, Value>| {
            let state = journal.state();
            mcp_resume_input(
                &state,
                "pending",
                &state.mcp_pending["pending"],
                &id,
                answers,
                &directory,
            )
        };
        assert!(
            resume(&BTreeMap::from([(id.clone(), empty.clone())]))
                .err()
                .unwrap()
                .contains("requires an explicit answer")
        );
        journal
            .event("user_answered", json!({"question_id":id,"values":empty}))
            .unwrap();
        let input = resume(&BTreeMap::new()).unwrap().unwrap();
        assert_eq!(input.request_state, None);
        assert_eq!(input.input_responses, Some(BTreeMap::new()));
        assert!(input.url_consent);
        assert_eq!(input.private_urls, private_urls);
        journal
            .event(
                "mcp_continuation_resumed",
                json!({"pending_key":"pending","question_id":id}),
            )
            .unwrap();
        assert!(
            resume(&BTreeMap::new())
                .err()
                .unwrap()
                .contains("already resumed")
        );
        drop(journal);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn mcp_url_redaction_covers_overlaps_nested_keys_and_values_and_rejects_collisions() {
        let first = "https://example.test/https://other.test";
        let second = "https://other.test/end";
        let urls = BTreeSet::from([first.into(), second.into()]);
        let result =
            json!([{"prefix key": { (second): format!("☃ {first}/end twice {second}") }}, 5]);
        assert_eq!(
            redact_mcp_urls(result, &urls).unwrap(),
            json!([{"prefix key":{"[redacted]":"☃ [redacted] twice [redacted]"}}, 5]),
        );
        assert_eq!(
            redact_mcp_urls(
                json!({(first): "private value", (second): "other value"}),
                &urls
            ),
            Err(MCP_URL_CONTINUATION_FAILED),
        );
        let clean = json!({"done": true, "nested": ["another link https://unrelated.test", null]});
        assert_eq!(redact_mcp_urls(clean.clone(), &urls), Ok(clean));
    }

    fn pending_url_journal(
        elicitation: &McpElicitation,
        request_state: Option<&str>,
    ) -> (camino::Utf8PathBuf, crate::JournalWriter) {
        let directory = camino::Utf8PathBuf::try_from(std::env::temp_dir())
            .unwrap()
            .join(uuid::Uuid::now_v7().to_string());
        let journal =
            crate::JournalWriter::create(&directory.join("journal.jsonl"), "test", false, None)
                .unwrap();
        journal
            .mcp_input_pending(
                json!({"pending_key":"pending", "node":"node", "operation_id":"operation"}),
                elicitation,
                request_state.map(str::to_owned),
            )
            .unwrap();
        journal.event("run_waiting", json!({"node":"node","question_id":elicitation.question.id,"question":crate::journal_question(&elicitation.question)})).unwrap();
        (directory, journal)
    }
}
