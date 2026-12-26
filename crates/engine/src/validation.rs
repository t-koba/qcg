use model::Finding;
use serde_json::Value;

pub const MAX_SCHEMA_FINDINGS_COUNT: usize = 64;
pub const MAX_SCHEMA_FINDING_MESSAGE_BYTES: usize = 1024;
pub const MAX_SCHEMA_FINDINGS_BYTES: usize = 32 * 1024;

pub fn validate_json_schema_findings(
    schema: &Value,
    value: &Value,
    location: &str,
) -> Vec<Finding> {
    let validator = match policy::compile_bounded_validator(schema) {
        Ok(validator) => validator,
        Err(error) => {
            return vec![error_finding(
                format!("invalid JSON Schema: {error}"),
                location,
            )];
        }
    };
    let mut findings = Vec::new();
    // Compact JSON for a nonempty list costs one opening bracket plus
    // each encoded finding and its following comma or closing bracket.
    let mut bytes = 1;
    let mut scratch = Vec::new();
    let mut size = |finding: &Finding| {
        scratch.clear();
        serde_json::to_writer(&mut scratch, finding)
            .expect("Finding values contain only JSON-serializable fields");
        scratch.len() + 1
    };
    for error in validator.iter_errors(value) {
        if findings.len() < MAX_SCHEMA_FINDINGS_COUNT {
            let finding = error_finding(
                format!("{}: {error}", error.schema_path()),
                &join_instance_location(location, value, error.instance_path().as_str()),
            );
            let next = bytes + size(&finding);
            if next <= MAX_SCHEMA_FINDINGS_BYTES {
                bytes = next;
                findings.push(finding);
                continue;
            }
        }
        // Make room for the marker only after observing a real overflow.
        let mut omitted = 1;
        loop {
            let marker = error_finding(
                format!(
                    "JSON Schema validation findings truncated: at least {omitted} additional violation(s) omitted; limits are {MAX_SCHEMA_FINDINGS_COUNT} findings, {MAX_SCHEMA_FINDINGS_BYTES} bytes total, and {MAX_SCHEMA_FINDING_MESSAGE_BYTES} bytes per message"
                ),
                location,
            );
            if findings.len() < MAX_SCHEMA_FINDINGS_COUNT
                && bytes + size(&marker) <= MAX_SCHEMA_FINDINGS_BYTES
            {
                findings.push(marker);
                return findings;
            }
            let removed = findings.pop().expect("the bounded marker fits on its own");
            bytes -= size(&removed);
            omitted += 1;
        }
    }
    findings
}

fn error_finding(message: String, location: &str) -> Finding {
    Finding::error(
        truncate_utf8(&message, MAX_SCHEMA_FINDING_MESSAGE_BYTES),
        Some(truncate_utf8(location, MAX_SCHEMA_FINDING_MESSAGE_BYTES)),
        None,
    )
}

fn truncate_utf8(value: &str, limit: usize) -> String {
    let marker = "...";
    if value.len() <= limit {
        return value.to_owned();
    }
    if limit <= marker.len() {
        return marker[..limit].to_owned();
    }
    let end = value.floor_char_boundary(limit - marker.len());
    let mut bounded = String::with_capacity(limit);
    bounded.push_str(&value[..end]);
    bounded.push_str(marker);
    bounded
}

// JSON Pointer tokens alone cannot distinguish the member "0" from
// array index 0. Follow the instance as we render each selector.
fn join_instance_location(base: &str, mut value: &Value, pointer: &str) -> String {
    let mut location = base.to_string();
    for token in pointer.split('/').skip(1) {
        if value.is_array()
            && let Ok(index) = token.parse::<usize>()
        {
            location.push('[');
            location.push_str(token);
            location.push(']');
            value = &value[index];
            continue;
        }
        let key = token.replace("~1", "/").replace("~0", "~");
        if matches!(
            key.as_bytes().first(),
            Some(b'a'..=b'z' | b'A'..=b'Z' | b'_')
        ) && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            location.push('.');
            location.push_str(&key);
        } else {
            location.push('[');
            location.push_str(&serde_json::to_string(&key).expect("JSON string"));
            location.push(']');
        }
        value = &value[&key];
    }
    location
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn schema_validator_reports_missing_required_property() {
        let schema = json!({
            "type": "object",
            "required": ["name"],
            "properties": { "name": { "type": "string" } }
        });
        let value = json!({});
        let findings = validate_json_schema_findings(&schema, &value, "$");
        assert_eq!(findings.len(), 1);
        assert!(findings[0].message.contains("required"));
        assert!(findings[0].message.contains("name"));
    }

    #[test]
    fn schema_validator_recurses_into_properties() {
        let schema = json!({
            "type": "object",
            "properties": {
                "rows": { "type": "array", "items": {
                    "properties": { "0": { "properties": {
                        "a.b/~": { "type": "integer" }
                    } } }
                } }
            }
        });
        let value = json!({ "rows": [{ "0": { "a.b/~": "three" } }] });
        let findings = validate_json_schema_findings(&schema, &value, "$");
        assert_eq!(
            findings[0].location.as_deref(),
            Some(r#"$.rows[0]["0"]["a.b/~"]"#)
        );
    }
}

#[cfg(test)]
mod validation_rules_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pattern_enum_and_min_items_are_enforced() {
        let schema = json!({
            "type": "object",
            "properties": {
                "id": { "type": "string", "pattern": "^[a-z]+$" },
                "kind": { "enum": ["a", "b"] },
                "items": { "type": "array", "minItems": 2 }
            }
        });
        let bad = json!({ "id": "", "kind": "zzz", "items": ["one"] });
        let findings = validate_json_schema_findings(&schema, &bad, "v");
        let text: Vec<&str> = findings.iter().map(|f| f.message.as_str()).collect();
        assert!(text.iter().any(|m| m.contains("pattern")), "{text:?}");
        assert!(text.iter().any(|m| m.contains("enum")), "{text:?}");
        assert!(text.iter().any(|m| m.contains("minItems")), "{text:?}");

        let good = json!({ "id": "abc", "kind": "a", "items": ["one", "two"] });
        assert!(validate_json_schema_findings(&schema, &good, "v").is_empty());
    }

    #[test]
    fn additional_properties_false_rejects_unknown_keys() {
        let schema = json!({
            "type": "object",
            "additionalProperties": false,
            "properties": { "id": { "type": "string" } }
        });
        let bad = json!({ "id": "x", "label": "extra" });
        let findings = validate_json_schema_findings(&schema, &bad, "v");
        assert!(findings.iter().any(|f| f.message.contains("label")));
        let good = json!({ "id": "x" });
        assert!(validate_json_schema_findings(&schema, &good, "v").is_empty());
    }

    #[test]
    fn object_keys_and_values_are_validated() {
        let schema = json!({
            "type": "object",
            "maxProperties": 1,
            "propertyNames": {
                "type": "string",
                "pattern": "^[a-z]+$",
                "not": { "pattern": "^reserved$" }
            },
            "additionalProperties": { "type": "string" }
        });
        let bad = json!({ "reserved": 1, "UPPER": "value", "extra": "value" });
        let findings = validate_json_schema_findings(&schema, &bad, "v");
        let text: Vec<&str> = findings
            .iter()
            .map(|finding| finding.message.as_str())
            .collect();
        assert!(
            text.iter()
                .any(|message| message.contains("/propertyNames/not")),
            "{text:?}"
        );
        assert!(
            text.iter()
                .any(|message| message.contains("/propertyNames/pattern")),
            "{text:?}"
        );
        assert!(
            text.iter()
                .any(|message| message.contains("/additionalProperties/type")),
            "{text:?}"
        );
        assert!(
            text.iter()
                .any(|message| message.contains("/maxProperties")),
            "{text:?}"
        );

        let good = json!({ "source": "content" });
        assert!(validate_json_schema_findings(&schema, &good, "v").is_empty());
    }

    #[test]
    fn not_schema_accepts_values_that_do_not_match() {
        let schema = json!({ "type": "string", "not": { "pattern": "^manifest\\.toml$" } });
        assert!(validate_json_schema_findings(&schema, &json!("README.md"), "v").is_empty());
        assert!(!validate_json_schema_findings(&schema, &json!("manifest.toml"), "v").is_empty());
    }

    #[test]
    fn object_map_schema_is_closed_over_paths_and_content() {
        let schema = json!({
            "type": "object",
            "required": ["sources"],
            "properties": {
                "sources": {
                    "type": "object",
                    "maxProperties": 64,
                    "propertyNames": {
                        "type": "string",
                        "pattern": "^(?:[A-Za-z0-9_-]+|\\.[A-Za-z0-9_-]+|[A-Za-z0-9_-]+(?:\\.[A-Za-z0-9_-]+)+)(?:/(?:[A-Za-z0-9_-]+|\\.[A-Za-z0-9_-]+|[A-Za-z0-9_-]+(?:\\.[A-Za-z0-9_-]+)+))*$",
                        "not": { "pattern": "^manifest\\.toml$" }
                    },
                    "additionalProperties": { "type": "string" }
                }
            },
            "additionalProperties": false
        });
        let valid = json!({
            "sources": {
                "README.md": "readme",
                "templates/artifact.txt.j2": "artifact"
            }
        });
        assert!(validate_json_schema_findings(&schema, &valid, "$").is_empty());

        for path in [
            "../escape.txt",
            "/absolute.txt",
            "templates/../escape.txt",
            "manifest.toml",
        ] {
            let invalid = json!({
                "sources": { path: "content" }
            });
            assert!(
                !validate_json_schema_findings(&schema, &invalid, "$").is_empty(),
                "source path {path} must be rejected"
            );
        }

        let invalid_content = json!({
            "sources": { "README.md": 7 }
        });
        assert!(!validate_json_schema_findings(&schema, &invalid_content, "$").is_empty());
    }

    #[test]
    fn full_validator_reports_all_scalar_and_array_keyword_violations() {
        let schema = json!({
            "type": "object",
            "properties": {
                "name": { "type": "string", "minLength": 3 },
                "items": { "type": "array", "maxItems": 1 },
                "score": { "type": "number", "minimum": 10 }
            }
        });
        let value = json!({
            "name": "x",
            "items": [1, 2],
            "score": 2
        });
        let findings = validate_json_schema_findings(&schema, &value, "$");
        assert_eq!(findings.len(), 3, "{findings:?}");
        let messages = findings
            .iter()
            .map(|finding| finding.message.as_str())
            .collect::<Vec<_>>();
        assert!(messages.iter().any(|message| message.contains("minLength")));
        assert!(messages.iter().any(|message| message.contains("maxItems")));
        assert!(messages.iter().any(|message| message.contains("minimum")));
        assert!(
            findings
                .iter()
                .any(|finding| finding.location.as_deref() == Some("$.name"))
        );
        assert!(
            findings
                .iter()
                .any(|finding| finding.location.as_deref() == Some("$.items"))
        );
        assert!(
            findings
                .iter()
                .any(|finding| finding.location.as_deref() == Some("$.score"))
        );
    }

    #[test]
    fn full_validator_resolves_internal_refs_and_combinators() {
        let schema = json!({
            "$defs": {
                "positive": { "type": "integer", "minimum": 1 }
            },
            "type": "object",
            "properties": {
                "count": { "$ref": "#/$defs/positive" },
                "choice": {
                    "anyOf": [
                        { "type": "string", "minLength": 2 },
                        { "type": "integer", "minimum": 10 }
                    ]
                }
            }
        });
        let value = json!({ "count": 0, "choice": false });
        let findings = validate_json_schema_findings(&schema, &value, "response");
        assert!(
            findings.iter().any(
                |finding| finding.location.as_deref() == Some("response.count")
                    && finding.message.contains("minimum")
            ),
            "{findings:?}"
        );
        assert!(
            findings.iter().any(|finding| {
                finding.location.as_deref() == Some("response.choice")
                    && finding.message.contains("anyOf")
            }),
            "{findings:?}"
        );
    }

    #[test]
    fn findings_are_bounded_and_report_truncation() {
        let required = (0..MAX_SCHEMA_FINDINGS_COUNT)
            .map(|index| format!("required_{index}"))
            .collect::<Vec<_>>();
        let schema = json!({
            "type": "object",
            "required": required,
            "additionalProperties": false
        });
        let findings = validate_json_schema_findings(&schema, &json!({}), "response");
        assert_eq!(findings.len(), MAX_SCHEMA_FINDINGS_COUNT);
        assert!(
            findings
                .iter()
                .all(|finding| finding.message.contains("required_"))
        );

        // Escaping the location in JSON exhausts the byte budget first.
        let location = "\\".repeat(MAX_SCHEMA_FINDING_MESSAGE_BYTES);
        let findings = validate_json_schema_findings(&schema, &json!({}), &location);
        assert!(findings.len() < MAX_SCHEMA_FINDINGS_COUNT);
        assert!(findings.iter().any(|finding| {
            finding
                .message
                .contains("JSON Schema validation findings truncated")
        }));
        assert!(
            findings
                .iter()
                .all(|finding| finding.message.len() <= MAX_SCHEMA_FINDING_MESSAGE_BYTES)
        );
        assert!(serde_json::to_vec(&findings).unwrap().len() <= MAX_SCHEMA_FINDINGS_BYTES);

        let mut schema = schema;
        schema["required"]
            .as_array_mut()
            .unwrap()
            .push(json!("extra"));
        let overflow = validate_json_schema_findings(&schema, &json!({}), "response");
        assert_eq!(overflow.len(), MAX_SCHEMA_FINDINGS_COUNT);
        assert!(overflow.last().unwrap().message.contains("truncated"));
    }
}
