pub mod assets;
pub mod contract;
pub mod flow;
pub mod hooks;
pub mod llm;
pub mod metadata;
pub mod nodes;
pub mod outputs;
pub mod resources;
pub mod tools;
pub mod validate;
pub use contract::*;
#[cfg(test)]
pub(crate) use flow::*;
pub use hooks::*;
pub use llm::*;
pub use nodes::*;
pub use outputs::*;
pub use resources::*;
pub use tools::*;
pub use validate::*;
#[cfg(test)]
mod tests {

    #[test]
    fn asset_path_sets_reject_collisions_and_reserved_subtrees() {
        type AssetCase = (
            &'static [&'static str],
            &'static [&'static str],
            &'static str,
        );
        let cases: [AssetCase; 8] = [
            (
                &["Report.md", "report.md"],
                &[],
                "unsafe or colliding path set",
            ),
            (&["Maße", "MASSE"], &[], "unsafe or colliding path set"),
            (&["é", "e\u{301}"], &[], "unsafe or colliding path set"),
            (&["A", "a/x"], &[], "unsafe or colliding path set"),
            (&["A/x", "a/y"], &[], "unsafe or colliding path set"),
            (
                &["a/x", "a/y"],
                &["a"],
                "path set uses a file as a directory",
            ),
            (&["a/x", "a/y"], &["A/x"], "unsafe or colliding path set"),
            (
                &[],
                &["é", "e\u{301}/child"],
                "unsafe or colliding path set",
            ),
        ];
        for (files, dirs, expected) in cases {
            let mut manifest = manifest_with_llm_settings("");
            manifest.assets.files = files.iter().map(|path| String::from(*path)).collect();
            manifest.assets.dirs = dirs.iter().map(|path| String::from(*path)).collect();
            let error = assets::AssetRule
                .validate(&manifest)
                .expect_err("colliding or reserved asset paths must be rejected");
            assert_eq!(
                error.to_string(),
                format!("invalid manifest: {expected}"),
                "files {files:?} dirs {dirs:?}"
            );
        }
    }

    use super::*;
    use crate::{
        AgentFailureAction, AgentFailureCode, AssetSpec, FieldType, GeneratorMeta, InputField,
        InputSpec, InputStage, RecoverableAgentFailureCode,
    };
    use camino::Utf8PathBuf;
    use model::{ArtifactPreview, FileValue};
    use serde::Deserialize;
    use serde_json::Value;
    use std::collections::BTreeMap;
    fn manifest_with_llm_settings(settings: &str) -> Manifest {
        let max_tokens = if settings
            .lines()
            .any(|line| line.trim_start().starts_with("max_tokens"))
        {
            ""
        } else {
            "max_tokens = 2048"
        };
        toml::from_str(&format!(
            r#"
[generator]
id = "llm-settings"
name = "LLM Settings"
version = "0.1.0"
[llm]
{max_tokens}
{settings}
"#
        ))
        .expect("manifest should parse")
    }
    fn manifest_with_field(field: InputField) -> Manifest {
        Manifest {
            generator: GeneratorMeta {
                id: "test".into(),
                name: "Test".into(),
                version: "0.1.0".into(),
                description: String::new(),
                authors: vec![],
            },
            llm: None,
            inputs: InputSpec {
                stages: vec![InputStage {
                    id: "basic".into(),
                    when: None,
                    fields: vec![field],
                }],
            },
            resources: BTreeMap::new(),
            tools: BTreeMap::new(),
            permissions: Permissions::default(),
            secrets: BTreeMap::new(),
            runtime: RuntimeLimits::default(),
            budget: RunBudget::default(),
            flow: vec![],
            parallel: vec![],
            blocks: BTreeMap::new(),
            outputs: OutputSpec::default(),
            failure: FailurePolicy::default(),
            retention: RetentionPolicy::default(),
            audit: policy::AuditConfig::default(),
            hooks: Default::default(),
            assets: AssetSpec::default(),
            dependencies: BTreeMap::new(),
        }
    }
    fn input_field_defaults() -> InputField {
        InputField {
            id: String::new(),
            label: None,
            label_i18n: BTreeMap::new(),
            description: None,
            description_i18n: BTreeMap::new(),
            placeholder: None,
            placeholder_i18n: BTreeMap::new(),
            kind: FieldType::String,
            required: false,
            default: None,
            pattern: None,
            options: Vec::new(),
            option_labels_i18n: BTreeMap::new(),
            min_items: None,
            item_type: None,
            schema: None,
            options_from: None,
            ui: Default::default(),
        }
    }
    fn retry_node(id: &str, retry: Option<RetryPolicy>) -> NodeDef {
        NodeDef {
            id: id.into(),
            kind: StepType::literal("write"),
            needs: vec![],
            when: None,
            on_deps: OnDeps::default(),
            context: vec![],
            output: None,
            artifact: None,
            on_fail: None,
            failure: None,
            retry,
            reuse: None,
            params: toml::Table::new(),
        }
    }
    fn flow_manifest(nodes: Vec<NodeDef>) -> Manifest {
        Manifest {
            generator: GeneratorMeta {
                id: "test".into(),
                name: "Test".into(),
                version: "0.1.0".into(),
                description: String::new(),
                authors: vec![],
            },
            llm: None,
            inputs: InputSpec::default(),
            resources: BTreeMap::new(),
            tools: BTreeMap::new(),
            permissions: Permissions::default(),
            secrets: BTreeMap::new(),
            runtime: RuntimeLimits::default(),
            budget: RunBudget::default(),
            flow: nodes,
            parallel: Vec::new(),
            blocks: BTreeMap::new(),
            outputs: OutputSpec::default(),
            failure: FailurePolicy::default(),
            retention: RetentionPolicy::default(),
            audit: policy::AuditConfig::default(),
            hooks: Default::default(),
            assets: AssetSpec::default(),
            dependencies: BTreeMap::new(),
        }
    }
    #[test]
    fn decision_nodes_do_not_remove_chat_configuration_requirements() {
        let mut decision = retry_node("decision", None);
        decision.kind = StepType::literal("llm.decide");
        FlowNodeRule
            .validate(
                &flow_manifest(vec![decision.clone()]),
                &policy::OperationalLimits::default(),
            )
            .expect("decision nodes must not require chat configuration");
        for kind in [
            "llm.generate",
            "llm.fill",
            "llm.choose",
            "llm.agent",
            "llm.repair",
        ] {
            let mut chat = retry_node("chat", None);
            chat.kind = StepType::literal(kind);
            let error = FlowNodeRule
                .validate(
                    &flow_manifest(vec![decision.clone(), chat]),
                    &policy::OperationalLimits::default(),
                )
                .expect_err("chat nodes must still require chat configuration");
            assert!(error.to_string().contains("[llm] is not declared"));
        }
    }

    #[test]
    fn retry_policy_bounds_are_enforced() {
        let valid = flow_manifest(vec![retry_node(
            "flaky",
            Some(RetryPolicy {
                max_attempts: 3,
                backoff_ms: 100,
                timeout_secs: Some(30),
                on_indeterminate: RetryOnIndeterminate::Fail,
            }),
        )]);
        FlowNodeRule
            .validate(&valid, &policy::OperationalLimits::default())
            .expect("bounded retry policy should pass");
        let unset = flow_manifest(vec![retry_node("plain", None)]);
        FlowNodeRule
            .validate(&unset, &policy::OperationalLimits::default())
            .expect("omitted retry should pass");
        for (name, retry) in [
            (
                "zero attempts",
                RetryPolicy {
                    max_attempts: 0,
                    backoff_ms: 0,
                    timeout_secs: None,
                    on_indeterminate: RetryOnIndeterminate::Fail,
                },
            ),
            (
                "too many attempts",
                RetryPolicy {
                    max_attempts: 17,
                    backoff_ms: 0,
                    timeout_secs: None,
                    on_indeterminate: RetryOnIndeterminate::Fail,
                },
            ),
            (
                "excessive backoff",
                RetryPolicy {
                    max_attempts: 2,
                    backoff_ms: 60_001,
                    timeout_secs: None,
                    on_indeterminate: RetryOnIndeterminate::Fail,
                },
            ),
            (
                "zero timeout",
                RetryPolicy {
                    max_attempts: 2,
                    backoff_ms: 0,
                    timeout_secs: Some(0),
                    on_indeterminate: RetryOnIndeterminate::Fail,
                },
            ),
        ] {
            let error = FlowNodeRule
                .validate(
                    &flow_manifest(vec![retry_node("flaky", Some(retry))]),
                    &policy::OperationalLimits::default(),
                )
                .expect_err("out-of-bounds retry policy must fail");
            assert!(
                error.to_string().contains("retry."),
                "{name} should mention retry: {error}"
            );
        }
    }
    #[test]
    fn agent_failure_policy_returns_recoverable_errors_and_propagates_run_boundaries() {
        let policy = AgentFailurePolicy::default();
        assert_eq!(
            policy.action(AgentFailureCode::TokenBudgetExceeded),
            AgentFailureAction::ReturnError
        );
        assert_eq!(
            policy.action(AgentFailureCode::ProviderFailed),
            AgentFailureAction::ReturnError
        );
        assert_eq!(
            policy.action(AgentFailureCode::RunBudgetExceeded),
            AgentFailureAction::Fail
        );
        assert_eq!(
            policy.action(AgentFailureCode::Cancelled),
            AgentFailureAction::Fail
        );
        let policy = AgentFailurePolicy {
            default: AgentFailureAction::ReturnError,
            by_code: BTreeMap::from([(
                RecoverableAgentFailureCode::ProviderFailed,
                AgentFailureAction::Fail,
            )]),
        };
        assert_eq!(
            policy.action(AgentFailureCode::ProviderFailed),
            AgentFailureAction::Fail
        );
        assert_eq!(
            policy.action(AgentFailureCode::ValidationFailed),
            AgentFailureAction::ReturnError
        );
        let error = toml::from_str::<AgentFailurePolicy>(
            "default = \"return_error\"\n[by_code]\ncancelled = \"return_error\"",
        )
        .expect_err("cancellation must not be exposed as a recoverable policy key");
        assert!(error.to_string().contains("unknown variant"));
    }
    #[test]
    fn runtime_size_limits_reject_zero_and_have_no_ceiling() {
        // Size limits are unlimited unless declared; template fuel is the one
        // bounded default, so a typo cannot turn a template into a runaway loop.
        let template_fuel = RuntimeLimits::default().template_fuel;
        assert_eq!(template_fuel, 1_000_000);
        let mut manifest = manifest_with_field(InputField {
            id: "name".into(),
            ..input_field_defaults()
        });
        manifest
            .validate()
            .expect("unlimited size limits should validate");
        manifest.runtime.template_output_limit_bytes = Some(0);
        let error = manifest
            .validate()
            .expect_err("zero template output limit must be rejected");
        assert!(error.to_string().contains("template_output_limit_bytes"));
        manifest.runtime.template_output_limit_bytes = None;
        manifest.runtime.template_fuel = 0;
        let error = manifest
            .validate()
            .expect_err("zero template fuel must be rejected");
        assert!(error.to_string().contains("template_fuel"));
        manifest.runtime.template_fuel = template_fuel;
        manifest.runtime.template_source_limit_bytes = Some(0);
        let error = manifest
            .validate()
            .expect_err("zero template source limit must be rejected");
        assert!(error.to_string().contains("template_source_limit_bytes"));
        manifest.runtime.template_source_limit_bytes = None;
        manifest.runtime.template_context_limit_bytes = Some(0);
        let error = manifest
            .validate()
            .expect_err("zero template context limit must be rejected");
        assert!(error.to_string().contains("template_context_limit_bytes"));
        manifest.runtime.template_context_limit_bytes = None;
        manifest.runtime.output_file_limit_bytes = Some(0);
        let error = manifest
            .validate()
            .expect_err("zero output file limit must be rejected");
        assert!(error.to_string().contains("output_file_limit_bytes"));
        manifest.runtime.output_file_limit_bytes = None;
        manifest.runtime.output_total_limit_bytes = Some(0);
        let error = manifest
            .validate()
            .expect_err("zero output total limit must be rejected");
        assert!(error.to_string().contains("output_total_limit_bytes"));
        manifest.runtime.output_total_limit_bytes = None;
        manifest.runtime.output_artifact_limit = Some(0);
        let error = manifest
            .validate()
            .expect_err("zero output artifact limit must be rejected");
        assert!(error.to_string().contains("output_artifact_limit"));
        // Explicit large limits have no mechanistic ceiling.
        manifest.runtime.output_artifact_limit = Some(usize::MAX);
        manifest.runtime.output_total_limit_bytes = Some(usize::MAX);
        manifest.runtime.command_output_limit_bytes = Some(usize::MAX);
        manifest.runtime.file_count_limit = Some(usize::MAX);
        manifest.runtime.http_redirect_limit = Some(usize::MAX);
        manifest
            .validate()
            .expect("explicit large limits must validate");
    }
    #[test]
    fn resolve_inputs_applies_a_field_default() {
        let manifest = manifest_with_field(InputField {
            id: "name".into(),
            label: None,
            label_i18n: BTreeMap::new(),
            description: None,
            description_i18n: BTreeMap::new(),
            placeholder: None,
            placeholder_i18n: BTreeMap::new(),
            kind: FieldType::String,
            required: true,
            default: Some(Value::String("alpha".into())),
            pattern: Some("^[a-z]+$".into()),
            options: vec![],
            option_labels_i18n: BTreeMap::new(),
            min_items: None,
            item_type: None,
            schema: None,
            options_from: None,
            ui: Default::default(),
        });
        let resolved = manifest.resolve_inputs(BTreeMap::new()).unwrap();
        assert_eq!(resolved.get("name"), Some(&Value::String("alpha".into())));
    }
    #[test]
    fn input_stage_conditions_use_the_deployment_expression_budget() {
        let mut manifest = manifest_with_field(InputField {
            id: "unused".into(),
            ..input_field_defaults()
        });
        manifest.inputs.stages[0].when = Some(crate::Expr(
            "len(replace(inputs.text, 'x', inputs.label)) > 0".into(),
        ));
        let limits = policy::OperationalLimits {
            max_expression_expansion_bytes: 4096,
            ..policy::OperationalLimits::default()
        };
        let error = manifest
            .resolve_inputs_with_operational_limits(
                BTreeMap::from([
                    ("text".into(), Value::String("x".repeat(1024))),
                    ("label".into(), Value::String("y".repeat(1024))),
                ]),
                &limits,
            )
            .expect_err("input conditions must respect the deployment budget");
        assert!(error.to_string().contains("max_expression_expansion_bytes"));
    }

    #[test]
    fn input_schema_validates_defaults_and_resolved_values() {
        let manifest = manifest_with_field(InputField {
            id: "count".into(),
            kind: FieldType::Number,
            required: true,
            options_from: None,
            schema: Some(serde_json::json!({
                "type": "number",
                "minimum": 2,
                "maximum": 4
            })),
            ..input_field_defaults()
        });
        manifest
            .validate()
            .expect("valid field schema should compile");
        let error = manifest
            .resolve_inputs(BTreeMap::from([("count".into(), serde_json::json!(1))]))
            .expect_err("value outside field schema should fail");
        assert!(error.to_string().contains("JSON Schema"));
        let invalid_default = manifest_with_field(InputField {
            id: "count".into(),
            kind: FieldType::Number,
            default: Some(serde_json::json!(5)),
            options_from: None,
            schema: Some(serde_json::json!({ "type": "number", "maximum": 4 })),
            ..input_field_defaults()
        });
        invalid_default
            .validate()
            .expect_err("invalid default should fail contract validation");
    }
    #[test]
    fn custom_input_fields_require_a_valid_identifier_and_schema() {
        let schema = serde_json::json!({
            "type": "object",
            "required": ["lat", "lon"],
            "properties": {
                "lat": { "type": "number" },
                "lon": { "type": "number" }
            }
        });
        let valid = manifest_with_field(InputField {
            id: "coordinates".into(),
            kind: FieldType::Custom("geo.point".into()),
            required: true,
            options_from: None,
            schema: Some(schema.clone()),
            ..input_field_defaults()
        });
        valid
            .resolve_inputs(BTreeMap::from([(
                "coordinates".into(),
                serde_json::json!({ "lat": 35.0, "lon": 139.0 }),
            )]))
            .expect("custom fields should derive their value shape from schema");
        let error = manifest_with_field(InputField {
            id: "coordinates".into(),
            kind: FieldType::Custom("geo.point".into()),
            required: true,
            options_from: None,
            schema: None,
            ..input_field_defaults()
        })
        .validate()
        .expect_err("custom fields without schema must fail");
        assert_eq!(
            error.to_string(),
            "invalid manifest: input `coordinates` custom field type `geo.point` requires schema"
        );
        let error = manifest_with_field(InputField {
            id: "coordinates".into(),
            kind: FieldType::Custom("Geo Point".into()),
            required: true,
            options_from: None,
            schema: Some(schema),
            ..input_field_defaults()
        })
        .validate()
        .expect_err("custom field type must be a namespaced identifier");
        assert_eq!(
            error.to_string(),
            "invalid manifest: input `coordinates` has invalid custom field type: identifier `Geo Point` must use only lowercase ASCII letters, digits, `_`, and `.`"
        );
    }
    #[test]
    fn validates_on_exhausted_forms_inside_reusable_blocks() {
        let mut manifest = manifest_with_field(InputField {
            id: "request".into(),
            ..input_field_defaults()
        });
        manifest.blocks.insert(
            "retry".into(),
            vec![NodeDef {
                id: "generate".into(),
                kind: StepType::parse("render").expect("`render` is a valid step type"),
                needs: Vec::new(),
                when: None,
                on_deps: OnDeps::default(),
                context: Vec::new(),
                output: None,
                artifact: None,
                on_fail: Some(OnFail::Regenerate {
                    max_attempts: 1,
                    on_exhausted: ExhaustedAction::AskUser {
                        title: None,
                        fields: vec![input_field_defaults()],
                    },
                }),
                failure: None,
                retry: None,
                reuse: None,
                params: toml::Table::new(),
            }],
        );
        let error = manifest
            .validate()
            .expect_err("an empty block form field id should be rejected");
        assert!(error.to_string().contains("on_exhausted input field id"));
    }
    #[test]
    fn llm_reasoning_effort_is_closed_and_excludes_sampling_controls() {
        for effort in ["none", "minimal", "low", "medium", "high", "xhigh", "max"] {
            manifest_with_llm_settings(&format!("reasoning_effort = \"{effort}\""))
                .validate()
                .expect("reasoning effort should validate");
        }
        let error = manifest_with_llm_settings("reasoning_effort = \"ludicrous\"")
            .validate()
            .expect_err("an unknown reasoning effort must be rejected");
        assert_eq!(
            error.to_string(),
            "invalid manifest: [llm].reasoning_effort `ludicrous` is neither a known effort nor a template"
        );
        for field in ["temperature = 0.5", "top_p = 0.9", "seed = 42"] {
            let manifest =
                manifest_with_llm_settings(&format!("reasoning_effort = \"high\"\n{field}"));
            let error = manifest
                .validate()
                .expect_err("reasoning and sampling controls must not be mixed");
            assert!(
                error.to_string().contains("must be omitted"),
                "{field}: {error}"
            );
        }
    }
    #[test]
    fn llm_limits_reject_invalid_values() {
        for (settings, field) in [
            ("max_tokens = 0", "max_tokens"),
            ("temperature = -0.1", "temperature"),
            ("temperature = 2.1", "temperature"),
            ("max_context_bytes = 0", "max_context_bytes"),
            ("max_context_tokens = 0", "max_context_tokens"),
            ("max_media_bytes = 0", "max_media_bytes"),
        ] {
            let error = manifest_with_llm_settings(settings)
                .validate()
                .expect_err("invalid LLM limits must be rejected");
            assert!(
                error.to_string().contains(&format!("[llm].{field}")),
                "{settings}: {error}"
            );
        }
        // Explicit large limits have no mechanistic ceiling.
        for settings in [
            "max_context_bytes = 1073741825",
            "max_context_tokens = 268435457",
            "max_media_bytes = 1073741825",
        ] {
            manifest_with_llm_settings(settings)
                .validate()
                .expect("explicit large LLM limits must validate");
        }
    }
    #[test]
    fn llm_model_instruction_overrides_are_bounded_and_closed() {
        let valid = manifest_with_llm_settings(
            "fill_system_guardrail = \"fill\"\nagent_system_guardrail = \"agent\"\nretry_prompt = \"retry {{ error }}\"\n",
        );
        valid
            .validate()
            .expect("bounded instruction overrides must validate");

        let oversized = "x".repeat(MAX_MODEL_INSTRUCTION_BYTES + 1);
        for field in [
            "fill_system_guardrail",
            "agent_system_guardrail",
            "retry_prompt",
        ] {
            let settings = format!("{field} = {oversized:?}");
            let error = manifest_with_llm_settings(&settings)
                .validate()
                .expect_err("oversized instruction text must be refused");
            assert!(
                error.to_string().contains(&format!("{field} exceeds")),
                "{error}"
            );
        }

        for field in [
            "fill_system_guardrail",
            "agent_system_guardrail",
            "retry_prompt",
        ] {
            for empty in ["\"\"", "\"   \""] {
                let settings = format!("{field} = {empty}");
                let error = manifest_with_llm_settings(&settings)
                    .validate()
                    .expect_err("empty instruction text must be refused");
                assert!(
                    error
                        .to_string()
                        .contains(&format!("{field} must not be empty")),
                    "{error}"
                );
            }
        }

        let source = r#"
[generator]
id = "instruction-test"
name = "Instruction Test"
version = "0.1.0"
[llm]
max_tokens = 2048
unknown_instruction = "nope"
"#;
        let error = toml::from_str::<Manifest>(source)
            .expect_err("unknown [llm] instruction keys must be refused");
        assert!(error.to_string().contains("unknown field"), "{error}");
    }

    #[test]
    fn llm_max_tokens_is_required() {
        let mut manifest = manifest_with_llm_settings("");
        manifest.llm.as_mut().expect("LLM config").max_tokens = None;
        let error = manifest
            .validate()
            .expect_err("max_tokens must be explicit");
        assert!(error.to_string().contains("max_tokens is required"));
    }
    #[test]
    fn llm_requires_rejects_unknown_and_duplicate_capabilities() {
        for settings in [
            "requires = [\"unknown\"]",
            "requires = [\"json_schema\", \"json_schema\"]",
        ] {
            let error = manifest_with_llm_settings(settings)
                .validate()
                .expect_err("invalid requires entries must fail");
            assert!(error.to_string().contains("[llm].requires"));
        }
        manifest_with_llm_settings("requires = [\"structured_output_with_tools\"]")
            .validate()
            .expect("structured output with tools is a declared provider capability");
    }
    #[test]
    fn cache_rates_fall_back_to_input_and_keep_an_explicit_zero() {
        let model = ModelRef {
            provider: "p".into(),
            model: "m".into(),
            input_cost_per_million_usd: Some(2.0),
            cache_creation_input_cost_per_million_usd: None,
            cache_read_input_cost_per_million_usd: Some(0.5),
            output_cost_per_million_usd: None,
            web_search_call_cost_usd: None,
            cost_tiers: Vec::new(),
        };
        // An absent cache rate bills at the ordinary input rate, and an
        // explicit zero stays zero.
        assert_eq!(model.cache_read_rate(), Some(0.5));
        assert_eq!(model.cache_creation_rate(), Some(2.0));
        let mut zero = model;
        zero.cache_read_input_cost_per_million_usd = Some(0.0);
        assert_eq!(zero.cache_read_rate(), Some(0.0));
    }
    #[test]
    fn model_cost_tiers_must_be_valid_and_ordered() {
        let manifest = |tiers: &str| {
            toml::from_str::<Manifest>(&format!(
                r#"
[generator]
id = "llm-settings"
name = "LLM Settings"
version = "0.1.0"
[llm]
max_tokens = 2048
[llm.model]
provider = "p"
model = "m"
input_cost_per_million_usd = 2.0
output_cost_per_million_usd = 4.0
{tiers}
"#
            ))
            .expect("manifest should parse")
        };
        manifest(
            r#"
[[llm.model.cost_tiers]]
threshold_tokens = 200000
input_cost_per_million_usd = 3.0
[[llm.model.cost_tiers]]
threshold_tokens = 400000
input_cost_per_million_usd = 5.0
"#,
        )
        .validate()
        .expect("ordered tiers must validate");
        let unordered = manifest(
            r#"
[[llm.model.cost_tiers]]
threshold_tokens = 400000
input_cost_per_million_usd = 3.0
[[llm.model.cost_tiers]]
threshold_tokens = 200000
input_cost_per_million_usd = 5.0
"#,
        )
        .validate()
        .expect_err("unordered tiers must fail");
        assert!(unordered.to_string().contains("cost tier 1"));
        let invalid = manifest(
            r#"
[[llm.model.cost_tiers]]
threshold_tokens = 200000
input_cost_per_million_usd = -1.0
"#,
        )
        .validate()
        .expect_err("a negative tier rate must fail");
        assert!(
            invalid
                .to_string()
                .contains("invalid input_cost_per_million_usd")
        );
    }
    #[test]
    fn llm_pricing_validation_is_identical_for_primary_and_model_list() {
        for field in [
            "input_cost_per_million_usd",
            "cache_read_input_cost_per_million_usd",
            "cache_creation_input_cost_per_million_usd",
            "output_cost_per_million_usd",
            "web_search_call_cost_usd",
        ] {
            for value in [
                None,
                Some("0.0"),
                Some("-0.0"),
                Some("1.25"),
                Some("1e300"),
                Some("-0.01"),
                Some("nan"),
                Some("inf"),
                Some("-inf"),
            ] {
                let price = value
                    .map(|value| format!(", {field} = {value}"))
                    .unwrap_or_default();
                let model = format!("{{ provider = \"p\", model = \"m\"{price} }}");
                for settings in [format!("model = {model}"), format!("models = [{model}]")] {
                    let mut manifest = manifest_with_llm_settings(&settings);
                    // The catalog may supply missing rates even with a cost cap.
                    manifest.budget.max_cost_usd = Some(0.1);
                    let result = manifest.validate();
                    if matches!(value, Some("-0.01" | "nan" | "inf" | "-inf")) {
                        let error = result.expect_err("invalid price must fail").to_string();
                        assert!(
                            error.contains(&format!(
                                "model `p/m` {field} must be finite and non-negative"
                            )),
                            "{settings}: {error}"
                        );
                    } else {
                        result.unwrap_or_else(|error| panic!("{settings}: {error}"));
                    }
                }
            }
        }
    }
    #[test]
    fn llm_model_names_must_not_be_empty() {
        for (model, name) in [
            ("model = { provider = \"\", model = \"gpt\" }", "model"),
            ("model = { provider = \"openai\", model = \"\" }", "model"),
            ("models = [{ provider = \"\", model = \"gpt\" }]", "models"),
            (
                "models = [{ provider = \"openai\", model = \"\" }]",
                "models",
            ),
        ] {
            let error = manifest_with_llm_settings(model)
                .validate()
                .expect_err("empty model identifiers must fail");
            assert_eq!(
                error.to_string(),
                format!("invalid manifest: [llm].{name} provider and model must not be empty"),
                "{model}"
            );
        }
    }
    #[test]
    fn journal_scan_window_obeys_its_mechanism_bounds() {
        let mut manifest = manifest_with_field(InputField {
            id: "name".into(),
            ..input_field_defaults()
        });
        manifest.runtime.journal_scan_window_bytes = Some(policy::MIN_JOURNAL_SCAN_WINDOW_BYTES);
        manifest
            .validate()
            .expect("the minimum scan window should validate");
        manifest.runtime.journal_scan_window_bytes = Some(policy::MAX_JOURNAL_SCAN_WINDOW_BYTES);
        manifest
            .validate()
            .expect("the maximum scan window should validate");
        for window in [
            policy::MIN_JOURNAL_SCAN_WINDOW_BYTES - 1,
            policy::MAX_JOURNAL_SCAN_WINDOW_BYTES + 1,
        ] {
            manifest.runtime.journal_scan_window_bytes = Some(window);
            let error = manifest
                .validate()
                .expect_err("an out-of-range scan window must be rejected");
            assert!(
                error.to_string().contains("journal_scan_window_bytes"),
                "{window}: {error}"
            );
        }
    }

    #[test]
    fn run_ref_resource_requires_one_selector_and_bounded_params() {
        let manifest = |params: &str| -> Manifest {
            toml::from_str(&format!(
                r#"
[generator]
id = "run-ref"
name = "Run Ref"
version = "0.1.0"

[resources.prev]
type = "run_ref"
{params}
"#
            ))
            .expect("manifest should parse")
        };
        manifest(
            r#"
[resources.prev.params]
selector = { latest_success = "producer" }
artifact = "report.txt"
max_bytes = 1024
"#,
        )
        .validate()
        .expect("a complete run_ref should validate");

        type RunRefCase = (&'static str, &'static str);
        let cases: [RunRefCase; 4] = [
            (
                r#"
[resources.prev.params]
selector = {}
artifact = "report.txt"
max_bytes = 1024
"#,
                "resource `prev` type `run_ref` requires exactly one selector: run_id, latest_success, or latest_terminal",
            ),
            (
                r#"
[resources.prev.params]
selector = { run_id = "run-1", latest_success = "producer" }
artifact = "report.txt"
max_bytes = 1024
"#,
                "resource `prev` type `run_ref` requires exactly one selector: run_id, latest_success, or latest_terminal",
            ),
            (
                r#"
[resources.prev.params]
selector = { run_id = "run-1" }
artifact = "../escape.txt"
max_bytes = 1024
"#,
                "resource `prev` type `run_ref` artifact must be a safe relative path",
            ),
            (
                r#"
[resources.prev.params]
selector = { run_id = "run-1" }
artifact = "report.txt"
max_bytes = 0
"#,
                "resource `prev` type `run_ref` max_bytes must be greater than zero",
            ),
        ];
        for (params, expected) in cases {
            let error = manifest(params)
                .validate()
                .expect_err("invalid run_ref params must fail");
            assert_eq!(
                error.to_string(),
                format!("invalid manifest: {expected}"),
                "{params}"
            );
        }
    }

    #[test]
    fn file_inputs_obey_the_runtime_file_count_limit() {
        let file_field = |id: &str| InputField {
            id: id.into(),
            kind: FieldType::File,
            required: true,
            ..input_field_defaults()
        };
        let mut manifest = manifest_with_field(file_field("first"));
        manifest.inputs.stages[0].fields.push(file_field("second"));
        manifest.runtime.file_count_limit = Some(1);
        let value = serde_json::to_value(
            FileValue::from_text("note.txt", "hello").expect("file should be valid"),
        )
        .expect("file should encode");
        let error = manifest
            .resolve_inputs(BTreeMap::from([
                ("first".into(), value.clone()),
                ("second".into(), value),
            ]))
            .expect_err("the file count limit must apply to file inputs");
        assert!(
            error.to_string().contains("file_count_limit"),
            "the error names the limit: {error}"
        );
    }

    #[test]
    fn resolve_inputs_validates_file_values_as_canonical_objects() {
        let manifest = manifest_with_field(InputField {
            id: "attachment".into(),
            label: None,
            label_i18n: BTreeMap::new(),
            kind: FieldType::File,
            required: true,
            default: None,
            pattern: Some(r"^[a-z]+\.txt$".into()),
            options: vec![],
            option_labels_i18n: BTreeMap::new(),
            min_items: None,
            item_type: None,
            ..input_field_defaults()
        });
        let file = FileValue::from_text("note.txt", "hello").expect("file should be valid");
        let resolved = manifest
            .resolve_inputs(BTreeMap::from([(
                "attachment".into(),
                serde_json::to_value(file).expect("file should encode"),
            )]))
            .expect("valid file input should resolve");
        assert!(resolved.contains_key("attachment"));
        let error = manifest
            .resolve_inputs(BTreeMap::from([(
                "attachment".into(),
                serde_json::json!({"name": "../note.txt", "text": "hello"}),
            )]))
            .expect_err("unsafe file names must be rejected");
        assert!(error.to_string().contains("invalid file value"));
    }
    #[test]
    fn assets_must_be_declared_safe_package_paths() {
        let mut manifest = manifest_with_field(InputField {
            id: "name".into(),
            label: None,
            label_i18n: BTreeMap::new(),
            kind: FieldType::String,
            required: false,
            default: None,
            pattern: None,
            options: vec![],
            option_labels_i18n: BTreeMap::new(),
            min_items: None,
            item_type: None,
            ..input_field_defaults()
        });
        manifest.assets.files = vec!["ui/index.html".into(), "ui/app.js".into()];
        manifest
            .validate()
            .expect("declared assets should validate");
        manifest.assets.files = vec!["bundle.wasm".into(), "NOTICE".into()];
        manifest
            .validate()
            .expect("declared assets with arbitrary names should validate");
        manifest.assets.files[1] = "../app.js".into();
        let error = manifest
            .validate()
            .expect_err("path traversal must be rejected");
        assert!(error.to_string().contains("safe relative path"));
    }
    #[test]
    fn contract_load_allows_unbuilt_asset_directories_but_not_missing_asset_files() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock must follow the Unix epoch")
            .as_nanos();
        let root = Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
            "contract-unbuilt-assets-{}-{unique}",
            std::process::id()
        )))
        .expect("temporary path must be UTF-8");
        std::fs::create_dir(&root).expect("temporary contract directory must be created");
        std::fs::write(
            root.join(crate::MANIFEST_FILE),
            r#"
[generator]
id = "unbuilt-assets"
version = "0.1.0"
[assets]
dirs = ["ui"]
meta = { entry = "ui/index.html" }
"#,
        )
        .expect("manifest must be written");
        Contract::load(&root).expect("an unbuilt declared asset directory must remain loadable");
        std::fs::write(
            root.join(crate::MANIFEST_FILE),
            r#"
[generator]
id = "missing-file-asset"
version = "0.1.0"
[assets]
files = ["ui/index.html"]
"#,
        )
        .expect("manifest must be replaced");
        let error = Contract::load(&root)
            .expect_err("an explicitly declared missing asset file must be rejected");
        assert!(error.to_string().contains("asset file `ui/index.html`"));
        std::fs::remove_dir_all(&root).expect("temporary contract directory must be removed");
    }
    #[test]
    fn output_artifact_mime_must_be_a_valid_media_type() {
        let mut manifest = manifest_with_field(InputField {
            id: "name".into(),
            label: None,
            label_i18n: BTreeMap::new(),
            kind: FieldType::String,
            required: false,
            default: None,
            pattern: None,
            options: vec![],
            option_labels_i18n: BTreeMap::new(),
            min_items: None,
            item_type: None,
            ..input_field_defaults()
        });
        manifest.outputs.extras.push(OutputExtraDef {
            glob: "reports/*.json".into(),
            label: "Reports".into(),
            required: false,
            mime: Some("not a media type".into()),
            description: String::new(),
            preview: ArtifactPreview::Auto,
        });
        let error = manifest
            .validate()
            .expect_err("invalid artifact MIME type must be rejected");
        assert!(error.to_string().contains("invalid MIME type"));
    }
    #[test]
    fn output_glob_may_hold_wildcards_but_not_a_windows_forbidden_character() {
        let mut manifest = manifest_with_field(InputField {
            id: "name".into(),
            label: None,
            label_i18n: BTreeMap::new(),
            kind: FieldType::String,
            required: false,
            default: None,
            pattern: None,
            options: vec![],
            option_labels_i18n: BTreeMap::new(),
            min_items: None,
            item_type: None,
            ..input_field_defaults()
        });
        // A glob may hold the `*` and `?` wildcards.
        manifest.outputs.extras.push(OutputExtraDef {
            glob: "reports/**/*.json".into(),
            label: "Reports".into(),
            required: false,
            mime: None,
            description: String::new(),
            preview: ArtifactPreview::Auto,
        });
        manifest
            .validate()
            .expect("a glob with wildcards must be accepted");
        // A character Win32 forbids in a file name is refused.
        manifest.outputs.extras[0].glob = "reports/bad|name.json".into();
        let error = manifest
            .validate()
            .expect_err("a glob naming a forbidden character must be rejected");
        assert!(
            error.to_string().contains("safe relative glob pattern"),
            "{error}"
        );
    }
    #[test]
    fn resolve_inputs_rejects_missing_required_values() {
        let manifest = manifest_with_field(InputField {
            id: "name".into(),
            label: None,
            label_i18n: BTreeMap::new(),
            kind: FieldType::String,
            required: true,
            default: None,
            pattern: None,
            options: vec![],
            option_labels_i18n: BTreeMap::new(),
            min_items: None,
            item_type: None,
            ..input_field_defaults()
        });
        let error = manifest
            .resolve_inputs(BTreeMap::new())
            .expect_err("missing required input must fail");
        assert!(
            error
                .to_string()
                .contains("required input `name` is missing"),
            "{error}"
        );
    }
    #[test]
    fn resolve_inputs_rejects_short_lists() {
        let manifest = manifest_with_field(InputField {
            id: "items".into(),
            label: None,
            label_i18n: BTreeMap::new(),
            kind: FieldType::List,
            required: true,
            default: None,
            pattern: None,
            options: vec![],
            option_labels_i18n: BTreeMap::new(),
            min_items: Some(2),
            item_type: Some(FieldType::String),
            ..input_field_defaults()
        });
        let mut input = BTreeMap::new();
        input.insert(
            "items".into(),
            Value::Array(vec![Value::String("one".into())]),
        );
        let error = manifest
            .resolve_inputs(input)
            .expect_err("short list must fail");
        assert!(
            error
                .to_string()
                .contains("must contain at least 2 item(s)"),
            "{error}"
        );
    }
    #[test]
    fn contract_load_rejects_resource_paths_before_loader_dispatch() {
        let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
            "contract-resource-path-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock should be after epoch")
                .as_nanos()
        )))
        .expect("temporary path should be UTF-8");
        std::fs::create_dir_all(&root).expect("temporary contract directory should be created");
        std::fs::write(
            root.join(crate::MANIFEST_FILE),
            r#"
[generator]
id = "resource-path-check"
version = "0.1.0"
[resources.escape]
type = "file"
path = "../outside.txt"
"#,
        )
        .expect("manifest should be written");
        let error = Contract::load(&root).expect_err("unsafe resource path must fail at load time");
        assert!(
            error.to_string().contains("resource `escape` path"),
            "{error}"
        );
        assert!(error.to_string().contains("safe relative path"), "{error}");
        std::fs::remove_dir_all(root).expect("temporary contract directory should be removed");
    }
    #[test]
    fn container_destination_uses_the_explicit_network_allowlist() {
        let source = r#"
[generator]
id = "container-destination"
version = "0.1.0"
[permissions]
network = ["api.example.com"]
fs_read = []
fs_write = []
commands = []
side_effects = "none"
[permissions.containers]
enabled = true
runtime = "docker"
images = ["img@sha256:abc"]
[permissions.containers.network]
mode = "destination"
host = "api.example.com"
"#;
        let valid: Manifest = toml::from_str(source).expect("manifest should parse");
        assert_eq!(
            valid.permissions.containers.network,
            ContainerNetwork::Destination {
                host: "api.example.com".into()
            }
        );
        valid
            .validate()
            .expect("explicit destination inside permissions.network should validate");

        let mut undeclared = valid.clone();
        undeclared.permissions.containers.network = ContainerNetwork::Destination {
            host: "other.example".into(),
        };
        let error = undeclared
            .validate()
            .expect_err("undeclared destination must fail closed");
        assert!(error.to_string().contains("listed explicitly"), "{error}");

        let mut wildcard = valid.clone();
        wildcard.permissions.network = vec!["*".into()];
        let error = wildcard
            .validate()
            .expect_err("a wildcard ceiling is not an explicit destination");
        assert!(error.to_string().contains("listed explicitly"), "{error}");

        for bad in ["", "*", "api.example.com:443", "https://api.example.com"] {
            let mut malformed = valid.clone();
            malformed.permissions.network = vec![bad.into()];
            malformed.permissions.containers.network =
                ContainerNetwork::Destination { host: bad.into() };
            let error = malformed
                .validate()
                .expect_err("malformed destination must fail closed");
            assert!(error.to_string().contains("canonical host"), "{error}");
        }

        let mut managed = valid.clone();
        managed.permissions.containers.runtime = Some(ContainerRuntime::Incus);
        let error = managed
            .validate()
            .expect_err("managed-instance family cannot scope a destination");
        assert!(error.to_string().contains("Docker-family"), "{error}");

        let mut isolated = valid;
        isolated.permissions.containers.network = ContainerNetwork::None;
        isolated
            .validate()
            .expect("no destination keeps the isolated default valid");
    }

    #[test]
    fn container_resource_bounds_default_and_fail_closed() {
        let source = |resources: &str| {
            format!(
                r#"
[generator]
id = "container-resources"
version = "0.1.0"
[permissions]
network = []
fs_read = []
fs_write = []
commands = []
side_effects = "none"
[permissions.containers]
enabled = true
runtime = "docker"
images = ["img@sha256:abc"]
{resources}"#
            )
        };
        let declared = r#"
[permissions.containers.resources]
pids_limit = 1024
tmpfs_size = "128m"
memory_limit = "1g"
cpu_limit = "2.5"
"#;
        let valid: Manifest = toml::from_str(&source(declared)).expect("bounds should parse");
        assert_eq!(
            valid.permissions.containers.resources,
            ContainerResources {
                pids_limit: 1024,
                tmpfs_size: "128m".into(),
                memory_limit: Some("1g".into()),
                cpu_limit: Some("2.5".into()),
            }
        );
        valid
            .validate()
            .expect("valid bounds should pass contract load");

        let omitted: Manifest = toml::from_str(&source("")).expect("defaults should parse");
        assert_eq!(omitted.permissions.containers.resources.pids_limit, 256);
        assert_eq!(omitted.permissions.containers.resources.tmpfs_size, "64m");
        assert!(
            omitted
                .permissions
                .containers
                .resources
                .memory_limit
                .is_none()
        );
        assert!(omitted.permissions.containers.resources.cpu_limit.is_none());
        omitted.validate().expect("defaults remain valid");

        for (table, expected) in [
            ("pids_limit = 0", "must be between 1 and"),
            ("pids_limit = -1", "invalid value"),
            ("pids_limit = 2147483648", "must be between 1 and"),
            ("tmpfs_size = \"0m\"", "tmpfs_size"),
            ("tmpfs_size = \"64mb\"", "b/k/m/g"),
            ("tmpfs_size = \"-1m\"", "b/k/m/g"),
            ("tmpfs_size = \"999999999999999999999g\"", "overflow"),
            ("memory_limit = \"-1g\"", "b/k/m/g"),
            ("memory_limit = \"1.5g\"", "b/k/m/g"),
            ("cpu_limit = \"0\"", "CPU count"),
            ("cpu_limit = \"-1\"", "CPU count"),
            ("cpu_limit = \"1.0001\"", "three fractional"),
            ("cpu_limit = \"1e3\"", "CPU count"),
            ("unknown_bound = 1", "unknown field"),
        ] {
            let source = source(&format!("[permissions.containers.resources]\n{table}\n"));
            let error = match toml::from_str::<Manifest>(&source) {
                Err(error) => error.to_string(),
                Ok(manifest) => manifest
                    .validate()
                    .expect_err("invalid resource bound must fail contract load")
                    .to_string(),
            };
            assert!(error.contains(expected), "expected {expected:?} in {error}");
        }

        let mut managed = valid;
        managed.permissions.containers.runtime = Some(ContainerRuntime::Incus);
        let error = managed
            .validate()
            .expect_err("managed instances have no resource-bound argv");
        assert!(error.to_string().contains("Docker-family"), "{error}");
    }

    #[test]
    fn resource_sources_are_exclusive_and_builtin_sources_are_required() {
        let cases = [
            (
                r#"
[resources.ambiguous]
type = "file"
path = "resource.txt"
url = "https://example.test/resource.txt"
"#,
                "requires path and forbids url",
            ),
            (
                r#"
[resources.missing]
type = "file"
"#,
                "type `file` requires path",
            ),
            (
                r#"
[resources.missing]
type = "url"
"#,
                "type `url` requires url",
            ),
            (
                r#"
[resources.missing]
type = "openapi"
"#,
                "type `openapi` requires exactly one of path or url",
            ),
        ];
        for (resource, expected) in cases {
            let manifest: Manifest = toml::from_str(&format!(
                r#"
[generator]
id = "resource-validation"
version = "0.1.0"
{resource}
"#
            ))
            .expect("manifest should parse");
            let error = manifest
                .validate()
                .expect_err("invalid resource source declaration must fail");
            assert!(error.to_string().contains(expected), "{error}");
        }
    }
    #[test]
    fn exec_resource_requires_a_declared_bounded_command() {
        let valid: Manifest = toml::from_str(
            r#"
[generator]
id = "exec-resource"
version = "0.1.0"
[resources.generated]
type = "exec"
llm_visible = true
[resources.generated.params]
command = ["printf", "hello"]
max_bytes = 1024
[permissions]
fs_read = []
fs_write = []
network = []
side_effects = "none"
side_effects_scope = "invocation"
[permissions.containers]
enabled = false
[[permissions.commands]]
bin = "printf"
args = ["hello"]
purpose = "load deterministic resource"
isolation = "trusted_host"
"#,
        )
        .expect("manifest should parse");
        valid.validate().expect("exec resource should validate");
        let mut oversized = valid.clone();
        oversized.runtime.command_output_limit_bytes = Some(1024);
        oversized
            .resources
            .get_mut("generated")
            .expect("resource must exist")
            .params
            .insert("max_bytes".into(), Value::from(5 * 1024 * 1024));
        let error = oversized
            .validate()
            .expect_err("resource limit above the command capture limit must fail");
        assert!(error.to_string().contains("command_output_limit_bytes"));
        for (manifest, expected) in [
            (
                r#"
[generator]
id = "exec-resource"
version = "0.1.0"
[resources.generated]
type = "exec"
[resources.generated.params]
command = ["printf", "hello"]
"#,
                "not declared in permissions.commands",
            ),
            (
                r#"
[generator]
id = "exec-resource"
version = "0.1.0"
[resources.generated]
type = "exec"
path = "resource.txt"
[resources.generated.params]
command = ["printf", "hello"]
"#,
                "forbids path and url",
            ),
        ] {
            let manifest: Manifest = toml::from_str(manifest).expect("manifest should parse");
            let error = manifest
                .validate()
                .expect_err("invalid exec resource must fail");
            assert!(error.to_string().contains(expected), "{error}");
        }
    }
    #[test]
    fn contract_load_rejects_resource_paths_with_wrong_types() {
        let cases = [
            ("file", true, "must be a file"),
            ("dir", false, "must be a directory"),
            ("openapi", true, "must be a file"),
        ];
        for (index, (kind, create_directory, expected)) in cases.into_iter().enumerate() {
            let root = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
                "contract-resource-type-{}-{index}",
                std::process::id()
            )))
            .expect("temporary path should be UTF-8");
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir_all(&root).expect("temporary contract directory should be created");
            let resource_path = root.join("resource");
            if create_directory {
                std::fs::create_dir_all(&resource_path)
                    .expect("resource directory should be created");
            } else {
                std::fs::write(&resource_path, "resource")
                    .expect("resource file should be written");
            }
            std::fs::write(
                root.join(crate::MANIFEST_FILE),
                format!(
                    r#"
[generator]
id = "resource-type-validation"
version = "0.1.0"
[resources.test]
type = "{kind}"
path = "resource"
"#
                ),
            )
            .expect("manifest should be written");
            let error = Contract::load(&root)
                .expect_err("resource path with the wrong type must fail at load time");
            assert!(error.to_string().contains(expected), "{error}");
            std::fs::remove_dir_all(root).expect("temporary contract directory should be removed");
        }
    }
    #[test]
    fn step_type_accepts_only_canonical_lowercase_ids() {
        let step_type = StepType::parse("llm.generate").expect("step type should be valid");
        assert_eq!(step_type.as_str(), "llm.generate");
        for (invalid, expected) in [
            (
                "Llm.Generate",
                "step type `Llm.Generate` must use only lowercase ASCII letters, digits, `_`, and `.`",
            ),
            (
                "llm-generate",
                "step type `llm-generate` must use only lowercase ASCII letters, digits, `_`, and `.`",
            ),
            ("", "step type must not be empty"),
        ] {
            assert_eq!(
                StepType::parse(invalid).expect_err("invalid step type must be rejected"),
                expected,
                "{invalid:?}"
            );
        }
    }
    #[test]
    fn node_def_rejects_step_params_outside_params_table() {
        let source = r#"
id = "echo"
type = "demo.echo"
message = "hello"
destination = "result.txt"
"#;
        let error = toml::from_str::<NodeDef>(source)
            .expect_err("step params outside params must be rejected");
        assert!(error.to_string().contains("unknown field"));
    }
    #[test]
    fn node_def_params_are_step_specific_and_exclude_context() {
        let source = r#"
id = "write"
type = "write"
context = ["inputs.*"]
[params]
output_file = "result.txt"
content = "hello"
"#;
        let node: NodeDef = toml::from_str(source).expect("node should parse");
        let params = node.params_json();
        assert_eq!(params["output_file"], Value::String("result.txt".into()));
        assert_eq!(params["content"], Value::String("hello".into()));
        assert!(params.get("context").is_none());
        assert_eq!(node.context, vec![ContextRef::Short("inputs.*".into())]);

        #[derive(Debug, Deserialize, PartialEq)]
        struct EchoParams {
            message: String,
            destination: String,
        }
        let echo: NodeDef = toml::from_str(
            r#"
id = "echo"
type = "demo.echo"
[params]
message = "hello"
destination = "result.txt"
"#,
        )
        .expect("node should parse");
        assert_eq!(
            echo.deserialize_params::<EchoParams>()
                .expect("params should deserialize"),
            EchoParams {
                message: "hello".into(),
                destination: "result.txt".into(),
            }
        );
    }
    #[test]
    fn node_def_parses_closed_resource_context_selector() {
        let source = r#"
id = "draft"
type = "llm.generate"
context = [
  { resource = "todo_api", select = "operations", tag = "todos", path = "openapi.json" },
]

[params]
prompt = "prompts/draft.j2"
output_file = "draft.md"
"#;
        let node: NodeDef = toml::from_str(source).expect("resource selector should parse");
        assert_eq!(
            node.context,
            vec![ContextRef::Resource(ResourceContextRef {
                resource: "todo_api".into(),
                select: Some("operations".into()),
                tag: Some("todos".into()),
                path: Some("openapi.json".into()),
            })]
        );
        assert_eq!(node.params_json()["context"][0]["resource"], "todo_api");
        let error = toml::from_str::<NodeDef>(
            r#"
id = "draft"
type = "llm.generate"
context = [{ resource = "todo_api", unknown = "value" }]
"#,
        )
        .expect_err("unknown resource selector fields must be rejected");
        assert!(
            error
                .to_string()
                .contains("data did not match any variant of untagged enum ContextRef"),
            "{error}"
        );
    }
    #[test]
    fn failure_policy_resolves_kind_and_node_override() {
        let global: FailurePolicy = toml::from_str(
            r#"
default = "fail"
[by_kind]
out_of_contract = "reject"
"#,
        )
        .expect("global failure policy should parse");
        assert_eq!(
            global.action(FailureKind::OutOfContract),
            FailureAction::Reject
        );
        let node: NodeDef = toml::from_str(
            r#"
id = "generate"
type = "llm.generate"
failure = { default = "clarify", by_kind = { out_of_contract = "reject" } }
"#,
        )
        .expect("node failure override should parse");
        let override_policy = node.failure.expect("node override should exist");
        assert_eq!(
            override_policy.action(FailureKind::OutOfContract),
            FailureAction::Reject
        );
    }
    #[test]
    fn command_permissions_require_explicit_isolation() {
        let mut manifest = manifest_with_field(InputField {
            id: "name".into(),
            label: None,
            label_i18n: BTreeMap::new(),
            kind: FieldType::String,
            required: false,
            default: None,
            pattern: None,
            options: vec![],
            option_labels_i18n: BTreeMap::new(),
            min_items: None,
            item_type: None,
            ..input_field_defaults()
        });
        manifest.permissions.commands.push(CommandPermission {
            bin: "tool".into(),
            args: vec![],
            purpose: "test".into(),
            isolation: None,
            image: None,
        });
        let error = manifest
            .validate()
            .expect_err("implicit host execution must be rejected");
        assert!(error.to_string().contains("must declare isolation"));
    }
    #[test]
    fn container_commands_require_digest_pinned_images() {
        let mut manifest = manifest_with_field(InputField {
            id: "name".into(),
            label: None,
            label_i18n: BTreeMap::new(),
            kind: FieldType::String,
            required: false,
            default: None,
            pattern: None,
            options: vec![],
            option_labels_i18n: BTreeMap::new(),
            min_items: None,
            item_type: None,
            ..input_field_defaults()
        });
        manifest.permissions.commands.push(CommandPermission {
            bin: "tool".into(),
            args: vec![],
            purpose: "test".into(),
            isolation: Some(CommandIsolation::Container),
            image: Some("example/tool:latest".into()),
        });
        let error = manifest
            .validate()
            .expect_err("mutable image tags must be rejected");
        assert!(error.to_string().contains("pinned by digest"));
    }
    #[test]
    fn resource_kind_rejects_unknown_values() {
        let resource: ResourceDef =
            toml::from_str("type = \"openapi\"\nurl = \"https://example.test/openapi.json\"")
                .expect("built-in resource kind should deserialize");
        assert_eq!(resource.kind, ResourceKind::Openapi);
        for kind in ["OpenApi", "open-api", "acme.custom", ""] {
            let error = toml::from_str::<ResourceDef>(&format!("type = {kind:?}"))
                .expect_err("unknown resource kind must be rejected");
            assert!(error.to_string().contains("unknown variant"), "{error}");
        }
    }
    #[test]
    fn explicit_operational_limits_apply_and_pinned_omits_output_ceilings() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock must follow the Unix epoch")
            .as_nanos();
        let root = Utf8PathBuf::from_path_buf(std::env::temp_dir().join(format!(
            "contract-explicit-limits-{}-{unique}",
            std::process::id()
        )))
        .expect("temporary path must be UTF-8");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("temporary contract directory must be created");
        let manifest_path = root.join(crate::MANIFEST_FILE);
        let source_with_retry = |retry_attempts: u32| {
            format!(
                r#"
[generator]
id = "limits"
name = "Limits"
version = "0.1.0"
description = "test"

[runtime]
output_file_limit_bytes = 64

[[flow]]
id = "step"
type = "write"
[flow.params]
content = "x"
output_file = "x.txt"
[flow.retry]
max_attempts = {retry_attempts}
backoff_ms = 0
timeout_secs = 30
on_indeterminate = "fail"
"#
            )
        };
        let tightened = policy::OperationalLimits {
            retry_attempts: 4,
            output_file_limit_bytes: Some(32),
            ..policy::OperationalLimits::default()
        };

        std::fs::write(&manifest_path, source_with_retry(5))
            .expect("temporary manifest must be written");
        let error = Contract::load_with_operational_limits(&root, &tightened)
            .expect_err("explicit limits must bound retry attempts");
        assert!(error.to_string().contains("between 1 and 4"), "{error}");
        let (error, rule) =
            Contract::load_classified_with_operational_limits(&root, None, &tightened)
                .expect_err("explicit limits must bound retry attempts and output");
        assert!(
            matches!(rule, LoadRule::GeneratorMetadata),
            "unexpected rule: {rule:?}"
        );
        let message = error.to_string();
        assert!(message.contains("between 1 and 4"), "{message}");
        assert!(
            message.contains("operational_limits.output_file_limit_bytes (32)"),
            "{message}"
        );
        let error = Contract::load_pinned_with_operational_limits(&root, &tightened)
            .expect_err("pinned loading still applies non-output limits");
        assert!(error.to_string().contains("between 1 and 4"), "{error}");
        assert!(
            !error.to_string().contains("output_file_limit_bytes"),
            "pinned loading must omit output ceilings: {error}"
        );

        std::fs::write(&manifest_path, source_with_retry(2))
            .expect("temporary manifest must be rewritten");
        let (error, _) = Contract::load_classified_with_operational_limits(&root, None, &tightened)
            .expect_err("output ceilings from explicit limits must be enforced");
        assert!(
            error
                .to_string()
                .contains("operational_limits.output_file_limit_bytes (32)"),
            "{error}"
        );
        let pinned = Contract::load_pinned_with_operational_limits(&root, &tightened)
            .expect("pinned loading must omit output ceilings");
        assert_eq!(pinned.operational_limits, tightened);
        std::fs::remove_dir_all(&root).expect("temporary directory must be removed");
    }

    #[test]
    fn manifest_reader_enforces_byte_limit_and_classifies_read_failures() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock must follow the Unix epoch")
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "contract-manifest-limit-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).expect("temporary directory must be created");
        let path = directory.join(crate::MANIFEST_FILE);
        let text = "# hello é\n";
        std::fs::write(&path, text).expect("temporary manifest must be written");
        let path = Utf8PathBuf::from_path_buf(path).expect("temporary path must be UTF-8");
        let root = path.parent().unwrap();
        let (error, rule) = Contract::load_classified(root, Some(8))
            .expect_err("a manifest larger than the read limit must fail");
        assert!(matches!(rule, LoadRule::ManifestSize));
        assert!(error.to_string().contains("exceeds 8 bytes"));
        read_manifest_with_limit(&path, None).expect("unlimited manifest read must succeed");
        assert_eq!(
            read_manifest_with_limit(&path, Some(text.len())).unwrap(),
            text
        );
        std::fs::write(&path, b"# \xff").unwrap();
        assert!(matches!(
            Contract::load_classified(root, Some(8)),
            Err((ContractError::Read { source, .. }, LoadRule::ManifestRead))
                if source.kind() == std::io::ErrorKind::InvalidData
        ));
        std::fs::remove_file(&path).unwrap();
        assert!(matches!(
            Contract::load_classified(root, None),
            Err((ContractError::Read { .. }, LoadRule::ManifestRead))
        ));
        std::fs::remove_dir_all(&directory).expect("temporary directory must be removed");
    }
}
