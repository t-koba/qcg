use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use contract::{
    CacheRetention, CacheWritePolicy, LlmRequestPolicy, NodeDef, PromptCachePolicy, ToolDecl,
};
use engine::{StepContext, StepError};
use llm::{ChatContentPart, ChatMessage, ChatRequest, LlmRuntime, ToolSpec};
use model::StructuredOutputMode;
use serde_json::Value;
use std::collections::BTreeMap;

use crate::agent_tools::agent_tool_schema;
use crate::mcp_tools::{McpAgentTools, McpToolOffer};
use crate::prompting::{read_bytes_bounded, resolve_workspace_read};
use crate::request_policy::{
    EffectiveRequestPolicy, MediaInput, MediaInputKind, effective_request_policy,
    effective_request_policy_with_request, llm_params, resolve_llm_efforts,
};
use crate::validation::{capabilities_for, resolve_model, validate_resolved_model};

pub(crate) fn validate_cache_combo(
    node: &NodeDef,
    llm: &contract::LlmConfig,
) -> Result<(), StepError> {
    llm.validate_cache_policy()
        .map_err(|error| StepError::failed(&node.id, error))
}

pub(crate) fn build_request(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    runtime: &LlmRuntime,
    prompt: String,
    response_schema: Option<Value>,
) -> Result<ChatRequest, StepError> {
    let guardrail = ctx
        .run
        .contract
        .manifest
        .llm
        .as_ref()
        .and_then(|llm| llm.fill_system_guardrail.as_deref())
        .unwrap_or_else(|| contract::shipped_fill_system_guardrail());
    build_chat_request(
        ctx,
        node,
        runtime,
        || Ok(vec![build_user_message(ctx, node, prompt)?]),
        guardrail,
        MessageRequestOptions {
            response_schema,
            tools: &[],
            model: None,
            policy: None,
        },
    )
}

pub(crate) fn build_user_message(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    prompt: String,
) -> Result<ChatMessage, StepError> {
    let params = llm_params(node)?;
    if params.media.is_empty() {
        return Ok(ChatMessage::text("user", prompt));
    }
    let llm = ctx
        .run
        .contract
        .manifest
        .llm
        .as_ref()
        .ok_or_else(|| StepError::failed(&node.id, "[llm] is required"))?;
    let limit = effective_request_policy(node, llm, None)?
        .max_media_bytes
        .ok_or_else(|| {
            StepError::failed(
                &node.id,
                "[llm].max_media_bytes is required when an LLM node declares media",
            )
        })?;
    let mut total = 0_usize;
    let mut parts = vec![ChatContentPart::Text { text: prompt }];
    for media in params.media {
        validate_media_input(node, &media)?;
        let path = resolve_workspace_read(ctx, node, &media.path)?;
        let file = ctx.run.fs.open_read_resolved(&path).map_err(|error| {
            StepError::failed(
                &node.id,
                format!("media input `{}` could not be opened: {error}", media.path),
            )
        })?;
        let remaining = limit.saturating_sub(total);
        let bytes = read_bytes_bounded(file, remaining).map_err(|error| {
            StepError::failed(
                &node.id,
                format!(
                    "media input `{}` could not be read within its byte limit: {error}",
                    media.path
                ),
            )
        })?;
        total = total
            .checked_add(bytes.len())
            .ok_or_else(|| StepError::failed(&node.id, "media input byte count overflowed"))?;
        if total > limit {
            return Err(StepError::failed(
                &node.id,
                format!("media inputs exceed [llm].max_media_bytes: {total} > {limit}"),
            ));
        }
        let data = BASE64.encode(bytes);
        let filename = path
            .file_name()
            .ok_or_else(|| StepError::failed(&node.id, "media input has no file name"))?
            .to_string();
        parts.push(match media.kind {
            MediaInputKind::Image => ChatContentPart::InputImage {
                media_type: media.media_type,
                data,
                detail: media.detail,
            },
            MediaInputKind::Audio => ChatContentPart::InputAudio {
                media_type: media.media_type,
                data,
            },
            MediaInputKind::File | MediaInputKind::Video => ChatContentPart::InputFile {
                media_type: media.media_type,
                data,
                filename,
            },
        });
    }
    Ok(ChatMessage::with_parts("user", parts))
}

pub(crate) fn validate_media_input(node: &NodeDef, media: &MediaInput) -> Result<(), StepError> {
    let expected_prefix = match media.kind {
        MediaInputKind::Image => "image/",
        MediaInputKind::Audio => "audio/",
        MediaInputKind::Video => "video/",
        MediaInputKind::File => "",
    };
    if media.path.trim().is_empty()
        || media.media_type.trim().is_empty()
        || (!expected_prefix.is_empty() && !media.media_type.starts_with(expected_prefix))
    {
        return Err(StepError::failed(
            &node.id,
            format!(
                "media input `{}` must declare a non-empty MIME type matching its kind",
                media.path
            ),
        ));
    }
    if media.detail.is_some() && !matches!(media.kind, MediaInputKind::Image) {
        return Err(StepError::failed(
            &node.id,
            "media detail is only valid for image inputs",
        ));
    }
    Ok(())
}

pub(crate) struct MessageRequestOptions<'a> {
    pub(crate) response_schema: Option<Value>,
    pub(crate) tools: &'a [ToolSpec],
    pub(crate) model: Option<&'a contract::ModelRef>,
    pub(crate) policy: Option<&'a LlmRequestPolicy>,
}

pub(crate) fn build_request_with_messages(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    runtime: &LlmRuntime,
    messages: Vec<ChatMessage>,
    options: MessageRequestOptions<'_>,
) -> Result<ChatRequest, StepError> {
    let guardrail = ctx
        .run
        .contract
        .manifest
        .llm
        .as_ref()
        .and_then(|llm| llm.agent_system_guardrail.as_deref())
        .unwrap_or_else(|| contract::shipped_agent_system_guardrail());
    build_chat_request(ctx, node, runtime, || Ok(messages), guardrail, options)
}

fn build_chat_request(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    runtime: &LlmRuntime,
    messages: impl FnOnce() -> Result<Vec<ChatMessage>, StepError>,
    guardrail: &str,
    options: MessageRequestOptions<'_>,
) -> Result<ChatRequest, StepError> {
    let MessageRequestOptions {
        response_schema,
        tools,
        model: model_override,
        policy: specialist_request,
    } = options;
    let llm = ctx
        .run
        .contract
        .manifest
        .llm
        .as_ref()
        .ok_or_else(|| StepError::failed(&node.id, "[llm] is required"))?
        .clone();
    validate_cache_combo(node, &llm)?;
    let params = llm_params(node)?;
    let (llm, request, specialist_request) =
        resolve_llm_efforts(ctx, node, &llm, &params.request, specialist_request)?;
    let policy =
        effective_request_policy_with_request(node, &llm, &request, specialist_request.as_ref())?;
    let (provider, model) = model_override
        .map(|model| (model.provider.clone(), model.model.clone()))
        .map(Ok)
        .unwrap_or_else(|| resolve_model(ctx, &llm, runtime, node))?;
    validate_resolved_model(
        runtime,
        node,
        &policy,
        &provider,
        &model,
        response_schema.is_some(),
        !tools.is_empty(),
    )?;
    let structured_output = resolve_structured_output_mode(
        runtime,
        node,
        &provider,
        &model,
        policy.structured_output,
        response_schema.as_ref(),
        !tools.is_empty(),
    )?;
    let system = ctx.render_inline(node, &system_prompt(&policy, guardrail))?;
    let system = structured_system_prompt(system, structured_output, response_schema.as_ref())?;
    let seed = effective_seed(ctx, node, &policy)?;
    Ok(ChatRequest {
        provider,
        model,
        system: Some(system),
        messages: messages()?,
        tools: tools.to_vec(),
        response_schema,
        structured_output,
        temperature: policy.temperature,
        top_p: policy.top_p,
        max_tokens: policy.max_tokens,
        stop_sequences: policy.stop_sequences,
        seed,
        reasoning_effort: policy.reasoning_effort,
        tool_choice: policy.tool_choice,
        parallel_tool_calls: policy.parallel_tool_calls,
        verbosity: policy.verbosity,
        stream: policy.stream,
        prompt_cache: match llm.cache {
            PromptCachePolicy::Auto => llm::PromptCache::Auto,
            PromptCachePolicy::Off => llm::PromptCache::Off,
        },
        cache_write: match llm.cache_write_policy {
            CacheWritePolicy::Allow => llm::CacheWritePolicy::Allow,
            CacheWritePolicy::Forbid => llm::CacheWritePolicy::Forbid,
        },
        cache_retention: llm
            .cache_retention
            .map(|CacheRetention::Extended| llm::CacheRetention::Extended),
        provider_web_search: params.provider_web_search.clone(),
    })
}

pub(crate) fn effective_seed(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    policy: &EffectiveRequestPolicy,
) -> Result<Option<u64>, StepError> {
    if policy.reasoning_effort.is_some() && ctx.run.llm_seed_override.is_some() {
        return Err(StepError::failed(
            &node.id,
            "an LLM seed override cannot be used when reasoning_effort is set",
        ));
    }
    Ok(ctx.run.llm_seed_override.or(policy.seed))
}

pub(crate) fn resolve_structured_output_mode(
    runtime: &LlmRuntime,
    node: &NodeDef,
    provider: &str,
    model: &str,
    configured: StructuredOutputMode,
    schema: Option<&Value>,
    has_tools: bool,
) -> Result<StructuredOutputMode, StepError> {
    if schema.is_none() {
        return Ok(configured);
    }
    let capabilities = capabilities_for(runtime, provider, Some(model));
    if configured != StructuredOutputMode::Auto {
        if has_tools
            && matches!(
                configured,
                StructuredOutputMode::NativeStrict | StructuredOutputMode::NativeCompatible
            )
            && !capabilities
                .as_ref()
                .is_some_and(|capabilities| capabilities.structured_output_with_tools)
        {
            return Err(StepError::failed(
                &node.id,
                "native structured output requires provider support for structured output with tools",
            ));
        }
        if configured == StructuredOutputMode::NativeStrict
            && schema.is_some_and(|schema| !llm::strict_schema_compatible(schema))
        {
            return Err(StepError::failed(
                &node.id,
                "structured_output native_strict requires a supported native schema with closed objects and every property required",
            ));
        }
        if configured == StructuredOutputMode::NativeCompatible
            && schema.is_some_and(|schema| !llm::native_schema_compatible(schema))
        {
            return Err(StepError::failed(
                &node.id,
                "structured_output native_compatible does not support one or more schema keywords; use auto or prompt",
            ));
        }
        return Ok(configured);
    }
    let supports_schema = capabilities
        .as_ref()
        .is_some_and(|capabilities| capabilities.json_schema);
    let supports_schema_with_tools = capabilities
        .as_ref()
        .is_some_and(|capabilities| capabilities.structured_output_with_tools);
    if !supports_schema
        || (has_tools && !supports_schema_with_tools)
        || schema.is_some_and(|schema| !llm::native_schema_compatible(schema))
    {
        Ok(StructuredOutputMode::Prompt)
    } else if schema.is_some_and(llm::strict_schema_compatible) {
        Ok(StructuredOutputMode::NativeStrict)
    } else {
        Ok(StructuredOutputMode::NativeCompatible)
    }
}

pub(crate) fn structured_system_prompt(
    mut system: String,
    mode: StructuredOutputMode,
    schema: Option<&Value>,
) -> Result<String, StepError> {
    if mode == StructuredOutputMode::Prompt
        && let Some(schema) = schema
    {
        system.push_str("\n\nReturn only JSON satisfying this JSON Schema:\n");
        system.push_str(&serde_json::to_string(schema)?);
    }
    Ok(system)
}

pub(crate) fn system_prompt(policy: &EffectiveRequestPolicy, guardrail: &str) -> String {
    let mut system = guardrail.to_string();
    for addition in policy
        .system
        .iter()
        .filter(|value| !value.trim().is_empty())
    {
        system.push_str("\n\n");
        system.push_str(addition);
    }
    system
}

pub(crate) fn scan_llm_text(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    text: &str,
) -> Result<(), StepError> {
    let gateway = ctx
        .llm
        .as_ref()
        .ok_or_else(|| StepError::failed(&node.id, "LLM gateway is not configured"))?;
    gateway.scan_text(node, text)
}

pub(crate) struct AgentToolSpecs<'a>(Vec<AgentToolSpec<'a>>);

enum AgentToolSpec<'a> {
    Mcp(&'a str),
    Local(ToolSpec),
}

impl<'a> AgentToolSpecs<'a> {
    pub(crate) fn new(
        ctx: &StepContext<'_>,
        tools: impl IntoIterator<Item = &'a ToolDecl>,
    ) -> Result<Self, StepError> {
        let specs = tools
            .into_iter()
            .map(|tool| {
                if matches!(tool, ToolDecl::Mcp { .. }) {
                    Ok(AgentToolSpec::Mcp(tool.name()))
                } else {
                    local_tool_spec(ctx, tool).map(AgentToolSpec::Local)
                }
            })
            .collect::<Result<_, _>>()?;
        Ok(Self(specs))
    }

    /// Capture exactly the MCP revisions advertised to this provider. A nested
    /// specialist can refresh the shared catalog without changing this view.
    pub(crate) fn snapshot(
        &self,
        mcp: &McpAgentTools,
    ) -> (Vec<ToolSpec>, BTreeMap<&'a str, McpToolOffer>) {
        let mut revisions = BTreeMap::new();
        let mut server_revisions = BTreeMap::new();
        let specs = self
            .0
            .iter()
            .filter_map(|spec| match spec {
                AgentToolSpec::Local(tool) => Some(tool.clone()),
                AgentToolSpec::Mcp(alias) => {
                    mcp.tool_spec(alias, &mut server_revisions)
                        .map(|(tool, revision)| {
                            revisions.insert(*alias, revision);
                            tool
                        })
                }
            })
            .collect();
        (specs, revisions)
    }
}

fn local_tool_spec(ctx: &StepContext<'_>, tool: &ToolDecl) -> Result<ToolSpec, StepError> {
    if matches!(tool, ToolDecl::Skill { .. }) {
        return crate::skill_tool::skill_tool_spec(ctx, tool);
    }
    Ok(ToolSpec {
        name: tool.name().to_string(),
        description: tool
            .description()
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("agent tool kind={}", tool.kind())),
        input_schema: agent_tool_schema(tool)?,
    })
}
