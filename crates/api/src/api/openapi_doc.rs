use schemars::JsonSchema;
use serde_json::{Value, json};

use super::openapi_types::{
    ApiHeader, ApiResponse, ApiRoute, ParameterSchema, ResponseBody, ResponseSchema,
    openapi_components,
};
use super::routes::API_ROUTES;
use crate::events::run_event_data_schemas;

pub(crate) fn openapi_paths() -> Value {
    let mut paths = serde_json::Map::new();
    for route in API_ROUTES {
        let entry = paths
            .entry(route.path.to_string())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        let object = entry.as_object_mut().expect("path item must be object");
        object.insert(route.method.into(), route_operation(route));
    }
    Value::Object(paths)
}

fn route_operation(route: &ApiRoute) -> Value {
    let mut operation = serde_json::Map::new();
    operation.insert("summary".into(), Value::String(route.summary.into()));
    let params = path_params_for(route.path);
    let mut params = params;
    params.extend(route.query_parameters.iter().map(|parameter| {
        parameter_json(
            parameter.name,
            "query",
            parameter.required,
            parameter.schema,
            None,
        )
    }));
    params.extend(route.request_headers.iter().map(parameter_json_header));
    if !params.is_empty() {
        operation.insert("parameters".into(), Value::Array(params));
    }
    if let Some(schema) = route.request_schema {
        operation.insert(
            "requestBody".into(),
            json_body(&format!("#/components/schemas/{schema}")),
        );
    }
    let mut responses = serde_json::Map::new();
    responses.insert(route.response.status.to_string(), response(&route.response));
    for additional in route.additional_responses {
        responses.insert(additional.status.to_string(), response(additional));
    }
    // The handler's own failures plus the middleware statuses every route
    // inherits, so an SDK generated from this document knows about 401 and 429
    // without reading the server source.
    for status in route
        .errors
        .iter()
        .copied()
        .chain(crate::api::routes::middleware_error_statuses(route.path))
    {
        if responses.contains_key(&status.to_string()) {
            continue;
        }
        // The two failures every route inherits are referenced, not inlined, so
        // the document defines each response body once.
        if let Some(name) = middleware_response_name(status) {
            responses.insert(
                status.to_string(),
                json!({ "$ref": format!("#/components/responses/{name}") }),
            );
        } else {
            responses
                .entry(status.to_string())
                .or_insert_with(|| error_response(status));
        }
    }
    operation.insert("responses".into(), Value::Object(responses));
    Value::Object(operation)
}

/// Component name for a failure every route inherits from the middleware.
fn middleware_response_name(status: u16) -> Option<&'static str> {
    match status {
        401 => Some("Unauthorized"),
        429 => Some("TooManyRequests"),
        _ => None,
    }
}

/// The shared middleware failure responses, defined once and referenced by
/// every route.
pub(crate) fn shared_error_responses() -> Value {
    json!({
        "Unauthorized": {
            "description": error_description(401),
            "headers": {
                "WWW-Authenticate": {
                    "description": "Bearer realm=\"api\"; the request carried no valid API token",
                    "schema": { "type": "string" }
                }
            },
            "content": {
                "application/problem+json": {
                    "schema": { "$ref": "#/components/schemas/ProblemDetails" }
                }
            }
        },
        "TooManyRequests": {
            "description": error_description(429),
            "headers": {
                "Retry-After": {
                    "description": "Whole seconds to wait before retrying, always at least one",
                    "schema": { "type": "string" }
                }
            },
            "content": {
                "application/problem+json": {
                    "schema": { "$ref": "#/components/schemas/ProblemDetails" }
                }
            }
        }
    })
}

/// Failure response for a status the route handler itself produces.
fn error_response(status: u16) -> Value {
    json!({
        "description": error_description(status),
        "content": {
            "application/problem+json": {
                "schema": { "$ref": "#/components/schemas/ProblemDetails" }
            }
        }
    })
}

fn error_description(status: u16) -> &'static str {
    match status {
        400 => "Invalid request",
        404 => "Resource not found",
        409 => "Resource conflict",
        413 => "Payload too large",
        422 => "Validation failed",
        401 => "Authentication required",
        429 => "Rate limited",
        500 => "Internal server error",
        503 => "Service unavailable",
        _ => "Request failed",
    }
}

fn parameter_json(
    name: &str,
    location: &str,
    required: bool,
    schema: ParameterSchema,
    description: Option<&str>,
) -> Value {
    let mut value = json!({
        "name": name,
        "in": location,
        "required": required,
        "schema": parameter_schema(schema),
    });
    if let Some(description) = description {
        value["description"] = Value::String(description.into());
    }
    value
}

fn parameter_json_header(header: &ApiHeader) -> Value {
    parameter_json(
        header.name,
        "header",
        header.required,
        ParameterSchema::String,
        Some(header.description),
    )
}

fn parameter_schema(schema: ParameterSchema) -> Value {
    match schema {
        ParameterSchema::String => json!({ "type": "string" }),
        ParameterSchema::Boolean => json!({ "type": "boolean" }),
        ParameterSchema::DateTime => json!({ "type": "string", "format": "date-time" }),
        ParameterSchema::Integer {
            minimum,
            maximum,
            default,
        } => {
            let mut schema = json!({ "type": "integer" });
            for (key, value) in [
                ("minimum", minimum),
                ("maximum", maximum),
                ("default", default),
            ] {
                if let Some(value) = value {
                    schema[key] = json!(value);
                }
            }
            schema
        }
        ParameterSchema::Ref(name) => json!({ "$ref": format!("#/components/schemas/{name}") }),
    }
}

pub(crate) fn response(spec: &ApiResponse) -> Value {
    let mut response = json!({ "description": spec.description });
    let body = match spec.body {
        ResponseBody::Json(schema) => {
            let schema = schema.map(response_schema);
            Some(("application/json", schema))
        }
        ResponseBody::Binary(media_type) => Some((
            media_type,
            Some(json!({ "type": "string", "format": "binary" })),
        )),
        ResponseBody::Text(media_type) => Some((media_type, Some(json!({ "type": "string" })))),
        ResponseBody::Empty => None,
    };
    if let Some((media_type, schema)) = body {
        let media = schema.map_or_else(|| json!({}), |schema| json!({ "schema": schema }));
        response["content"] = json!({ media_type: media });
    }
    if !spec.headers.is_empty() {
        let mut headers = serde_json::Map::new();
        for header in spec.headers {
            headers.insert(
                header.name.into(),
                json!({
                    "description": header.description,
                    "schema": { "type": "string" }
                }),
            );
        }
        response["headers"] = Value::Object(headers);
    }
    response
}

fn response_schema(schema: ResponseSchema) -> Value {
    match schema {
        ResponseSchema::Ref(name) => json!({ "$ref": format!("#/components/schemas/{name}") }),
        ResponseSchema::ArrayRef(name) => {
            json!({ "type": "array", "items": { "$ref": format!("#/components/schemas/{name}") } })
        }
    }
}

fn event_fields(schema: &Value) -> String {
    let required = schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    let mut optional = schema["properties"]
        .as_object()
        .expect("event object properties")
        .keys()
        .map(String::as_str)
        .filter(|name| !required.contains(name))
        .collect::<Vec<_>>();
    optional.sort_unstable();
    let mut fields = Vec::new();
    if !required.is_empty() {
        fields.push(format!("`{}`", required.join("`, `")));
    }
    if !optional.is_empty() {
        fields.push(format!("optional: `{}`", optional.join("`, `")));
    }
    fields.join("; ")
}

pub fn run_event_reference_markdown() -> String {
    let components = openapi_components();
    let mut markdown = String::from(
        "## RunEvent Reference\n\nGenerated from the OpenAPI `RunEvent` schema. Every event uses the required envelope fields `seq`, `ts`, `run_id`, `trace_id`, `span_id`, `kind`, and `data`; `path` is present for node-scoped events. Trace and span IDs use W3C-compatible hexadecimal widths. Unknown `kind` values are preserved with opaque `data`.\n\n| Event | `data` fields (required unless marked optional) |\n|---|---|\n",
    );
    for (event, schema_name) in run_event_data_schemas() {
        let schema = &components["schemas"][schema_name];
        let fields = if let Some(variants) = schema["anyOf"].as_array() {
            variants
                .iter()
                .map(|variant| {
                    let pointer = variant["$ref"]
                        .as_str()
                        .and_then(|r| r.strip_prefix("#/components"))
                        .expect("event variant component reference");
                    event_fields(
                        components
                            .pointer(pointer)
                            .expect("registered event variant"),
                    )
                })
                .collect::<Vec<_>>()
                .join(" **or** ")
        } else {
            event_fields(schema)
        };
        markdown.push_str(&format!("| `{event}` | {fields} |\n"));
    }
    markdown.push_str(
        "\n`agent_failed.tool_call_id` identifies a delegated call. `resource_exhaustion` \
         records `resource`, `used` and `allowed`. An absent `llm_route_failed.cost_microusd` \
         means no settled price is available, not that the provider charged zero. `cost_estimated` \
         marks incomplete usage/pricing or an estimate; a possibly dispatched failure with missing \
         or invalid usage keeps cost reports inexact. `llm_cost_unresolved.web_search` marks \
         unresolved search liability with null `calls` and `cost_microusd`.\n",
    );
    markdown.push_str(
        "\n`run_error.run_reference` (`resource`, `selector_kind`, `selector_value`) is present only when a `run_ref` source selector fails to resolve and its resource and selector values are bounded identifiers (1–128 ASCII bytes matching `[A-Za-z0-9._-]+`). The context omits artifact names, paths, raw manifest text, and underlying errors; `run_error.error` remains generic.\n",
    );
    markdown.push_str(
        "\nStored `run_queued` and `run_started` identities use the current journal schema and always carry `elapsed_budget_mode`; runtime folding refuses older qcg-owned identity formats without rewriting them. Engine-written `run_started` and `run_resumed` events always carry `step_budget_baseline` version 1: `used` is total consumed steps at the boundary and `charged` is the cumulative charge-ledger count. Missing or unsupported baselines and mismatches with folded usage or charges prevent execution.\n",
    );
    markdown
}

fn path_params_for(path: &str) -> Vec<Value> {
    let mut params = Vec::new();
    let mut remaining = path;
    while let Some(start) = remaining.find('{') {
        let after_start = &remaining[start + 1..];
        let Some(end) = after_start.find('}') else {
            break;
        };
        let name = &after_start[..end];
        if !name.is_empty() {
            params.push(parameter_json(
                name,
                "path",
                true,
                ParameterSchema::String,
                None,
            ));
        }
        remaining = &after_start[end + 1..];
    }
    params
}

fn json_body(schema_ref: &str) -> Value {
    json!({
        "required": true,
        "content": {
            "application/json": {
                "schema": { "$ref": schema_ref }
            }
        }
    })
}

pub(crate) fn schema<T: JsonSchema>() -> Value {
    serde_json::to_value(schemars::schema_for!(T)).expect("schema must serialize")
}

pub(crate) fn insert_schema<T: JsonSchema>(
    schemas: &mut serde_json::Map<String, Value>,
    name: &str,
) {
    let mut value = schema::<T>();
    promote_defs(&mut value, schemas);
    rewrite_local_defs(&mut value);
    schemas.insert(name.into(), value);
}

fn promote_defs(value: &mut Value, schemas: &mut serde_json::Map<String, Value>) {
    let Some(object) = value.as_object_mut() else {
        return;
    };
    let Some(defs) = object.remove("$defs") else {
        return;
    };
    let Some(defs) = defs.as_object() else {
        return;
    };
    for (name, mut schema) in defs.clone() {
        promote_defs(&mut schema, schemas);
        rewrite_local_defs(&mut schema);
        schemas.entry(name).or_insert(schema);
    }
}

fn rewrite_local_defs(value: &mut Value) {
    match value {
        Value::Object(object) => {
            if let Some(reference) = object
                .get("$ref")
                .and_then(Value::as_str)
                .map(ToString::to_string)
                && let Some(name) = reference.strip_prefix("#/$defs/")
            {
                object.insert(
                    "$ref".into(),
                    Value::String(format!("#/components/schemas/{name}")),
                );
            }
            for value in object.values_mut() {
                rewrite_local_defs(value);
            }
        }
        Value::Array(values) => {
            for value in values {
                rewrite_local_defs(value);
            }
        }
        _ => {}
    }
}
