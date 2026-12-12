#!/usr/bin/env node
// Generates the TypeScript and Python SDKs from docs/openapi.json.
//
// The operation names are pinned in OPERATION_NAMES so generated method
// names stay stable and reviewable; a spec operation without a pinned name
// fails generation instead of drifting into an accidental name. Every
// generated file is checked in and CI re-runs this script to prove it is
// current (scripts/check-sdk.sh).

import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { openapiTypes } from "../frontend/generator/scripts/openapi-types.mjs";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
// QCG_SDK_SPEC overrides the input document for the fail-closed regression
// (`scripts/check-sdk-fail-closed.mjs`); the default stays docs/openapi.json.
const specPath = process.env.QCG_SDK_SPEC ? resolve(process.env.QCG_SDK_SPEC) : resolve(root, "docs/openapi.json");
const spec = JSON.parse(readFileSync(specPath, "utf8"));
// The output root is overridable so `scripts/check-sdk.sh` can generate into
// a temporary directory and compare, leaving the checked-in `clients/` tree
// untouched instead of rewriting the worktree and reverting it.
const outRoot = resolve(process.argv[2] ?? resolve(root, "clients"));

const OPERATION_NAMES = {
  "GET /healthz": "health",
  "GET /metrics": "metrics",
  "GET /api/openapi.json": "openapi",
  "GET /api/generators": "listGenerators",
  "GET /api/generators/{id}": "getGenerator",
  "GET /api/generators/{id}/assets/{path}": "readGeneratorAsset",
  "GET /api/llm/catalog": "llmCatalog",
  "GET /api/mcp/servers": "listMcpServers",
  "POST /api/mcp/servers/{id}/authorization": "startMcpAuthorization",
  "DELETE /api/mcp/servers/{id}/authorization": "clearMcpAuthorization",
  "DELETE /api/mcp/servers/{id}/authorization/pending": "cancelPendingMcpAuthorization",
  "GET /api/mcp/oauth/callback": "completeMcpAuthorization",
  "GET /api/runs": "listRuns",
  "POST /api/runs": "startRun",
  "GET /api/runs/{id}": "getRun",
  "DELETE /api/runs/{id}": "deleteRun",
  "POST /api/runs/{id}/invalidation": "invalidateRun",
  "POST /api/runs/{id}:cancel": "cancelRun",
  "POST /api/runs/{id}/fork": "forkRun",
  "POST /api/runs/{id}/continue": "continueRun",
  "GET /api/runs/{id}/events": "runEvents",
  "GET /api/runs/{id}/artifacts": "listArtifacts",
  "GET /api/runs/{id}/artifacts.zip": "downloadArtifactsZip",
  "GET /api/runs/{id}/artifacts/{path}": "readArtifact",
  "GET /api/runs/{id}/bundle": "downloadRunBundle",
  "GET /api/runs/{id}/journal": "readRunJournal",
  "GET /api/runs/{id}/metrics": "readRunMetrics",
  "GET /api/runs/{id}/queue-position": "readRunQueuePosition",
  "GET /api/runs/{id}/diagnostics": "readRunDiagnostics",
  "PUT /api/runs/{id}/questions/{qid}": "answerQuestion",
  "PUT /api/runs/{id}/confirmations/{cid}": "confirmRun",
};

const METHODS = ["get", "post", "put", "delete"];

// Internal markers keep generated model names out of the collision-safe
// builtin import rewrite until its alias has been selected.
const PY_BUILTINS_TOKEN = "\u0001qcg_sdk_builtins\u0001";
const PY_BUILTINS_IMPORT_TOKEN = "\u0001qcg_sdk_builtins_import\u0001";
const PY_MODEL_TYPES_TOKEN = "\u0001qcg_sdk_model_types\u0001";
const PY_OPERATIONS_TOKEN = "\u0001qcg_sdk_operations\u0001";

function operations() {
  const found = [];
  for (const [path, entry] of Object.entries(spec.paths)) {
    for (const method of METHODS) {
      const operation = entry[method];
      if (!operation) continue;
      const key = `${method.toUpperCase()} ${path}`;
      const name = OPERATION_NAMES[key];
      if (!name) {
        throw new Error(`spec operation has no pinned SDK name: ${key}`);
      }
      found.push({ path, method, operation, name });
    }
  }
  const pinned = new Set(Object.keys(OPERATION_NAMES));
  for (const key of pinned) {
    if (!found.some(({ path, method }) => `${method.toUpperCase()} ${path}` === key)) {
      throw new Error(`pinned SDK operation is missing from the spec: ${key}`);
    }
  }
  return found;
}

function pathParams(path) {
  return [...path.matchAll(/\{([^}]+)\}/g)].map((match) => match[1]);
}

function jsonSchema(operation, section) {
  return operation[section]?.content?.["application/json"];
}

function headerParams(operation) {
  return (operation.parameters ?? []).filter((p) => p.in === "header").map((p) => p.name);
}

// A path template parameter named `path` is a multi-segment wildcard
// (generator assets, run artifacts): it may contain slashes, so it is
// encoded segment by segment. Every other parameter is a single segment.
function isWildcardParam(name) {
  return name === "path";
}

// Success response for an operation: the lowest 2xx code plus its media
// types. Used to pick the runtime reader (JSON/text/bytes/stream/empty).
function successResponse(entry) {
  const responses = entry.operation.responses ?? {};
  const codes = Object.keys(responses)
    .filter((code) => /^2\d\d$/.test(code))
    .sort((left, right) => Number(left) - Number(right));
  for (const code of codes) {
    const content = responses[code]?.content ?? {};
    return { code, mediaTypes: Object.keys(content) };
  }
  return { code: codes[0] ?? "200", mediaTypes: [] };
}

function responseKind(entry) {
  const { code, mediaTypes } = successResponse(entry);
  if (code === "204" || mediaTypes.length === 0) return "empty";
  const primary = mediaTypes[0];
  if (primary === "application/json") return "json";
  if (primary === "application/x-ndjson") return "ndjson";
  if (primary === "text/event-stream") return "text";
  if (primary.startsWith("text/")) return "text";
  return "bytes";
}

function jsonTypeRef(entry) {
  const responses = entry.operation.responses ?? {};
  const codes = Object.keys(responses)
    .filter((code) => /^2\d\d$/.test(code))
    .sort((left, right) => Number(left) - Number(right));
  for (const code of codes) {
    const content = responses[code]?.content?.["application/json"];
    if (content) {
      return `paths[${JSON.stringify(entry.path)}][${JSON.stringify(entry.method)}]["responses"][${code}]["content"]["application/json"]`;
    }
  }
  return "void";
}

function tsReturnType(entry) {
  const kind = responseKind(entry);
  switch (kind) {
    case "json":
      return `${jsonTypeRef(entry)} | null`;
    case "ndjson":
      return `unknown[] | null`;
    case "text":
      return `string | null`;
    case "bytes":
      return `Uint8Array | null`;
    case "empty":
      return "void";
  }
}

function tsReader(entry) {
  const kind = responseKind(entry);
  switch (kind) {
    case "json":
      return "this.requestJson";
    case "ndjson":
      return "this.requestNdjson";
    case "text":
      return "this.requestText";
    case "bytes":
      return "this.requestBytes";
    case "empty":
      return "this.requestEmpty";
  }
}

function tsPathTemplate(path) {
  return path.replace(/\{([^}]+)\}/g, (_, name) =>
    isWildcardParam(name) ? "${encodePathParam(" + name + ")}" : "${encodeURIComponent(" + name + ")}",
  );
}

function tsOperation(entry) {
  const params = pathParams(entry.path);
  const args = params.map((name) => `${name}: string`);
  const hasQuery = Boolean(entry.operation.parameters?.some((parameter) => parameter.in === "query"));
  if (hasQuery) {
    args.push(
      `query?: paths[${JSON.stringify(entry.path)}][${JSON.stringify(entry.method)}]["parameters"]["query"]`,
    );
  }
  const bodySchema = jsonSchema(entry.operation, "requestBody");
  if (bodySchema) {
    args.push(
      `body: paths[${JSON.stringify(entry.path)}][${JSON.stringify(entry.method)}]["requestBody"]["content"]["application/json"]`,
    );
  }
  const headers = headerParams(entry.operation);
  const hasIdempotency = headers.includes("Idempotency-Key");
  const needsOptions = hasQuery || bodySchema || headers.length > 0;
  if (needsOptions) {
    const parts = [];
    if (hasQuery) parts.push("query?: Record<string, unknown>");
    if (bodySchema) parts.push("body?: unknown");
    parts.push("headers?: Record<string, string>");
    if (hasIdempotency) parts.push("idempotencyKey?: string");
    args.push(`options?: { ${parts.join("; ")} }`);
  }
  const call = [];
  if (hasQuery) {
    call.push("query: query ?? options?.query");
  }
  if (bodySchema) {
    call.push(headers.length > 0 || hasQuery ? "body: body ?? options?.body" : "body");
  }
  if (headers.length > 0 || (hasQuery && needsOptions) || (bodySchema && needsOptions)) {
    const headerExpr = hasIdempotency
      ? "this.withIdempotency(options?.headers, options?.idempotencyKey)"
      : "options?.headers";
    call.push(`headers: ${headerExpr}`);
  }
  const options = call.length > 0 ? `{ ${call.join(", ")} }` : "";
  const reader = tsReader(entry);
  const ret = tsReturnType(entry);
  const callExpr =
    reader === "this.requestJson"
      ? `${reader}<${ret}>("${entry.method.toUpperCase()}", \`${tsPathTemplate(entry.path)}\`${options ? `, ${options}` : ""})`
      : `${reader}("${entry.method.toUpperCase()}", \`${tsPathTemplate(entry.path)}\`${options ? `, ${options}` : ""})`;
  // Query/body shorthand: when the caller passes query/body positionally,
  // forward them; `options` carries headers and the idempotency key.
  return `  async ${entry.name}(${args.join(", ")}): Promise<${ret}> {
    return ${callExpr};
  }`;
}

function snakeCase(name) {
  return name.replace(/([a-z0-9])([A-Z])/g, "$1_$2").toLowerCase();
}

function pyResponseKind(entry) {
  return responseKind(entry);
}

// Python response typing: dependency-free OpenAPI-derived aliases.
//
// The generator emits a compact, deterministic model section covering the
// transitive closure of component schemas reachable from JSON success
// responses. Python `Literal`-supported enums, consts, and oneOf/anyOf
// scalar unions become `Literal` aliases (strings, integers, booleans and
// null map to Python `Literal[...]` with `True`/`False`/`None`); objects
// become
// Required/optional `TypedDict` pairs; oneOf/anyOf object unions (for example
// ContainerNetwork) become named variant `TypedDict`s plus a union alias.
// `dict[str, X]` follows schema-directed `additionalProperties`; `Any` is
// reserved for genuinely open schemas (schemaless JSON bodies, free-form
// `meta`/`ui` maps, the opaque `ConfirmSpec.details` field and the
// JSON-Schema `InputField.schema` field). Mixed objects (properties plus a
// map `additionalProperties`), enum/const values without a Python `Literal`
// form (objects, arrays, floats and unsafe integers), closed empty
// objects, unknown types and unmodelled
// combinators (`allOf`/`not`/`if`/`then`/`else`) fail generation instead of
// widening, so a
// future spec shape without a faithful stdlib form cannot land as a wrong
// type. Runtime wire behavior is unchanged: annotations are strings under
// `from __future__ import annotations`.
function pyCap(word) {
  const text = String(word);
  return text.length === 0 ? text : text[0].toUpperCase() + text.slice(1);
}

function pyRefName(ref) {
  return String(ref).split("/").at(-1);
}

function pyLiteralValues(schema, seen = new Set()) {
  const schemas = spec.components.schemas;
  if (!schema || typeof schema !== "object" || seen.has(schema)) return null;
  if (typeof schema.$ref === "string") {
    const target = schemas[pyRefName(schema.$ref)];
    if (!target) return null;
    seen.add(schema);
    return pyLiteralValues(target, seen);
  }
  if (Array.isArray(schema.enum)) return [...schema.enum];
  if (Object.hasOwn(schema, "const")) return [schema.const];
  for (const key of ["oneOf", "anyOf"]) {
    if (Array.isArray(schema[key])) {
      const parts = schema[key].map((branch) => pyLiteralValues(branch, new Set(seen)));
      if (parts.length > 0 && parts.every(Boolean)) return parts.flat();
    }
  }
  return null;
}

// Python literal for one value with a faithful `Literal` form
// (str/integer/boolean/null); null for floats (including unsafe integers),
// objects and arrays which have no faithful `Literal` form
// (`typing.Literal` does not support floats).
function pyScalarLiteral(value) {
  if (value === null) return "None";
  if (typeof value === "string") return JSON.stringify(value);
  if (typeof value === "boolean") return value ? "True" : "False";
  if (typeof value === "number" && Number.isInteger(value) && Number.isSafeInteger(value))
    return JSON.stringify(value);
  return null;
}

function pyLiteralExpr(values) {
  const parts = values.map(pyScalarLiteral);
  if (parts.some((part) => part === null)) return null;
  return `Literal[${parts.join(", ")}]`;
}

// Follows $ref through properties, items, additionalProperties and
// oneOf/anyOf branches starting from a root schema object.
function pyCollectRefs(root, into) {
  const schemas = spec.components.schemas;
  const visit = (node) => {
    if (!node || typeof node !== "object") return;
    if (typeof node.$ref === "string" && node.$ref.startsWith("#/components/schemas/")) {
      const name = pyRefName(node.$ref);
      if (into.has(name)) return;
      into.add(name);
      visit(schemas[name]);
      return;
    }
    for (const key of ["properties", "items", "additionalProperties", "oneOf", "anyOf"]) {
      const child = node[key];
      if (!child || typeof child !== "object") continue;
      if (Array.isArray(child)) child.forEach(visit);
      else if (key === "properties") Object.values(child).forEach(visit);
      else visit(child);
    }
  };
  visit(root);
}

// Named models reachable from every JSON success response, including the
// item type of inline array responses (GET /api/generators).
function pyReachableModels() {
  const names = new Set();
  for (const path of Object.keys(spec.paths)) {
    for (const method of METHODS) {
      const operation = spec.paths[path][method];
      if (!operation) continue;
      const codes = Object.keys(operation.responses ?? {})
        .filter((code) => /^2\d\d$/.test(code))
        .sort((left, right) => Number(left) - Number(right));
      for (const code of codes) {
        const schema = operation.responses[code]?.content?.["application/json"]?.schema;
        if (schema) {
          pyCollectRefs(schema, names);
          break;
        }
      }
    }
  }
  return [...names].sort();
}

// Builtin generics/types use a module alias selected after model emission
// (normally `builtins`, or a collision-free `_qcg_sdk_builtins*` name).
// This keeps a component named `builtins` from replacing the module used by
// generated aliases, annotations, and client methods. `from __future__ import
// annotations` keeps runtime behavior unchanged.
//
function pyRejectCombinators(schema, label) {
  if (["allOf", "not", "if", "then", "else"].some((key) => schema[key] !== undefined)) {
    throw new Error(`unsupported schema combinator for ${label}`);
  }
}

// Inline type expression for fields and branches. `owner`/`field` name
// synthetic `TypedDict`s for inline objects with properties; every
// synthesized definition is recorded in `synths` for emission. Fail-closed:
// shapes without a faithful stdlib form (mixed objects,
// literals without a Python-`Literal` form/empty literals, closed empty objects, unknown types, unmodelled
// combinators) throw instead of widening to `Any`/`dict[str, Any]`/primitives.
function pyTypeOf(schema, owner, field, synths, refs = null) {
  const label = `${owner}.${field}`;
  if (schema === true) return "Any";
  if (schema === false) throw new Error(`unsupported false schema for ${label}`);
  if (schema === null || schema === undefined) return "Any";
  if (typeof schema !== "object") throw new Error(`unsupported schema shape for ${label}`);
  pyRejectCombinators(schema, label);
  if (typeof schema.$ref === "string") {
    const name = pyRefName(schema.$ref);
    if (refs) refs.add(name);
    return name;
  }
  if (Array.isArray(schema.enum) && schema.enum.length === 0) {
    throw new Error(`unsupported empty enum for ${label}`);
  }
  const literal = pyLiteralValues(schema);
  if (Array.isArray(literal) && literal.length > 0) {
    const expr = pyLiteralExpr(literal);
    if (expr === null) throw new Error(`unsupported Python Literal value for ${label}`);
    return expr;
  }
  for (const key of ["oneOf", "anyOf"]) {
    if (Array.isArray(schema[key])) {
      if (schema[key].length === 0) throw new Error(`unsupported empty ${key} for ${label}`);
      const parts = [...new Set(schema[key].map((branch) => pyTypeOf(branch, owner, field, synths, refs)))];
      return parts.join(" | ");
    }
  }
  if (Array.isArray(schema.type)) {
    if (schema.type.length === 0) throw new Error(`unsupported empty type array for ${label}`);
    const parts = [
      ...new Set(
        schema.type.map((name) =>
          pyTypeOf({ ...schema, type: name, oneOf: undefined, anyOf: undefined }, owner, field, synths, refs),
        ),
      ),
    ];
    return parts.join(" | ");
  }
  switch (schema.type) {
    case "string":
      return `${PY_BUILTINS_TOKEN}.str`;
    case "integer":
      return `${PY_BUILTINS_TOKEN}.int`;
    case "number":
      return `${PY_BUILTINS_TOKEN}.float`;
    case "boolean":
      return `${PY_BUILTINS_TOKEN}.bool`;
    case "null":
      return "None";
    case "array":
      return `${PY_BUILTINS_TOKEN}.list[${pyTypeOf(schema.items ?? {}, owner, field, synths, refs)}]`;
    case "object":
      break;
    case undefined:
      break;
    default:
      throw new Error(`unsupported type ${JSON.stringify(schema.type)} for ${label}`);
  }
  // Schemaless open value (for example `{"description": ...}` or
  // `{"default": null}` with no type/properties/map): genuinely open.
  if (schema.type === undefined && !schema.properties && schema.additionalProperties === undefined) return "Any";
  if (schema.properties && typeof schema.properties === "object") {
    if (Object.keys(schema.properties).length === 0) {
      if (schema.additionalProperties === false) {
        throw new Error(`unsupported closed empty object for ${label}`);
      }
      const valueType =
        schema.additionalProperties === undefined || schema.additionalProperties === true
          ? "Any"
          : pyTypeOf(schema.additionalProperties, owner, `${field}Value`, synths, refs);
      return `${PY_BUILTINS_TOKEN}.dict[${PY_BUILTINS_TOKEN}.str, ${valueType}]`;
    }
    if (schema.additionalProperties !== undefined && schema.additionalProperties !== false) {
      throw new Error(`unsupported mixed object with properties and additionalProperties for ${label}`);
    }
    const name = `${owner}${pyCap(field)}`;
    if (!synths.has(name)) synths.set(name, schema);
    return name;
  }
  const ap = schema.additionalProperties;
  if (ap === undefined || ap === true) return `${PY_BUILTINS_TOKEN}.dict[${PY_BUILTINS_TOKEN}.str, Any]`;
  if (ap === false) throw new Error(`unsupported closed empty object for ${label}`);
  return `${PY_BUILTINS_TOKEN}.dict[${PY_BUILTINS_TOKEN}.str, ${pyTypeOf(ap, owner, field, synths, refs)}]`;
}

// Deterministic dependency order for union/array/map aliases: an alias
// assignment (`Alpha = <builtins-module>.list[Zeta]`) executes at import time, so each
// dependency must be defined first. Alphabetical emission put `Alpha`
// before `Zeta` and raised `NameError` at import. Dependencies are the
// `$ref` edges that occur in each generated alias RHS (for example
// `Alpha = <builtins-module>.list[Zeta]` records `Alpha -> Zeta` because its items hold a
// `$ref` to `Zeta`), not raw identifier tokens: builtin constructors such
// as `builtins.list`/`builtins.str`/`builtins.dict` in `builtins.list[builtins.str]` never form an edge, a value like
// `Literal["Zeta"]` holds no `$ref` and so does not count as a reference
// to `Zeta`, and `$ref`s nested inside already-emitted `TypedDict` field
// annotations (synthetic inline objects) are not part of the RHS.
// Self-references count too, so `Alpha = builtins.list[Alpha]` fails as circular.
// `Literal` aliases and `TypedDict`s are already emitted before aliases, so
// only alias-to-alias edges constrain the order. Cycles (for example
// mutually recursive arrays) have no safe order and fail generation instead
// of emitting a module that cannot import.
function pyOrderUnionAliases(unions, aliasRefs) {
  const names = new Set(unions.keys());
  const deps = new Map();
  for (const name of unions.keys()) {
    const refs = aliasRefs.get(name) ?? new Set();
    deps.set(name, new Set([...refs].filter((ref) => names.has(ref))));
  }
  const ordered = [];
  const remaining = new Map(deps);
  while (remaining.size > 0) {
    const ready = [...remaining.keys()]
      .filter((name) => [...remaining.get(name)].every((dep) => !remaining.has(dep)))
      .sort();
    if (ready.length === 0) {
      throw new Error(
        `unsupported circular alias dependency: ${[...remaining.keys()].sort().join(", ")}`,
      );
    }
    const next = ready[0];
    ordered.push(next);
    remaining.delete(next);
  }
  return ordered;
}

function pyModelTypes() {
  const schemas = spec.components.schemas;
  const literals = new Map();
  const unions = new Map();
  const aliasRefs = new Map();
  const objects = new Map();
  const synths = new Map();
  for (const name of pyReachableModels()) {
    const schema = schemas[name];
    if (!schema || typeof schema !== "object") throw new Error(`unresolved response schema: ${name}`);
    pyRejectCombinators(schema, name);
    if (Array.isArray(schema.enum) && schema.enum.length === 0) {
      throw new Error(`unsupported empty enum: ${name}`);
    }
    for (const key of ["oneOf", "anyOf"]) {
      if (Array.isArray(schema[key]) && schema[key].length === 0) {
        throw new Error(`unsupported empty ${key} for ${name}`);
      }
    }
    const literal = pyLiteralValues(schema);
    if (Array.isArray(literal) && literal.length > 0) {
      if (pyLiteralExpr(literal) === null) throw new Error(`unsupported Python Literal value: ${name}`);
      literals.set(name, literal);
    } else if (Array.isArray(schema.oneOf) || Array.isArray(schema.anyOf)) {
      unions.set(name, schema);
      aliasRefs.set(name, new Set());
    } else if (Array.isArray(schema.type)) {
      unions.set(name, schema);
      aliasRefs.set(name, new Set());
    } else if (schema.properties || schema.type === "object") {
      const propertyCount = Object.keys(schema.properties ?? {}).length;
      if (propertyCount === 0) {
        if (schema.additionalProperties === false) {
          throw new Error(`unsupported closed empty object: ${name}`);
        }
        const emptyRefs = new Set();
        aliasRefs.set(name, emptyRefs);
        const valueType =
          schema.additionalProperties === undefined || schema.additionalProperties === true
            ? "Any"
            : pyTypeOf(schema.additionalProperties, name, "value", synths, emptyRefs);
        unions.set(name, `${PY_BUILTINS_TOKEN}.dict[${PY_BUILTINS_TOKEN}.str, ${valueType}]`);
      } else {
        if (schema.additionalProperties !== undefined && schema.additionalProperties !== false) {
          throw new Error(`unsupported mixed object with properties and additionalProperties: ${name}`);
        }
        objects.set(name, schema);
      }
    } else if (schema.type === "array") {
      unions.set(name, schema);
      aliasRefs.set(name, new Set());
    } else {
      throw new Error(`unsupported response schema shape: ${name}`);
    }
  }
  for (const [name, schema] of [...unions]) {
    if (schema.type === "array") {
      const refs = aliasRefs.get(name) ?? new Set();
      aliasRefs.set(name, refs);
      unions.set(name, `${PY_BUILTINS_TOKEN}.list[${pyTypeOf(schema.items ?? {}, name, "item", synths, refs)}]`);
    }
  }
  // Object-union branches with properties become named variant TypedDicts;
  // discriminant `mode` consts give readable names (ContainerNetworkNone).
  // Mixed variant objects (properties plus a map additionalProperties) fail
  // instead of dropping the map half.
  for (const [name, schema] of [...unions]) {
    if (typeof schema === "string") continue;
    if (Array.isArray(schema.type)) {
      const refs = aliasRefs.get(name) ?? new Set();
      aliasRefs.set(name, refs);
      unions.set(name, pyTypeOf(schema, name, "value", synths, refs));
      continue;
    }
    const key = Array.isArray(schema.oneOf) ? "oneOf" : "anyOf";
    const refs = aliasRefs.get(name) ?? new Set();
    aliasRefs.set(name, refs);
    const parts = schema[key].map((branch, index) => {
      if (branch && typeof branch === "object" && !branch.$ref && branch.properties) {
        if (branch.additionalProperties !== undefined && branch.additionalProperties !== false) {
          throw new Error(`unsupported mixed object with properties and additionalProperties: ${name}Variant${index}`);
        }
        let suffix = `Variant${index}`;
        const mode = branch.properties?.mode;
        if (mode && typeof mode.const === "string") {
          const clean = mode.const
            .split(/[^A-Za-z0-9]+/)
            .filter(Boolean)
            .map(pyCap)
            .join("");
          if (clean) suffix = clean;
        }
        const variant = `${name}${suffix}`;
        if (!synths.has(variant)) synths.set(variant, branch);
        return variant;
      }
      return pyTypeOf(branch, name, `variant${index}`, synths, refs);
    });
    unions.set(name, [...new Set(parts)].join(" | "));
  }
  const computed = new Map();
  const computeFields = (typeName, modelSchema) => {
    pyRejectCombinators(modelSchema, typeName);
    if (Array.isArray(modelSchema.type) || (modelSchema.type !== undefined && modelSchema.type !== "object")) {
      throw new Error(`unsupported schema type for ${typeName}`);
    }
    if (
      modelSchema.properties &&
      modelSchema.additionalProperties !== undefined &&
      modelSchema.additionalProperties !== false
    ) {
      throw new Error(`unsupported mixed object with properties and additionalProperties: ${typeName}`);
    }
    const required = new Set(modelSchema.required ?? []);
    const req = [];
    const opt = [];
    for (const [fieldName, fieldSchema] of Object.entries(modelSchema.properties ?? {})) {
      const fieldType = pyTypeOf(fieldSchema, typeName, fieldName, synths);
      (required.has(fieldName) ? req : opt).push([fieldName, fieldType]);
    }
    computed.set(typeName, { req, opt });
  };
  for (const [name, schema] of objects) computeFields(name, schema);
  // Drain synthesized inline objects (and any objects nested inside them).
  const drained = new Set();
  let grew = true;
  while (grew) {
    grew = false;
    for (const [synthName, synthSchema] of [...synths]) {
      if (!computed.has(synthName) && !drained.has(synthName)) {
        drained.add(synthName);
        computeFields(synthName, synthSchema);
        grew = true;
      }
    }
  }
  const lines = [];
  for (const name of [...literals.keys()].sort()) {
    const expr = pyLiteralExpr(literals.get(name));
    if (expr === null) throw new Error(`unsupported Python Literal value: ${name}`);
    lines.push(`${name} = ${expr}`);
  }
  for (const typeName of [...new Set([...objects.keys(), ...synths.keys()])].sort()) {
    const entry = computed.get(typeName);
    const req = entry.req;
    const opt = entry.opt;
    const reqBody = req.map(([key, value]) => `    ${key}: ${value}`).join("\n");
    const optBody = opt.map(([key, value]) => `    ${key}: ${value}`).join("\n");
    if (req.length > 0 && opt.length > 0) {
      lines.push(`class _${typeName}Required(TypedDict):\n${reqBody}`, `class ${typeName}(_${typeName}Required, total=False):\n${optBody}`);
    } else if (req.length > 0) {
      lines.push(`class ${typeName}(TypedDict):\n${reqBody}`);
    } else if (opt.length > 0) {
      lines.push(`class ${typeName}(TypedDict, total=False):\n${optBody}`);
    } else {
      lines.push(`class ${typeName}(TypedDict, total=False):\n    pass`);
    }
  }
  for (const name of pyOrderUnionAliases(unions, aliasRefs)) {
    lines.push(`${name} = ${unions.get(name)}`);
  }
  const declarationNames = new Set([
    ...literals.keys(),
    ...objects.keys(),
    ...synths.keys(),
    ...unions.keys(),
    "Any",
    "Iterator",
    "Literal",
    "TypedDict",
    "QcgError",
    "QcgClientOptions",
    "RequestOptions",
    "QcgClient",
    "codecs",
    "contextlib",
    "json",
    "urllib",
    "quote",
    "urlencode",
  ]);
  for (const [name, entry] of computed) {
    if (entry.req.length > 0 && entry.opt.length > 0) declarationNames.add(`_${name}Required`);
  }
  let builtinsAlias = "builtins";
  if (declarationNames.has(builtinsAlias)) {
    builtinsAlias = "_qcg_sdk_builtins";
    for (let suffix = 2; declarationNames.has(builtinsAlias); suffix++) {
      builtinsAlias = `_qcg_sdk_builtins_${suffix}`;
    }
  }
  return {
    code: lines.join("\n\n\n").replaceAll(PY_BUILTINS_TOKEN, builtinsAlias),
    builtinsAlias,
  };
}

// Inline JSON return type for an operation: a named model, a list of one,
// or Any for genuinely open (schemaless) bodies such as /healthz.
function pyJsonReturnType(entry, builtinsAlias) {
  const responses = entry.operation.responses ?? {};
  const codes = Object.keys(responses)
    .filter((code) => /^2\d\d$/.test(code))
    .sort((left, right) => Number(left) - Number(right));
  for (const code of codes) {
    const content = responses[code]?.content?.["application/json"];
    if (content) {
      const schema = content.schema;
      if (!schema || Object.keys(schema).length === 0) return "Any";
      if (typeof schema.$ref === "string") return pyRefName(schema.$ref);
      if (schema.type === "array" && schema.items && typeof schema.items.$ref === "string") {
        return `${builtinsAlias}.list[${pyRefName(schema.items.$ref)}]`;
      }
      throw new Error(`unsupported JSON response schema for ${entry.method.toUpperCase()} ${entry.path}`);
    }
  }
  return "Any";
}

function pyOperation(entry, builtinsAlias) {
  const params = pathParams(entry.path);
  const args = params.map((name) => snakeCase(name));
  const hasQuery = Boolean(entry.operation.parameters?.some((parameter) => parameter.in === "query"));
  if (hasQuery) args.push("query=None");
  const hasBody = Boolean(jsonSchema(entry.operation, "requestBody"));
  if (hasBody) args.push("body=None");
  const headers = headerParams(entry.operation);
  if (headers.length > 0) args.push("headers=None");
  if (headers.includes("Idempotency-Key")) args.push("idempotency_key=None");
  const kind = pyResponseKind(entry);
  const reader =
    kind === "json"
      ? "self._request_json"
      : kind === "ndjson"
        ? "self._request_ndjson"
        : kind === "text"
          ? "self._request_text"
          : kind === "bytes"
            ? "self._request_bytes"
            : "self._request_empty";
  const pathExpr = (name) =>
    isWildcardParam(name)
      ? `{_encode_path(${snakeCase(name)})}`
      : `{_encode_segment(${snakeCase(name)})}`;
  const template = entry.path.replace(/\{([^}]+)\}/g, (_, name) => pathExpr(name));
  const path = params.length > 0 ? `f"${template}"` : JSON.stringify(entry.path);
  const call = [];
  if (hasQuery) call.push("query=query");
  if (hasBody) call.push("body=body");
  if (headers.length > 0) call.push("headers=headers");
  if (headers.includes("Idempotency-Key")) call.push("idempotency_key=idempotency_key");
  const signature = ["self", ...args].join(", ");
  const annotation =
    kind === "json"
      ? ` -> ${pyJsonReturnType(entry, builtinsAlias)} | None`
      : kind === "ndjson"
        ? ` -> ${builtinsAlias}.list[Any] | None`
        : kind === "text"
          ? ` -> ${builtinsAlias}.str | None`
          : kind === "bytes"
            ? ` -> ${builtinsAlias}.bytes | None`
            : " -> None";
  return `    def ${snakeCase(entry.name)}(${signature})${annotation}:\n        return ${reader}("${entry.method.toUpperCase()}", ${path}${call.length ? ", " + call.join(", ") : ""})`;
}

const pinned = operations();

const ts = `// Generated by scripts/generate-sdk.mjs from docs/openapi.json; do not edit.
import type { paths } from "./types";

export type QcgClientOptions = {
  /** Origin for the API, for example \`http://127.0.0.1:8080\`. Defaults to same-origin. */
  baseUrl?: string;
  /** Bearer token for an authenticated instance; sent only as a header. */
  token?: string;
  /** Fetch implementation override (tests, Node runtimes). */
  fetch?: typeof fetch;
};

export type RequestOptions = {
  query?: Record<string, unknown>;
  body?: unknown;
  headers?: Record<string, string>;
  idempotencyKey?: string;
};

export class QcgError extends Error {
  constructor(
    public readonly status: number,
    public readonly problem: unknown,
    message: string,
  ) {
    super(message);
    this.name = "QcgError";
  }
}

/** Reads only nonempty string messages; the original problem stays unknown. */
function problemMessage(problem: unknown): string | undefined {
  if (typeof problem !== "object" || problem === null) return undefined;
  const { detail, title } = problem as { detail?: unknown; title?: unknown };
  if (typeof detail === "string" && detail.length > 0) return detail;
  if (typeof title === "string" && title.length > 0) return title;
  return undefined;
}

/** Encodes one path segment (no slashes survive). */
function encodeSegment(value: string): string {
  return encodeURIComponent(value);
}

/** Encodes a multi-segment wildcard path, preserving slashes. */
function encodePathParam(value: string): string {
  return value
    .split("/")
    .map((segment) => encodeURIComponent(segment))
    .join("/");
}

export class QcgClient {
  private readonly baseUrl: string;
  private token?: string;
  private readonly fetchImpl: typeof fetch;

  constructor(options: QcgClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? "").replace(/\\/$/, "");
    this.token = options.token;
    this.fetchImpl = options.fetch ?? globalThis.fetch;
  }

  /** Replaces the bearer token for subsequent requests. */
  setToken(token: string | undefined): void {
    this.token = token;
  }

  private url(path: string, query?: Record<string, unknown>): string {
    const params = new URLSearchParams();
    for (const [key, value] of Object.entries(query ?? {})) {
      if (value === undefined || value === null) continue;
      if (typeof value === "boolean") params.set(key, value ? "true" : "false");
      else params.set(key, String(value));
    }
    const suffix = params.size > 0 ? \`?\${params.toString()}\` : "";
    return \`\${this.baseUrl}\${path}\${suffix}\`;
  }

  private headers(extra?: Record<string, string>): Headers {
    const headers = new Headers(extra);
    if (this.token) headers.set("authorization", \`Bearer \${this.token}\`);
    return headers;
  }

  private withIdempotency(
    extra?: Record<string, string>,
    idempotencyKey?: string,
  ): Record<string, string> | undefined {
    if (idempotencyKey === undefined) return extra;
    return { ...extra, "idempotency-key": idempotencyKey };
  }

  private static readonly MAX_REDIRECTS = 5;

  private async checkedFetch(
    url: string,
    init: RequestInit,
    hops = 0,
    visited: string[] = [],
  ): Promise<Response> {
    // G05: manual redirects are followed finitely (max 5 hops) with cycle
    // detection and a clear error. Unbounded recursion previously followed
    // self-loops forever; the hop count and the visited list bound it.
    // The bearer token lives only in memory and is stripped cross-origin
    // or over a TLS downgrade (F04, preserved).
    const response = await this.fetchImpl(url, { ...init, redirect: "manual" });
    const location = response.headers.get("location");
    if (
      location !== null &&
      [301, 302, 303, 307, 308].includes(response.status)
    ) {
      // The request URL may be relative (default same-origin "/api/..."),
      // which URL() cannot parse as a base: resolve it first so relative
      // Locations and origin comparisons work in every runtime (G05-02).
      let current: URL;
      let next: URL;
      try {
        current = new URL(url, this.absoluteBaseFor(url));
        next = new URL(location, current);
      } catch {
        await this.discardBody(response);
        throw new QcgError(
          response.status,
          {},
          "redirect location is not a valid URL: " + location,
        );
      }
      if (hops >= QcgClient.MAX_REDIRECTS) {
        await this.discardBody(response);
        throw new QcgError(
          response.status,
          {},
          "redirect limit exceeded after " + QcgClient.MAX_REDIRECTS + " hops",
        );
      }
      if (visited.includes(next.href)) {
        await this.discardBody(response);
        throw new QcgError(response.status, {}, "redirect cycle detected: " + next.href);
      }
      const crossOrigin = next.origin !== current.origin;
      const downgrade = current.protocol === "https:" && next.protocol !== "https:";
      const initHeaders = new Headers(init.headers);
      if ((crossOrigin || downgrade) && initHeaders.has("authorization")) {
        initHeaders.delete("authorization");
      }
      const nextInit: RequestInit = { ...init, headers: initHeaders };
      // A 303 rewrites to GET except for HEAD; 301/302 rewrite POST to GET.
      const method = (init.method ?? "GET").toUpperCase();
      if (
        (response.status === 303 && method !== "HEAD") ||
        ((response.status === 301 || response.status === 302) && method === "POST")
      ) {
        nextInit.method = "GET";
        nextInit.body = undefined;
        initHeaders.delete("content-type");
        initHeaders.delete("content-length");
      }
      // G05-04: release the intermediate response before following, so an
      // abandoned redirect chain cannot accumulate unread connections.
      await this.discardBody(response);
      return this.checkedFetch(next.href, nextInit, hops + 1, [...visited, current.href]);
    }
    return response;
  }

  private absoluteBaseFor(url: string): string | undefined {
    // Absolute request URLs need no base. Otherwise prefer the configured
    // baseUrl when it is absolute; in browsers fall back to the document
    // base so same-origin "/api/..." resolves; in Node without a base,
    // use a dummy origin purely for resolution (the fetch itself already
    // received the original url).
    try {
      new URL(url);
      return undefined;
    } catch {
      // Relative: fall through to the base candidates below.
    }
    if (this.baseUrl) {
      try {
        new URL(this.baseUrl);
        return this.baseUrl;
      } catch {
        // Non-absolute baseUrl: try the runtime location next.
      }
    }
    try {
      const href = (globalThis as { location?: { href?: unknown } }).location?.href;
      if (typeof href === "string" && href) return href;
    } catch {
      // No location: use the dummy origin below.
    }
    return "http://localhost";
  }

  private async discardBody(response: Response): Promise<void> {
    try {
      if (response.body) await response.body.cancel();
    } catch {
      // Best-effort: the connection may already be closed.
    }
  }

  private async readProblem(response: Response): Promise<unknown> {
    const text = await response.text();
    if (!text) return {};
    try {
      return JSON.parse(text) as unknown;
    } catch {
      return { detail: text };
    }
  }

  private async throwForStatus(response: Response): Promise<never> {
    const problem = await this.readProblem(response);
    throw new QcgError(response.status, problem, problemMessage(problem) || response.statusText);
  }

  async request<T>(
    method: string,
    path: string,
    options: { query?: Record<string, unknown>; body?: unknown } = {},
  ): Promise<T> {
    return this.requestJson(method, path, options);
  }

  private async requestJson<T>(
    method: string,
    path: string,
    options: RequestOptions = {},
  ): Promise<T> {
    const headers = this.headers(
      options.body === undefined ? options.headers : { "content-type": "application/json", ...options.headers },
    );
    const response = await this.checkedFetch(this.url(path, options.query), {
      method,
      headers,
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
    });
    if (response.status === 304) return null as T;
    if (!response.ok) await this.throwForStatus(response);
    if (response.status === 204) return undefined as T;
    const text = await response.text();
    if (!text) return undefined as T;
    return JSON.parse(text) as T;
  }

  private async requestText(
    method: string,
    path: string,
    options: RequestOptions = {},
  ): Promise<string | null> {
    const response = await this.checkedFetch(this.url(path, options.query), {
      method,
      headers: this.headers(options.headers),
    });
    if (response.status === 304) return null;
    if (!response.ok) await this.throwForStatus(response);
    return response.text();
  }

  private async requestBytes(
    method: string,
    path: string,
    options: RequestOptions = {},
  ): Promise<Uint8Array | null> {
    const response = await this.checkedFetch(this.url(path, options.query), {
      method,
      headers: this.headers(options.headers),
    });
    if (response.status === 304) return null;
    if (!response.ok) await this.throwForStatus(response);
    return new Uint8Array(await response.arrayBuffer());
  }

  private async requestNdjson(
    method: string,
    path: string,
    options: RequestOptions = {},
  ): Promise<unknown[] | null> {
    const text = await this.requestText(method, path, options);
    if (text === null) return null;
    return text
      .split("\\n")
      .map((line) => line.trim())
      .filter((line) => line.length > 0)
      .map((line) => JSON.parse(line) as unknown);
  }

  private async requestEmpty(method: string, path: string, options: RequestOptions = {}): Promise<void> {
    const headers = this.headers(
      options.body === undefined ? options.headers : { "content-type": "application/json", ...options.headers },
    );
    const response = await this.checkedFetch(this.url(path, options.query), {
      method,
      headers,
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
    });
    if (!response.ok) await this.throwForStatus(response);
  }

  private async text(path: string): Promise<string> {
    const result = await this.requestText("GET", path, {});
    if (result === null) return "";
    return result;
  }

  /** Reads run events as server-sent event JSON payloads, resuming from an id. */
  async *streamRunEvents(runId: string, lastEventId?: number): AsyncGenerator<unknown> {
    const response = await this.checkedFetch(
      this.url(\`/api/runs/\${encodeURIComponent(runId)}/events\`),
      {
        headers: this.headers(
          lastEventId === undefined ? undefined : { "last-event-id": String(lastEventId) },
        ),
      },
    );
    if (!response.ok || !response.body) {
      await this.throwForStatus(response);
    }
    const reader = response.body!.getReader();
    try {
      const decoder = new TextDecoder("utf-8", { ignoreBOM: true });
      const parser = new SseParser();
      while (true) {
        const { done, value } = await reader.read();
        if (done) return;
        for (const frame of parser.push(decoder.decode(value, { stream: true }))) {
          if (frame.data) yield JSON.parse(frame.data);
        }
      }
    } finally {
      try {
        await reader.cancel();
      } catch {
        // Cancel is best-effort: the connection may already be closed.
      }
      reader.releaseLock();
    }
  }

${pinned.map(tsOperation).join("\n\n")}
}

${readFileSync(resolve(root, "frontend/generator/src/api/sse.ts"), "utf8")}
`;

const pyModels = pyModelTypes();
const pyOperations = pinned.map((entry) => pyOperation(entry, pyModels.builtinsAlias)).join("\n\n");
const pyTemplate = `"""Generated by scripts/generate-sdk.mjs from docs/openapi.json; do not edit."""

from __future__ import annotations

${PY_BUILTINS_IMPORT_TOKEN}
import codecs
import contextlib
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Iterator, Literal, TypedDict
from urllib.parse import quote, urlencode


${PY_MODEL_TYPES_TOKEN}


class QcgError(Exception):
    """Raised for non-2xx responses; carries the status and problem body."""

    def __init__(self, status: builtins.int, problem: Any, message: builtins.str) -> None:
        super().__init__(message)
        self.status = status
        self.problem = problem


def _encode_segment(value: Any) -> builtins.str:
    """Encodes one path segment (no slashes survive)."""
    return quote(builtins.str(value), safe="")


def _encode_path(value: Any) -> builtins.str:
    """Encodes a multi-segment wildcard path, preserving slashes."""
    return "/".join(quote(segment, safe="") for segment in builtins.str(value).split("/"))


def _normalize_query(query: builtins.dict[builtins.str, Any] | None) -> builtins.dict[builtins.str, Any]:
    cleaned: builtins.dict[builtins.str, Any] = {}
    for key, value in (query or {}).items():
        if value is None:
            continue
        if isinstance(value, builtins.bool):
            cleaned[key] = "true" if value else "false"
        elif isinstance(value, (builtins.list, builtins.tuple)):
            cleaned[key] = [
                "true" if item is True else "false" if item is False else item
                for item in value
            ]
        else:
            cleaned[key] = value
    return cleaned


def _sse_frame_data(frame: builtins.str) -> builtins.str | None:
    """Raw WHATWG data for one blank-line-terminated SSE frame.

    Returns None when the frame carries no data field, otherwise the
    LF-joined data values ("" for an empty \`data:\` or bare \`data\` line).
    \`stream_run_events\` parses only non-empty data strings as JSON,
    so an empty string never yields; raw conformance still dispatches it.
    """
    data_lines: builtins.list[builtins.str] | None = None
    for line in frame.split("\\n"):
        if not line or line.startswith(":"):
            continue
        if line == "data":
            value = ""
        elif line.startswith("data:"):
            value = line[5:]
            if value.startswith(" "):
                value = value[1:]
        else:
            continue
        if data_lines is None:
            data_lines = []
        data_lines.append(value)
    if data_lines is None:
        return None
    return "\\n".join(data_lines)


class _NoCrossOriginAuthRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Strips Authorization on cross-origin redirects and downgrades (F04)."""

    def _strip_if_needed(self, req: urllib.request.Request, location: builtins.str) -> None:
        if req.get_header("Authorization") is None and req.get_header("authorization") is None:
            return
        try:
            current = urllib.parse.urlsplit(req.full_url)
            nxt = urllib.parse.urlsplit(urllib.parse.urljoin(req.full_url, location))
        except ValueError:
            req.remove_header("Authorization")
            req.remove_header("authorization")
            return
        current_origin = (current.scheme.lower(), current.hostname, current.port)
        next_origin = (nxt.scheme.lower(), nxt.hostname, nxt.port)
        downgrade = current.scheme.lower() == "https" and nxt.scheme.lower() != "https"
        if current_origin != next_origin or downgrade:
            req.remove_header("Authorization")
            req.remove_header("authorization")

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[override]
        self._strip_if_needed(req, newurl)
        return super().redirect_request(req, fp, code, msg, headers, newurl)

    def http_error_308(self, req, fp, code, msg, headers):  # type: ignore[override]
        location = headers.get("Location") or headers.get("location")
        if location is not None:
            self._strip_if_needed(req, location)
        return super().http_error_307(req, fp, code, msg, headers)


def _opener() -> urllib.request.OpenerDirector:
    return urllib.request.build_opener(_NoCrossOriginAuthRedirectHandler)


class QcgClient:
    """Dependency-free client for the qcg HTTP API.

    The bearer token is sent only as an Authorization header and is never
    forwarded cross-origin or over a TLS downgrade. Event streams are read
    incrementally from the response body.
    """

    def __init__(self, base_url: builtins.str = "", token: builtins.str | None = None) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token

    def set_token(self, token: builtins.str | None) -> None:
        self.token = token

    def _headers(self, extra: builtins.dict[builtins.str, builtins.str] | None = None) -> builtins.dict[builtins.str, builtins.str]:
        headers = builtins.dict(extra or {})
        if self.token:
            headers = {
                key: value
                for key, value in headers.items()
                if key.lower() != "authorization"
            }
            headers["authorization"] = f"Bearer {self.token}"
        return headers

    def _merge_headers(
        self,
        headers: builtins.dict[builtins.str, builtins.str] | None,
        idempotency_key: builtins.str | None,
    ) -> builtins.dict[builtins.str, builtins.str] | None:
        if idempotency_key is None:
            return headers
        merged = builtins.dict(headers or {})
        merged["idempotency-key"] = idempotency_key
        return merged

    def _url(self, path: builtins.str, query: builtins.dict[builtins.str, Any] | None = None) -> builtins.str:
        cleaned = _normalize_query(query)
        if not cleaned:
            return f"{self.base_url}{path}"
        return f"{self.base_url}{path}?{urlencode(cleaned, doseq=True)}"

    def _open(self, request: urllib.request.Request):
        return _opener().open(request)

    def _problem_from_error(self, error: urllib.error.HTTPError) -> builtins.tuple[Any, builtins.str]:
        if error.code == 304:
            return None, ""
        try:
            raw = error.read().decode("utf-8", errors="replace")
        except Exception:
            raw = ""
        try:
            problem = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            problem = {"detail": raw}
        detail = problem.get("detail") if isinstance(problem, builtins.dict) else None
        return problem, detail or error.reason or builtins.str(error.code)

    def _request_bytes_raw(
        self,
        method: builtins.str,
        path: builtins.str,
        query: builtins.dict[builtins.str, Any] | None = None,
        body: Any = None,
        headers: builtins.dict[builtins.str, builtins.str] | None = None,
    ) -> builtins.tuple[builtins.int, builtins.dict[builtins.str, builtins.str], builtins.bytes]:
        data = None if body is None else json.dumps(body).encode("utf-8")
        extra = builtins.dict(headers or {})
        if body is not None:
            extra["content-type"] = "application/json"
        request = urllib.request.Request(
            self._url(path, query), data=data, method=method, headers=self._headers(extra)
        )
        try:
            with self._open(request) as response:
                payload = response.read()
                response_headers = {key.lower(): value for key, value in response.headers.items()}
                return response.status, response_headers, payload
        except urllib.error.HTTPError as error:
            if error.code == 304:
                return 304, {}, b""
            problem, detail = self._problem_from_error(error)
            raise QcgError(error.code, problem, detail) from error

    def _request_json(
        self,
        method: builtins.str,
        path: builtins.str,
        query: builtins.dict[builtins.str, Any] | None = None,
        body: Any = None,
        headers: builtins.dict[builtins.str, builtins.str] | None = None,
        idempotency_key: builtins.str | None = None,
    ) -> Any:
        headers = self._merge_headers(headers, idempotency_key)
        status, _, payload = self._request_bytes_raw(method, path, query, body, headers)
        if status == 204 or status == 304 or not payload:
            return None
        return json.loads(payload.decode("utf-8"))

    def _request_text(
        self,
        method: builtins.str,
        path: builtins.str,
        query: builtins.dict[builtins.str, Any] | None = None,
        headers: builtins.dict[builtins.str, builtins.str] | None = None,
    ) -> builtins.str | None:
        status, _, payload = self._request_bytes_raw(method, path, query, None, headers)
        if status == 304:
            return None
        return payload.decode("utf-8")

    def _request_bytes(
        self,
        method: builtins.str,
        path: builtins.str,
        query: builtins.dict[builtins.str, Any] | None = None,
        headers: builtins.dict[builtins.str, builtins.str] | None = None,
    ) -> builtins.bytes | None:
        status, _, payload = self._request_bytes_raw(method, path, query, None, headers)
        if status == 304:
            return None
        return payload

    def _request_ndjson(
        self,
        method: builtins.str,
        path: builtins.str,
        query: builtins.dict[builtins.str, Any] | None = None,
        headers: builtins.dict[builtins.str, builtins.str] | None = None,
    ) -> builtins.list[Any] | None:
        text = self._request_text(method, path, query, headers)
        if text is None:
            return None
        events: builtins.list[Any] = []
        for line in text.split("\\n"):
            line = line.strip()
            if line:
                events.append(json.loads(line))
        return events

    def _request_empty(
        self,
        method: builtins.str,
        path: builtins.str,
        query: builtins.dict[builtins.str, Any] | None = None,
        body: Any = None,
        headers: builtins.dict[builtins.str, builtins.str] | None = None,
        idempotency_key: builtins.str | None = None,
    ) -> None:
        headers = self._merge_headers(headers, idempotency_key)
        self._request_bytes_raw(method, path, query, body, headers)
        return None

    def stream_run_events(self, run_id: builtins.str, last_event_id: builtins.int | None = None) -> Iterator[Any]:
        """Yields parsed SSE event payloads until the stream ends."""
        headers = self._headers()
        if last_event_id is not None:
            headers["last-event-id"] = builtins.str(last_event_id)
        request = urllib.request.Request(
            self._url(f"/api/runs/{_encode_segment(run_id)}/events"), headers=headers
        )
        try:
            raw = self._open(request)
        except urllib.error.HTTPError as error:
            problem, detail = self._problem_from_error(error)
            raise QcgError(error.code, problem, detail) from error
        with contextlib.closing(raw):
            decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
            text_buffer = ""
            pending_cr = False
            # H05: SSE ignores one leading BOM at the stream start. The
            # incremental decoder reassembles split BOM bytes, so strip the
            # decoded U+FEFF once on the first non-empty text (all byte
            # splits covered). Mid-stream U+FEFF content is never stripped.
            bom_checked = False
            try:
                while True:
                    # G04: read1 returns available bytes without waiting for
                    # a full 64 KiB, so a flushed tens-of-bytes question
                    # event reaches the consumer while the connection stays
                    # open. Plain read(64 KiB) would stall until the buffer
                    # fills or EOF.
                    read1 = getattr(raw, "read1", None)
                    if read1 is not None:
                        chunk = read1(1 << 16)
                    else:
                        chunk = raw.read(1 << 16)
                    if not chunk:
                        break
                    piece = decoder.decode(chunk, final=False)
                    if not bom_checked and piece:
                        if piece.startswith("\\ufeff"):
                            piece = piece[1:]
                        bom_checked = True
                    # H05: CR is a complete line break immediately; the
                    # pending flag only swallows one LF of a CRLF pair split
                    # across chunks. Holding the CR until the next chunk
                    # would delay a CR-terminated event past its flush.
                    if pending_cr:
                        if piece.startswith("\\n"):
                            piece = piece[1:]
                        pending_cr = False
                    trailing_cr = False
                    if piece.endswith("\\r"):
                        piece = piece[:-1]
                        pending_cr = True
                        trailing_cr = True
                    if piece:
                        piece = piece.replace("\\r\\n", "\\n").replace("\\r", "\\n")
                        text_buffer += piece
                    if trailing_cr:
                        text_buffer += "\\n"
                    # Strip a BOM that arrived as the very first buffered
                    # text (e.g. decoder emitted it together with payload).
                    if not bom_checked and text_buffer.startswith("\\ufeff"):
                        text_buffer = text_buffer[1:]
                        bom_checked = True
                    while "\\n\\n" in text_buffer:
                        frame, text_buffer = text_buffer.split("\\n\\n", 1)
                        if len(frame) > 16 * 1024 * 1024:
                            raise QcgError(0, None, "SSE frame exceeds 16 MiB character limit")
                        data = _sse_frame_data(frame)
                        # No data field (None) and empty data ("") both yield
                        # nothing on the public parsed-JSON projection; raw
                        # conformance still dispatches "" (see fixtures).
                        if data is None:
                            continue
                        if data:
                            yield json.loads(data)
                    if len(text_buffer) > 16 * 1024 * 1024:
                        raise QcgError(0, None, "SSE frame exceeds 16 MiB character limit")
                # H05: the trailing CR was already emitted immediately,
                # so EOF only swallows a dangling split-CRLF LF, then
                # dispatches frames already terminated by a blank line and
                # discards only the truly unterminated tail (SSE spec: an
                # unterminated tail never becomes an event). Flush the UTF-8
                # decoder so a split multibyte tail cannot poison the next
                # stream on a reused connection.
                try:
                    tail = decoder.decode(b"", final=True)
                except Exception:
                    tail = ""
                if not bom_checked and tail.startswith("\\ufeff"):
                    tail = tail[1:]
                    bom_checked = True
                if tail:
                    if pending_cr and tail.startswith("\\n"):
                        tail = tail[1:]
                    text_buffer += tail.replace("\\r\\n", "\\n").replace("\\r", "\\n")
                # Pending was already emitted; clearing without re-emitting
                # keeps a split CRLF at EOF as one break, not two.
                pending_cr = False
                while "\\n\\n" in text_buffer:
                    frame, text_buffer = text_buffer.split("\\n\\n", 1)
                    data = _sse_frame_data(frame)
                    # No data field (None) and empty data ("") both yield
                    # nothing on the public parsed-JSON projection; raw
                    # conformance still dispatches "" (see fixtures).
                    if data is None:
                        continue
                    if data:
                        yield json.loads(data)
            finally:
                try:
                    raw.close()
                except Exception:
                    pass

${PY_OPERATIONS_TOKEN}
`;
const py = pyTemplate
  .replace(/\bbuiltins\b/g, pyModels.builtinsAlias)
  .replace(
    PY_BUILTINS_IMPORT_TOKEN,
    pyModels.builtinsAlias === "builtins"
      ? "import builtins"
      : `import builtins as ${pyModels.builtinsAlias}`,
  )
  .replace(PY_MODEL_TYPES_TOKEN, pyModels.code)
  .replace(PY_OPERATIONS_TOKEN, pyOperations);

mkdirSync(resolve(outRoot, "ts"), { recursive: true });
mkdirSync(resolve(outRoot, "python"), { recursive: true });
writeFileSync(resolve(outRoot, "ts/types.ts"), await openapiTypes(spec));
writeFileSync(resolve(outRoot, "ts/client.ts"), ts.trimEnd() + "\n");
writeFileSync(resolve(outRoot, "python/qcg_client.py"), py);
writeFileSync(
  resolve(outRoot, "README.md"),
  `# qcg clients

Generated by \`scripts/generate-sdk.mjs\` from \`docs/openapi.json\`.

- \`ts/\` — dependency-free TypeScript client and generated OpenAPI types.
- \`python/qcg_client.py\` — dependency-free Python client (stdlib only).

Regenerate with \`node scripts/generate-sdk.mjs\`; \`scripts/check-sdk.sh\`
fails CI when the checked-in clients are stale, fail strict TypeScript
typechecking (using the existing frontend TypeScript compiler), fail the
stdlib Python typing gate (\`python3 scripts/check-sdk-typing.py\`), or fail
the fail-closed generation regression (\`node
scripts/check-sdk-fail-closed.mjs\`), and
\`scripts/check-sdk-behavior.sh\` proves runtime behavior (SSE delivery and
framing, redirect bounds, typed readers, HTTP problem errors). Both clients
send the bearer token only as an Authorization header and never place it
in a URL. When configured, the bearer token takes precedence over a
per-operation \`Authorization\` header, case-insensitively. Without a configured
token, callers may provide their own \`Authorization\` header.
Authenticated redirects strip the bearer cross-origin and on TLS
downgrades; path wildcards encode segment by segment.

HTTP errors (TypeScript): \`QcgError\` retains the HTTP status and original
parsed problem as \`unknown\`. The message uses a nonempty string \`detail\`,
then a nonempty string \`title\`, then the response's \`statusText\`. Non-JSON
bodies are retained as \`{ detail: text }\`; an empty body becomes \`{}\`.
Wrong-type message properties and primitive JSON are not coerced to strings.

Redirects (TypeScript): manual same-protocol/cross-origin redirects are
followed up to 5 hops with cycle detection; anything further fails with a
clear redirect error instead of looping. A 303 rewrites the next request to
GET except for HEAD; 301/302 rewrite POST to GET. Intermediate responses are
released before following. Relative request URLs (default same-origin
\`/api/...\`) resolve against the configured base URL, the document base
in browsers, or a dummy origin in Node purely for URL resolution.
Browser opaque-redirect responses expose no Location header and therefore
surface as HTTP errors rather than silent follows.

SSE (both clients): raw frames follow the WHATWG parsing rules: a \`data\` line
without a colon carries an empty value like \`data:\`, one leading space after
the colon is stripped, multiple data lines join with LF, and a blank-line
dispatch with no data field yields no frame while an empty data field yields
\`""\` (comment-only frames yield nothing). The public \`streamRunEvents\` /
\`stream_run_events\` projection parses only non-empty data strings as JSON using its
truthy-data guard; empty raw frames are dispatched at the parser level but
never surface as JSON events. Utilizable bytes are
consumed incrementally (Python uses read1 so flushed tens-of-bytes events
arrive while the stream stays open). CR immediately ends a line; one
following LF is swallowed across chunk boundaries, so split CRLF is one
break. An EOF without a terminating blank line dispatches only
already-terminated frames and never fabricates an event from the tail. Python's
\`stream_run_events\` is a generator: after an early exit, explicitly close
it, for example with \`contextlib.closing(client.stream_run_events(run_id))\`
to release the response. TypeScript's async generator releases its reader
when the consumer returns early; parse failures also run its cleanup.

Python's NDJSON reader splits records only on LF and strips each line, so
literal U+2028/U+2029 inside JSON strings remain intact.

Run snapshots expose \`queue_position_quality\`: \`exact\`, \`estimated\`, or
\`unavailable\`. Python returns the same fields in dictionaries. Transport
markers \`lagged\`, \`stream_error\`, and \`shutdown\` do not advance a
reconnection cursor; use the last actual run-event sequence.

Python response typing: every operation helper carries a return annotation
derived from \`docs/openapi.json\` (stdlib \`TypedDict\`/\`Literal\` only, no new
dependencies). JSON operations return \`Model | None\` (\`None\` on 204/304 or
empty bodies); the generator list returns \`builtins.list[GeneratorSummary] | None\`;
schemaless JSON bodies (\`health\`, \`openapi\`) return \`Any | None\`. Text
operations return \`builtins.str | None\`, byte operations \`builtins.bytes | None\`, empty (204)
operations \`None\`, and the NDJSON journal \`builtins.list[Any] | None\`. Object
schemas become \`TypedDict\`s split into required (\`_NameRequired\`) and
optional halves; Python \`Literal\`-compatible enums, consts, and oneOf/anyOf
scalar unions become \`Literal\` aliases (strings, integers, booleans and
null map to \`Literal[...]\` with \`True\`/\`False\`/\`None\`); oneOf/anyOf
object unions become named variant \`TypedDict\`s plus a union alias.
\`builtins.dict[builtins.str, X]\`
follows schema-directed \`additionalProperties\` (\`labels\` is
\`builtins.dict[builtins.str, builtins.str]\`, \`step_summaries\` is \`builtins.dict[builtins.str, StepSummary]\`);
free-form maps and opaque fields (\`AssetSpec.meta\`, \`InputField.ui\`,
\`ConfirmSpec.details\`) stay \`builtins.dict[builtins.str, Any]\`/\`Any\`. \`RunSnapshot\` and
\`StepSummary\` keep their existing names and required/optional split. Mixed
objects (properties plus a map \`additionalProperties\`) and enum/const
values without a Python \`Literal\` form (objects, arrays, floats and unsafe
integers) fail generation instead of widening; \`typing.Literal\` has no
float form. \`scripts/check-sdk.sh\` runs
\`python3 scripts/check-sdk-typing.py\`,
which re-derives the expected annotations from \`docs/openapi.json\` and
checks them against the generated client, plus
\`node scripts/check-sdk-fail-closed.mjs\`, which proves fail-closed
generation for those shapes.
`,
);
console.log(`generated ${pinned.length} SDK operations`);
