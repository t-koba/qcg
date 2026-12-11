#!/usr/bin/env node
// Focused regression for fail-closed Python SDK typing (stdlib only).
//
// Proves that shapes without a faithful stdlib form fail generation instead
// of widening, and that string/integer/boolean/null enums/consts get faithful
// `Literal`s (floats have no `Literal` form and fail).
// Each case runs the real generator (`scripts/generate-sdk.mjs`) against a
// synthetic spec via `QCG_SDK_SPEC` and asserts success/failure, so a future
// spec shape that `pyTypeOf` cannot represent cannot land as a wrong type.
// Invoked by `scripts/check-sdk.sh` (CI); exit 0 on success.

import { mkdtempSync, readFileSync, writeFileSync, rmSync, mkdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const realSpecPath = resolve(root, "docs/openapi.json");
const generatorPath = resolve(root, "scripts/generate-sdk.mjs");

function loadRealSpec() {
  return JSON.parse(readFileSync(realSpecPath, "utf8"));
}

function runGeneration(specObj) {
  const dir = mkdtempSync(join(tmpdir(), "qcg-sdk-fail-closed-"));
  const specFile = join(dir, "openapi.json");
  const outDir = join(dir, "out");
  mkdirSync(outDir, { recursive: true });
  writeFileSync(specFile, JSON.stringify(specObj));
  const result = spawnSync(process.execPath, [generatorPath, outDir], {
    env: { ...process.env, QCG_SDK_SPEC: specFile },
    encoding: "utf8",
  });
  const output = `${result.stdout ?? ""}\n${result.stderr ?? ""}`;
  let python = null;
  if (result.status === 0) {
    try {
      python = readFileSync(join(outDir, "python", "qcg_client.py"), "utf8");
    } catch {
      python = null;
    }
  }
  rmSync(dir, { recursive: true, force: true });
  return { status: result.status ?? 1, output, python };
}

function expectFail(name, mutate, wantStderr) {
  const spec = loadRealSpec();
  mutate(spec);
  const { status, output } = runGeneration(spec);
  if (status === 0) {
    console.error(`check-sdk-fail-closed: FAIL: ${name}: generation succeeded, want failure (${wantStderr})`);
    process.exit(1);
  }
  if (!output.includes(wantStderr)) {
    console.error(`check-sdk-fail-closed: FAIL: ${name}: stderr lacks ${JSON.stringify(wantStderr)}:\n${output.slice(0, 2000)}`);
    process.exit(1);
  }
  console.log(`check-sdk-fail-closed: ok (fails): ${name}`);
}

// Success plus import: generates the synthetic client, asserts alias order,
// then imports/runs the generated module so a misordered alias (`Alpha =
// builtins.list[Zeta]` before `Zeta`) fails with `NameError` instead of passing a
// snippet check. The temp dir is kept alive for the import and removed after.
function expectImportable(name, mutate, wantPython, wantOrder) {
  const spec = loadRealSpec();
  mutate(spec);
  const dir = mkdtempSync(join(tmpdir(), "qcg-sdk-fail-closed-"));
  const specFile = join(dir, "openapi.json");
  const outDir = join(dir, "out");
  mkdirSync(outDir, { recursive: true });
  writeFileSync(specFile, JSON.stringify(spec));
  const result = spawnSync(process.execPath, [generatorPath, outDir], {
    env: { ...process.env, QCG_SDK_SPEC: specFile },
    encoding: "utf8",
  });
  const output = `${result.stdout ?? ""}\n${result.stderr ?? ""}`;
  if (result.status !== 0) {
    rmSync(dir, { recursive: true, force: true });
    console.error(`check-sdk-fail-closed: FAIL: ${name}: generation failed, want success:\n${output.slice(0, 2000)}`);
    process.exit(1);
  }
  let python = null;
  try {
    python = readFileSync(join(outDir, "python", "qcg_client.py"), "utf8");
  } catch {
    python = null;
  }
  const fail = (message) => {
    rmSync(dir, { recursive: true, force: true });
    console.error(`check-sdk-fail-closed: FAIL: ${name}: ${message}`);
    process.exit(1);
  };
  for (const snippet of wantPython) {
    if (!python || !python.includes(snippet)) fail(`python output lacks ${JSON.stringify(snippet)}`);
  }
  for (const [first, second] of wantOrder ?? []) {
    const firstIdx = python.indexOf(first);
    const secondIdx = python.indexOf(second);
    if (firstIdx === -1 || secondIdx === -1 || !(firstIdx < secondIdx)) {
      fail(`alias order wrong: want ${JSON.stringify(first)} before ${JSON.stringify(second)}`);
    }
  }
  const importResult = spawnSync(
    "python3",
    [
      "-c",
      `import sys, typing; sys.path.insert(0, ${JSON.stringify(join(outDir, "python"))}); import qcg_client; [typing.get_type_hints(value) for value in vars(qcg_client).values() if isinstance(value, type) and typing.is_typeddict(value)]; [typing.get_type_hints(value) for value in vars(qcg_client.QcgClient).values() if callable(value)]; typing.get_type_hints(qcg_client.QcgClient.list_generators); assert qcg_client.QcgClient()._headers() == {}`,
    ],
    { encoding: "utf8" },
  );
  if (importResult.status !== 0) {
    fail(`generated python does not import/run: ${(importResult.stderr ?? "").slice(0, 2000)}`);
  }
  rmSync(dir, { recursive: true, force: true });
  console.log(`check-sdk-fail-closed: ok (imports): ${name}`);
}

// Top-level mixed object: properties plus a map additionalProperties must
// fail instead of dropping the map half (the previous `pyTypeOf` returned a
// plain TypedDict and ignored the map).
expectFail(
  "mixed-top-level-schema",
  (spec) => {
    spec.components.schemas.GeneratorMeta.additionalProperties = { type: "string" };
  },
  "mixed object",
);

// Inline mixed object with `additionalProperties: true` must also fail.
expectFail(
  "mixed-inline-true",
  (spec) => {
    spec.components.schemas.GeneratorMeta.properties.fail_closed_mixed = {
      type: "object",
      properties: { a: { type: "string" } },
      additionalProperties: true,
    };
  },
  "mixed object",
);

// Deep schemas, Python-Literal-supported values, plain numbers and nullable
// component unions retain exact types and produce an importable client.
const deepType = `${"builtins.list[".repeat(10)}builtins.str${"]".repeat(10)}`;
expectImportable(
  "nested-literal-and-nullable-types",
  (spec) => {
    let deep = { type: "string" };
    for (let i = 0; i < 10; i++) deep = { type: "array", items: deep };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_deep = deep;
    spec.components.schemas.GeneratorMeta.properties.fail_closed_int = {
      enum: [1, 2],
      type: "integer",
    };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_bool = {
      enum: [true, false],
    };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_number = {
      type: "number",
    };
    spec.components.schemas.NullableText = { type: ["string", "null"] };
    spec.components.schemas.GeneratorMeta.properties.nullable_text = {
      $ref: "#/components/schemas/NullableText",
    };
  },
  [
    `fail_closed_deep: ${deepType}`,
    "Literal[1, 2]",
    "Literal[True, False]",
    "fail_closed_number: builtins.float",
    "NullableText = builtins.str | None",
  ],
  null,
);

// An empty enum denotes no allowed values; it must not widen to its
// primitive type.
expectFail(
  "empty-enum",
  (spec) => {
    spec.components.schemas.GeneratorMeta.properties.fail_closed_empty_enum = {
      enum: [],
      type: "string",
    };
  },
  "empty enum",
);

// Empty component unions are invalid and must fail before emitting an empty
// alias assignment.
expectFail(
  "empty-component-union",
  (spec) => {
    spec.components.schemas.EmptyUnion = { oneOf: [] };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_empty_union = {
      $ref: "#/components/schemas/EmptyUnion",
    };
  },
  "unsupported empty oneOf",
);

// Top-level component combinators cannot be represented by the current
// Python model generator and must not be silently dropped.
expectFail(
  "component-allOf",
  (spec) => {
    spec.components.schemas.ComposedObject = {
      type: "object",
      properties: { name: { type: "string" } },
      allOf: [{ type: "object", properties: { count: { type: "integer" } } }],
    };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_composed = {
      $ref: "#/components/schemas/ComposedObject",
    };
  },
  "unsupported schema combinator",
);

// Inline object variants must reject combinators rather than silently
// dropping composed fields while synthesizing their TypedDict.
expectFail(
  "inline-variant-allOf",
  (spec) => {
    spec.components.schemas.ComposedUnion = {
      oneOf: [
        {
          type: "object",
          properties: { name: { type: "string" } },
          allOf: [{ type: "object", properties: { count: { type: "integer" } } }],
        },
      ],
    };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_variant = {
      $ref: "#/components/schemas/ComposedUnion",
    };
  },
  "unsupported schema combinator",
);

// Enum values without a Python-`Literal` form (objects here; floats and
// unsafe integers below) have no faithful `Literal` and must fail instead of
// widening to a primitive.
expectFail(
  "non-scalar-enum",
  (spec) => {
    spec.components.schemas.GeneratorMeta.properties.fail_closed_nonscalar = {
      enum: [{ a: 1 }],
    };
  },
  "unsupported Python Literal value",
);

// Float enum values have no faithful `Literal` form (`typing.Literal` does
// not support floats) and must fail instead of emitting `Literal[1.5]`.
expectFail(
  "float-enum",
  (spec) => {
    spec.components.schemas.GeneratorMeta.properties.fail_closed_float = {
      type: "number",
      enum: [1.5, 2.5],
    };
  },
  "unsupported Python Literal value",
);

// A float `const` is likewise unrepresentable as a `Literal` and must fail.
expectFail(
  "float-const",
  (spec) => {
    spec.components.schemas.GeneratorMeta.properties.fail_closed_float_const = {
      type: "number",
      const: 1.5,
    };
  },
  "unsupported Python Literal value",
);

// Integers outside the JS safe-integer range lose precision in JSON and must
// fail rather than emit a widened `Literal`.
expectFail(
  "unsafe-integer-enum",
  (spec) => {
    spec.components.schemas.GeneratorMeta.properties.fail_closed_unsafe_int = {
      type: "integer",
      enum: [9007199254740993],
    };
  },
  "unsupported Python Literal value",
);

// A reachable component enum must report the same precise unsupported-value
// failure instead of falling through to a generic unsupported schema shape.
expectFail(
  "float-component-enum",
  (spec) => {
    spec.components.schemas.FloatValue = { type: "number", enum: [1.5] };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_float_ref = {
      $ref: "#/components/schemas/FloatValue",
    };
  },
  "unsupported Python Literal value",
);

// A closed empty object has no representable value in a useful TypedDict and
// must fail instead of becoming an empty TypedDict that rejects allowed data.
expectFail(
  "closed-empty-object",
  (spec) => {
    spec.components.schemas.GeneratorMeta.properties = {};
    spec.components.schemas.GeneratorMeta.required = [];
    spec.components.schemas.GeneratorMeta.additionalProperties = false;
  },
  "closed empty object",
);

// Empty objects with default/open map semantics remain a schema-directed
// string map rather than an empty TypedDict.
expectImportable(
  "open-empty-object-map",
  (spec) => {
    spec.components.schemas.GeneratorMeta.properties = {};
    spec.components.schemas.GeneratorMeta.required = [];
    delete spec.components.schemas.GeneratorMeta.additionalProperties;
  },
  ["GeneratorMeta = builtins.dict[builtins.str, Any]"],
  null,
);

// True alias references determine ordering, while identifiers inside Literal
// strings do not. Both constraints are checked by importing one generated client.
expectImportable(
  "alias-dependency-and-quoted-literal",
  (spec) => {
    spec.components.schemas.Zeta = { type: "array", items: { type: "string" } };
    spec.components.schemas.Alpha = {
      type: "array",
      items: { $ref: "#/components/schemas/Zeta" },
    };
    spec.components.schemas.Quoted = {
      oneOf: [{ enum: ["Map"] }, { type: "string" }],
    };
    spec.components.schemas.Map = {
      type: "array",
      items: { $ref: "#/components/schemas/Quoted" },
    };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_alpha = {
      $ref: "#/components/schemas/Alpha",
    };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_map = {
      $ref: "#/components/schemas/Map",
    };
  },
  [
    "Zeta = builtins.list[builtins.str]",
    "Alpha = builtins.list[Zeta]",
    'Quoted = Literal["Map"] | builtins.str',
    "Map = builtins.list[Quoted]",
  ],
  [
    ["Zeta = builtins.list[builtins.str]", "Alpha = builtins.list[Zeta]"],
    ['Quoted = Literal["Map"] | builtins.str', "Map = builtins.list[Quoted]"],
  ],
);

// A reachable component named `list` shadows the builtin constructor: the
// alias RHS and every builtin generic/type reference are emitted as
// `builtins.*` (`list = builtins.list[builtins.str]`), so later
// `builtins.list[...]`/`builtins.dict[...]` annotations keep resolving to
// the builtins instead of the shadowing alias (`list[str]` would be the
// alias `list[str]`, which is not a generic class). Generation must succeed
// and the module must import with the alias value intact, with all
// TypedDict and `QcgClient` method hints resolving.
(function builtinListComponent() {
  const name = "builtin-list-component";
  const spec = loadRealSpec();
  spec.components.schemas.list = { type: "array", items: { type: "string" } };
  spec.components.schemas.GeneratorMeta.properties.fail_closed_list = {
    $ref: "#/components/schemas/list",
  };
  const dir = mkdtempSync(join(tmpdir(), "qcg-sdk-fail-closed-"));
  const specFile = join(dir, "openapi.json");
  const outDir = join(dir, "out");
  mkdirSync(outDir, { recursive: true });
  writeFileSync(specFile, JSON.stringify(spec));
  const result = spawnSync(process.execPath, [generatorPath, outDir], {
    env: { ...process.env, QCG_SDK_SPEC: specFile },
    encoding: "utf8",
  });
  const output = `${result.stdout ?? ""}\n${result.stderr ?? ""}`;
  const fail = (message) => {
    rmSync(dir, { recursive: true, force: true });
    console.error(`check-sdk-fail-closed: FAIL: ${name}: ${message}`);
    process.exit(1);
  };
  if (result.status !== 0) {
    fail(`generation failed, want success:\n${output.slice(0, 2000)}`);
  }
  let python = null;
  try {
    python = readFileSync(join(outDir, "python", "qcg_client.py"), "utf8");
  } catch {
    python = null;
  }
  for (const snippet of ["list = builtins.list[builtins.str]", "fail_closed_list: list"]) {
    if (!python || !python.includes(snippet)) fail(`python output lacks ${JSON.stringify(snippet)}`);
  }
  const importResult = spawnSync(
    "python3",
    [
      "-c",
      `import sys, typing, builtins; sys.path.insert(0, ${JSON.stringify(join(outDir, "python"))}); import qcg_client; [typing.get_type_hints(value) for value in vars(qcg_client).values() if isinstance(value, type) and typing.is_typeddict(value)]; [typing.get_type_hints(value) for value in vars(qcg_client.QcgClient).values() if callable(value)]; assert qcg_client.list == builtins.list[builtins.str], repr(qcg_client.list)`,
    ],
    { encoding: "utf8" },
  );
  if (importResult.status !== 0) {
    fail(`generated python does not import/run: ${(importResult.stderr ?? "").slice(0, 2000)}`);
  }
  rmSync(dir, { recursive: true, force: true });
  console.log(`check-sdk-fail-closed: ok (imports): ${name}`);
})();

// A reachable component named `builtins` must not replace the module alias
// used by generated annotations and client methods. A second component takes
// the first fallback alias, proving the selected module name avoids all
// emitted type names while preserving both public model names.
expectImportable(
  "builtin-module-name-collision",
  (spec) => {
    spec.components.schemas.builtins = { type: "array", items: { type: "string" } };
    spec.components.schemas._qcg_sdk_builtins = { type: "array", items: { type: "string" } };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_builtins = {
      $ref: "#/components/schemas/builtins",
    };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_builtin_alias = {
      $ref: "#/components/schemas/_qcg_sdk_builtins",
    };
  },
  [
    "import builtins as _qcg_sdk_builtins_2",
    "builtins = _qcg_sdk_builtins_2.list[_qcg_sdk_builtins_2.str]",
    "_qcg_sdk_builtins = _qcg_sdk_builtins_2.list[_qcg_sdk_builtins_2.str]",
    "fail_closed_builtins: builtins",
    "fail_closed_builtin_alias: _qcg_sdk_builtins",
    "def list_generators(self) -> _qcg_sdk_builtins_2.list[GeneratorSummary] | None:",
  ],
  null,
);

// Circular aliases have no safe emission order and must fail generation
// instead of emitting a module that cannot import.
expectFail(
  "circular-alias",
  (spec) => {
    spec.components.schemas.Alpha = {
      type: "array",
      items: { $ref: "#/components/schemas/Zeta" },
    };
    spec.components.schemas.Zeta = {
      type: "array",
      items: { $ref: "#/components/schemas/Alpha" },
    };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_cycle = {
      $ref: "#/components/schemas/Alpha",
    };
  },
  "circular alias",
);

// A self-recursive alias (`Alpha = builtins.list[Alpha]`) has no safe emission order
// either: ignoring the self-edge would emit a module that `NameError`s at
// import, so it must fail generation like any other cycle.
expectFail(
  "self-recursive-alias",
  (spec) => {
    spec.components.schemas.Alpha = {
      type: "array",
      items: { $ref: "#/components/schemas/Alpha" },
    };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_self_cycle = {
      $ref: "#/components/schemas/Alpha",
    };
  },
  "circular alias",
);

console.log("SDK fail-closed generation check passed");
