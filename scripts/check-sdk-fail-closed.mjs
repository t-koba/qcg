#!/usr/bin/env node
// Focused regression for fail-closed Python SDK typing (stdlib only).
//
// Proves that shapes without a faithful stdlib form fail generation instead
// of widening, and that JSON-scalar enums/consts get faithful `Literal`s.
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

function expectSuccess(name, mutate, wantPython) {
  const spec = loadRealSpec();
  mutate(spec);
  const { status, output, python } = runGeneration(spec);
  if (status !== 0) {
    console.error(`check-sdk-fail-closed: FAIL: ${name}: generation failed, want success:\n${output.slice(0, 2000)}`);
    process.exit(1);
  }
  for (const snippet of wantPython) {
    if (!python || !python.includes(snippet)) {
      console.error(`check-sdk-fail-closed: FAIL: ${name}: python output lacks ${JSON.stringify(snippet)}`);
      process.exit(1);
    }
  }
  console.log(`check-sdk-fail-closed: ok (succeeds): ${name}`);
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

// Deep but finite schemas have no arbitrary depth cap: retain the nested
// value type rather than rejecting or widening it to `Any`.
const deepType = `${"list[".repeat(10)}str${"]".repeat(10)}`;
expectSuccess(
  "deep-nesting",
  (spec) => {
    let deep = { type: "string" };
    for (let i = 0; i < 10; i++) deep = { type: "array", items: deep };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_deep = deep;
  },
  [`fail_closed_deep: ${deepType}`],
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

// Non-scalar enum values (objects) have no faithful `Literal` form and must
// fail instead of widening to a primitive.
expectFail(
  "non-scalar-enum",
  (spec) => {
    spec.components.schemas.GeneratorMeta.properties.fail_closed_nonscalar = {
      enum: [{ a: 1 }],
    };
  },
  "non-scalar",
);

// JSON-scalar enums get faithful `Literal`s (numbers/booleans map to Python
// `Literal[1, 2]` / `Literal[True, False]`, not `int`/`bool`).
expectSuccess(
  "scalar-literals",
  (spec) => {
    spec.components.schemas.GeneratorMeta.properties.fail_closed_int = {
      enum: [1, 2],
      type: "integer",
    };
    spec.components.schemas.GeneratorMeta.properties.fail_closed_bool = {
      enum: [true, false],
    };
  },
  ["Literal[1, 2]", "Literal[True, False]"],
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

// Empty objects with the default/open map semantics preserve their actual
// additionalProperties behavior instead of becoming an empty TypedDict.
expectSuccess(
  "open-empty-object-map",
  (spec) => {
    spec.components.schemas.GeneratorMeta.properties = {};
    spec.components.schemas.GeneratorMeta.required = [];
    delete spec.components.schemas.GeneratorMeta.additionalProperties;
  },
  ["GeneratorMeta = dict[str, Any]"],
);

console.log("SDK fail-closed generation check passed");
