#!/usr/bin/env python3
"""Regression for generated Python SDK response typing (stdlib only).

Re-derives the expected return annotation of every SDK operation from
``docs/openapi.json`` plus the pinned names in
``scripts/generate-sdk.mjs``, then checks them against the AST of
``clients/python/qcg_client.py`` without importing it. Also verifies that
every referenced model is defined, that ``RunSnapshot``/``StepSummary``
keep their required/optional split, and that ``Any`` appears only for
genuinely open schemas.

Usage: ``python3 scripts/check-sdk-typing.py`` (exit 0 on success).
"""

from __future__ import annotations

import ast
import json
import re
import sys
from pathlib import Path
from typing import NoReturn

ROOT = Path(__file__).resolve().parents[1]
SPEC_PATH = ROOT / "docs" / "openapi.json"
GENERATOR_PATH = ROOT / "scripts" / "generate-sdk.mjs"
CLIENT_PATH = ROOT / "clients" / "python" / "qcg_client.py"

READERS = {
    "json": "_request_json",
    "ndjson": "_request_ndjson",
    "text": "_request_text",
    "bytes": "_request_bytes",
    "empty": "_request_empty",
}

BUILTINS = {"list", "dict", "str", "int", "float", "bool", "bytes", "None", "Any", "Literal", "builtins"}

# Bare `Any` fields that are genuinely open (opaque/free-form) by schema.
OPEN_ANY_FIELDS = {
    "ConfirmSpec.details",
    "InputField.default",
    "InputField.schema",
}
# `builtins.dict[builtins.str, Any]` fields directed by schema `additionalProperties: true`.
OPEN_DICT_FIELDS = {
    "AssetSpec.meta",
    "InputField.ui",
}


def fail(message: str) -> NoReturn:
    print(f"check-sdk-typing: FAIL: {message}", file=sys.stderr)
    raise SystemExit(1)


def snake(name: str) -> str:
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name).lower()


def load_pinned() -> list[tuple[str, str, str]]:
    text = GENERATOR_PATH.read_text()
    match = re.search(r"const OPERATION_NAMES = \{(.*?)\};", text, re.S)
    if not match:
        fail("cannot find OPERATION_NAMES in scripts/generate-sdk.mjs")
    pairs = re.findall(r'"([A-Z]+)\s+([^"]+)"\s*:\s*"([^"]+)"', match.group(1))
    if not pairs:
        fail("no pinned operations parsed from scripts/generate-sdk.mjs")
    return [(method, path, name) for method, path, name in pairs]


def response_kind(operation: dict) -> str:
    responses = operation.get("responses", {})
    codes = sorted((c for c in responses if re.fullmatch(r"2\d\d", c)), key=int)
    if not codes:
        fail("operation has no 2xx response")
    first = codes[0]
    media = list((responses[first].get("content") or {}).keys())
    if first == "204" or not media:
        return "empty"
    primary = media[0]
    if primary == "application/json":
        return "json"
    if primary == "application/x-ndjson":
        return "ndjson"
    if primary == "text/event-stream" or primary.startswith("text/"):
        return "text"
    return "bytes"


def json_return(operation: dict, label: str) -> str:
    responses = operation.get("responses", {})
    codes = sorted((c for c in responses if re.fullmatch(r"2\d\d", c)), key=int)
    for code in codes:
        content = responses[code].get("content") or {}
        if "application/json" in content:
            schema = content["application/json"].get("schema")
            if not schema:
                return "Any"
            if "$ref" in schema:
                return str(schema["$ref"]).split("/")[-1]
            items = schema.get("items") if schema.get("type") == "array" else None
            if isinstance(items, dict) and "$ref" in items:
                return f"builtins.list[{str(items['$ref']).split('/')[-1]}]"
            fail(f"{label}: unsupported JSON response schema: {json.dumps(schema)[:160]}")
    fail(f"{label}: no application/json success content")
    raise AssertionError("unreachable")


def expected_return(kind: str, operation: dict, label: str) -> str:
    if kind == "json":
        return f"{json_return(operation, label)} | None"
    if kind == "ndjson":
        return "builtins.list[Any] | None"
    if kind == "text":
        return "builtins.str | None"
    if kind == "bytes":
        return "builtins.bytes | None"
    return "None"


def norm(annotation: str) -> str:
    return annotation.replace('"', "'").replace(" ", "")


def main() -> None:
    spec = json.loads(SPEC_PATH.read_text())
    pinned = load_pinned()
    tree = ast.parse(CLIENT_PATH.read_text(), filename=str(CLIENT_PATH))

    client_cls = next(
        (n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "QcgClient"),
        None,
    )
    if client_cls is None:
        fail("QcgClient class not found")
    assert isinstance(client_cls, ast.ClassDef)
    methods = {n.name: n for n in client_cls.body if isinstance(n, ast.FunctionDef)}

    classes = {n.name: n for n in tree.body if isinstance(n, ast.ClassDef)}
    aliases = {n.targets[0].id for n in tree.body if isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name)}

    spec_ops = {
        (method, path)
        for path, entry in spec["paths"].items()
        for method in ("get", "post", "put", "delete")
        if method in entry
    }
    pinned_keys = {(method.lower(), path) for method, path, _ in pinned}
    if spec_ops - pinned_keys:
        fail(f"spec operations without pinned SDK names: {sorted(spec_ops - pinned_keys)}")
    if pinned_keys - spec_ops:
        fail(f"pinned SDK operations missing from the spec: {sorted(pinned_keys - spec_ops)}")

    checked = 0
    for method, path, name in pinned:
        operation = spec["paths"][path][method.lower()]
        label = f"{method} {path}"
        kind = response_kind(operation)
        want = norm(expected_return(kind, operation, label))
        func = methods.get(snake(name))
        if func is None:
            fail(f"{label}: missing method {snake(name)}")
        assert isinstance(func, ast.FunctionDef)
        if func.returns is None:
            fail(f"{label}: {func.name} has no return annotation (want `{want}`)")
        got = norm(ast.unparse(func.returns))
        if got != want:
            fail(f"{label}: {func.name} returns `{got}`, want `{want}`")
        reader = READERS[kind]
        calls = [n for n in ast.walk(func) if isinstance(n, ast.Attribute) and n.attr == reader]
        if not calls:
            fail(f"{label}: {func.name} does not call {reader}")
        checked += 1

    # Every model named by a return annotation must be defined.
    for method, path, name in pinned:
        func = methods[snake(name)]
        assert isinstance(func, ast.FunctionDef) and func.returns is not None
        for token in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", ast.unparse(func.returns)):
            if token in BUILTINS:
                continue
            if token not in classes and token not in aliases:
                fail(f"{func.name}: return type `{token}` is not defined")

    # Retained RunSnapshot/StepSummary shape.
    for cls_name, want_req in (
        ("_RunSnapshotRequired", {"generator_id", "run_id", "state", "step_summaries"}),
        ("_StepSummaryRequired", {"status"}),
    ):
        cls = classes.get(cls_name)
        if cls is None or not isinstance(cls, ast.ClassDef):
            fail(f"missing {cls_name}")
        got_req = {n.target.id for n in cls.body if isinstance(n, ast.AnnAssign) and isinstance(n.target, ast.Name)}
        if got_req != want_req:
            fail(f"{cls_name} required fields {sorted(got_req)} != {sorted(want_req)}")

    def field_type(cls_name: str, field: str) -> str:
        cls = classes.get(cls_name)
        if cls is None or not isinstance(cls, ast.ClassDef):
            fail(f"missing {cls_name}")
        assert isinstance(cls, ast.ClassDef)
        for node in cls.body:
            if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.target.id == field:
                return norm(ast.unparse(node.annotation))
        fail(f"{cls_name} has no field {field}")
        raise AssertionError("unreachable")

    spot = {
        ("_RunSnapshotRequired", "step_summaries"): "builtins.dict[builtins.str,StepSummary]",
        ("RunSnapshot", "labels"): "builtins.dict[builtins.str,builtins.str]",
        ("RunSnapshot", "artifacts"): "OutputManifest|None",
        ("RunSnapshot", "queue_position_quality"): "QueuePositionQuality",
        ("_StepSummaryRequired", "status"): "StepSummaryStatus",
        ("StepSummary", "reason"): "FailureDetail|None",
        ("RunListResponse", "next_cursor"): "builtins.str|None",
        ("InputField", "option_labels_i18n"): "builtins.dict[builtins.str,builtins.dict[builtins.str,builtins.str]]",
        ("ConfirmSpec", "details"): "Any",
        ("AssetSpec", "meta"): "builtins.dict[builtins.str,Any]",
    }
    for (cls_name, field), want in spot.items():
        if field_type(cls_name, field) != norm(want):
            fail(f"{cls_name}.{field} is `{field_type(cls_name, field)}`, want `{want}`")

    # `Any` policy: returns use it only for schemaless JSON / NDJSON lines.
    for method, path, name in pinned:
        func = methods[snake(name)]
        assert isinstance(func, ast.FunctionDef) and func.returns is not None
        text = ast.unparse(func.returns)
        if "Any" in text and norm(text) not in {"Any|None", "builtins.list[Any]|None"}:
            fail(f"{func.name}: unexpected `Any` in return `{text}`")
    # Fields use it only where the schema is genuinely open.
    for cls_name, cls in classes.items():
        if not isinstance(cls, ast.ClassDef) or not cls_name[0].isupper():
            continue
        for node in cls.body:
            if not (isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)):
                continue
            text = ast.unparse(node.annotation)
            if "Any" not in text:
                continue
            key = f"{cls_name}.{node.target.id}"
            if norm(text) == "Any":
                if key not in OPEN_ANY_FIELDS:
                    fail(f"{key}: bare `Any` is not an approved open schema")
            elif norm(text) == "builtins.dict[builtins.str,Any]":
                if key not in OPEN_DICT_FIELDS:
                    fail(f"{key}: `builtins.dict[builtins.str, Any]` is not schema-directed")
            else:
                fail(f"{key}: unexpected `Any` in `{text}`")

    print(f"Python SDK typing check passed: {checked} operations, RunSnapshot/StepSummary retained")
    print(f"models defined: {len(classes)} classes, {len(aliases)} aliases; Any confined to open schemas")


if __name__ == "__main__":
    main()
