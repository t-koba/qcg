#!/usr/bin/env bash
# Fails when SDKs are stale relative to docs/openapi.json, fail strict TS checks,
# fail the stdlib Python typing gate, or fail the fail-closed generation regression.
#
# Generation runs into a temporary directory and the result is diffed against
# clients/, so the check never rewrites the worktree and never depends on a
# clean git index. CI re-runs it and requires a zero diff, so a spec change
# without a regenerated SDK cannot land. The stdlib typing gate
# (`scripts/check-sdk-typing.py`) and the fail-closed generation regression
# (`scripts/check-sdk-fail-closed.mjs`) run here so the typing regression is
# CI-protected by the same gate.
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
generated="$(mktemp -d "${TMPDIR:-/tmp}/qcg-sdk-check.XXXXXX")"
trap 'rm -rf "$generated"' EXIT

node "$repo_root/scripts/generate-sdk.mjs" "$generated" >/dev/null

status=0
for relative in README.md ts/client.ts ts/types.ts python/qcg_client.py; do
  if ! diff -u "$repo_root/clients/$relative" "$generated/$relative" >"$generated/diff.txt"; then
    echo "clients/$relative differs from the generator output" >&2
    sed 's/^/  /' "$generated/diff.txt" >&2
    status=1
  fi
done
if [ "$status" -ne 0 ]; then
  echo "checked-in SDKs are stale; run node scripts/generate-sdk.mjs" >&2
  exit "$status"
fi
# Use the already-required frontend devDependency; no install or transpile-only
# substitute: every generated SDK TypeScript file must compile under strict mode.
node "$repo_root/frontend/generator/node_modules/typescript/bin/tsc" \
  --noEmit --strict --target ES2022 --module ESNext --moduleResolution bundler \
  --lib ES2022,DOM "$repo_root"/clients/ts/*.ts

# Stdlib Python typing gate: re-derives the expected annotations from
# docs/openapi.json and checks them against the generated client.
python3 "$repo_root/scripts/check-sdk-typing.py"

# Fail-closed generation regression: mixed objects, deep nesting and
# non-scalar literals must fail generation; scalar literals stay faithful.
node "$repo_root/scripts/check-sdk-fail-closed.mjs"

echo "SDK freshness, strict TypeScript, Python typing, and fail-closed checks passed"
