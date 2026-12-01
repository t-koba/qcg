#!/usr/bin/env bash
# G07-04: SDK behavior gate, separate from freshness/typecheck (check-sdk.sh).
#
# Freshness/typecheck proves clients match the generator and compile; this script
# proves the generated clients actually behave: SSE delivery/framing over a
# live server and chunk matrix (G04), finite consistent redirects (G05), and
# typed response readers and safe HTTP problem errors. CI runs both gates;
# neither subsumes the other.
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"

run_dir="$(mktemp -d "${TMPDIR:-/tmp}/qcg-sdk-behavior.XXXXXX")"
trap 'rm -rf "$run_dir"' EXIT
observations="$run_dir/assertions.jsonl"
: > "$observations"

echo "--- Python SDK behavior (G04 live HTTP + chunk matrix) ---"
# Keep Python assertions enabled even if the caller uses optimization.
QCG_SDK_OBSERVATIONS="$observations" PYTHONOPTIMIZE=0 python3 "$repo_root/scripts/sdk-behavior/test_sse_behavior.py"

echo "--- TypeScript SDK behavior (G04/G05 via bundled client) ---"
(cd "$repo_root/frontend/generator" && npx --no-install esbuild "$repo_root/clients/ts/client.ts" \
  --format=esm --outfile="$run_dir/client.mjs" --log-level=error)
QCG_SDK_OBSERVATIONS="$observations" QCG_TS_CLIENT="$run_dir/client.mjs" node "$repo_root/scripts/sdk-behavior/test_sse_redirect.mjs"
QCG_TS_CLIENT="$run_dir/client.mjs" node "$repo_root/scripts/sdk-behavior/test_problem_errors.mjs"

node "$repo_root/scripts/check-capabilities.mjs" --observations "$repo_root/docs/capability-matrix.md" "$observations"
echo "SDK behavior check passed"
