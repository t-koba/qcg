#!/usr/bin/env bash
# Use Cargo's registered qualified test identities; source names alone are not proof of coverage.
# Registration verifies identity (the test exists under that path), not the substance of assertions.
set -euo pipefail
repo_root="$(cd "$(dirname "$0")/.." && pwd)"
listing="$(mktemp "${TMPDIR:-/tmp}/qcg-test-registry.XXXXXX")"
trap 'rm -f "$listing"' EXIT
cd "$repo_root"
# Cargo prints Running headers on stderr; keep them in order with test names.
cargo test --workspace -- --list >"$listing" 2>&1
node scripts/check-capabilities.mjs docs/capability-matrix.md "$listing"
