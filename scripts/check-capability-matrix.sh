#!/usr/bin/env bash
# Use Cargo's registered qualified test identities; source names alone are not proof of coverage.
# Registration verifies identity (the test exists under that path), not the substance of assertions.
set -euo pipefail
repo_root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo_root"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/qcg-test-registry.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT
# Preserve workspace feature unification and keep stderr headers with their tests.
cargo test --color never --workspace --message-format=json -- --list >"$tmp/listing" 2>&1 || {
  cat "$tmp/listing" >&2
  exit 1
}
cargo metadata --format-version 1 --no-deps >"$tmp/metadata.json"
node scripts/check-capabilities.mjs --label-listing "$tmp/listing" "$tmp/metadata.json" >"$tmp/labeled"
node scripts/check-capabilities.mjs docs/capability-matrix.md "$tmp/labeled"
