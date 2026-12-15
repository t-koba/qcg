#!/usr/bin/env bash
# Use Cargo's registered qualified test identities; source names alone are not proof of coverage.
# Registration verifies identity (the test exists under that path), not the substance of assertions.
set -euo pipefail
repo_root="$(cd "$(dirname "$0")/.." && pwd)"
listing="$(mktemp "${TMPDIR:-/tmp}/qcg-test-registry.XXXXXX")"
trap 'rm -f "$listing"' EXIT
cd "$repo_root"
# Cargo's Running headers identify targets, but not their workspace packages.
packages=$(cargo metadata --format-version 1 --no-deps | node -e '
  const { packages } = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
  for (const pkg of packages) console.log(pkg.name);
')
while IFS= read -r package; do
  # Merge stderr before sed so each header stays with its tests.
  cargo test --color never -p "$package" -- --list 2>&1 |
    sed "s/^[[:space:]]*Running /Running $package /" >>"$listing"
done <<<"$packages"
node scripts/check-capabilities.mjs docs/capability-matrix.md "$listing"
