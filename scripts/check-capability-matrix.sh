#!/usr/bin/env bash
# Use Cargo's registered qualified test identities; source names alone are not proof of coverage.
# Registration verifies identity (the test exists under that path), not the substance of assertions.
set -euo pipefail
usage() {
  echo "usage: $0 --all | <package> [<package> ...]" >&2
  echo "pass package names for a scoped check or --all for the workspace" >&2
  exit 2
}
all=0
packages=()
for arg in "$@"; do
  case "$arg" in
    --all) all=1 ;;
    -*) echo "unknown option: $arg" >&2; usage ;;
    *) packages+=("$arg") ;;
  esac
done
if [[ $all -eq 0 && ${#packages[@]} -eq 0 ]]; then
  usage
fi
if [[ $all -eq 1 && ${#packages[@]} -gt 0 ]]; then
  echo "--all cannot be combined with package names" >&2
  usage
fi
if [[ $all -eq 1 && "${QCG_CAPABILITY_MATRIX_ALLOW_FULL:-}" != "1" ]]; then
  echo "--all lists every workspace test binary; pass package names for a scoped local check" >&2
  echo "set QCG_CAPABILITY_MATRIX_ALLOW_FULL=1 for an intentional full-workspace check" >&2
  exit 2
fi
repo_root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo_root"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/qcg-test-registry.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT
# Preserve workspace feature unification and keep stderr headers with their tests.
if [[ $all -eq 1 ]]; then
  cargo test --color never --workspace --message-format=json -- --list >"$tmp/listing" 2>&1 || {
    cat "$tmp/listing" >&2
    exit 1
  }
else
  cargo_args=(test --color never)
  for package in "${packages[@]}"; do
    cargo_args+=(-p "$package")
  done
  cargo "${cargo_args[@]}" --locked --offline --message-format=json -- --list >"$tmp/listing" 2>&1 || {
    cat "$tmp/listing" >&2
    exit 1
  }
fi
cargo metadata --format-version 1 --no-deps >"$tmp/metadata.json"
node scripts/check-capabilities.mjs --label-listing "$tmp/listing" "$tmp/metadata.json" >"$tmp/labeled"
if [[ $all -eq 1 ]]; then
  node scripts/check-capabilities.mjs docs/capability-matrix.md "$tmp/labeled"
else
  node scripts/check-capabilities.mjs docs/capability-matrix.md "$tmp/labeled" --scoped "$tmp/metadata.json" "${packages[@]}"
fi
